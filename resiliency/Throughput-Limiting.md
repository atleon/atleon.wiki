Throughput limiting controls how quickly elements proceed through an `AloFlux` or across the groups of a `GroupFlux`. Place the limiter before work that interacts with a resource-constrained dependency, such as a service or database.

The public API consists of `AloFlux.limitThroughput` and `GroupFlux.limitCumulativeThroughput`. Both accept either a `Publisher<Rate>` for built-in token bucketing or a [`ReactiveThroughputLimiter`](https://github.com/atleon/atleon/blob/main/base/core/src/main/java/io/atleon/core/ReactiveThroughputLimiter.java) for an integrated or custom implementation. The older `limitPerSecond` methods are deprecated.

## Default token bucket limiting

The `Publisher<Rate>` overloads use a token bucket implementation included in `atleon-core`, with no additional resiliency dependency. Each element consumes one token. The bucket holds up to `Rate.count()` tokens and replenishes continuously over `Rate.duration()`. Available tokens allow an initial burst; once capacity is exhausted, elements wait through non-blocking delays. This limits sustained throughput without imposing equally spaced emissions when the bucket has spare capacity.

```java
import io.atleon.core.Rate;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

// Static rate: up to 1,000 elements per second, with token bucket bursting.
source.limitThroughput(Mono.just(Rate.perSecond(1000)));

// Custom delay scheduler and prefetch.
source.limitThroughput(Mono.just(Rate.perSecond(1000)), Schedulers.parallel(), 256);
```

The default delay scheduler is `Schedulers.parallel()` and the default prefetch is `0`. A scheduler-only overload is also available. Prefetch controls how many elements are requested ahead of their delayed emission; it does not change the rate. Elements retain their order through the limiter. Each downstream subscription gets an independent token bucket.

## Dynamic limits with `Publisher<Rate>`

Each rate emitted by the limits publisher updates the active bucket. The source is not subscribed to until the limits publisher emits a rate or completes empty:

| Limit | Behavior |
|-------|----------|
| Positive, e.g. `Rate.perSecond(1000)` | Reserve capacity for each element, delaying emission when necessary. |
| `Rate.zero()` | Cancel the upstream subscription and remain suspended until a non-zero rate arrives. |
| `Rate.infinite()` | Allow unlimited throughput until another rate arrives. |
| Publisher completes without emitting | Allow permanently unlimited throughput. |
| Publisher neither emits nor completes | Keep waiting without subscribing to the source. |

Completion after a rate has been emitted leaves that rate in effect. An error from the limits publisher terminates the limited stream.

Use a publisher that supplies the current rate to new subscriptions. For example, a replay sink retains the latest rate across subscriptions:

```java
import io.atleon.core.Alo;
import reactor.core.publisher.Sinks;

Sinks.Many<Rate> limits = Sinks.many().replay().latest();
limits.tryEmitNext(Rate.perSecond(1000)).orThrow();

source.limitThroughput(limits.asFlux())
    .map(this::process)
    .resubscribeOnError("limited-processing")
    .consumeAloAndGet(Alo::acknowledge)
    .subscribe();

// Later, adjust the same running pipeline.
limits.tryEmitNext(Rate.perSecond(500)).orThrow();  // Reduce throughput.
limits.tryEmitNext(Rate.zero()).orThrow();          // Suspend consumption.
limits.tryEmitNext(Rate.perSecond(1000)).orThrow(); // Resume consumption.
limits.tryEmitNext(Rate.infinite()).orThrow();      // Remove the limit.
```

Zero-rate suspension cancels the source rather than holding an active subscription idle. A subsequent non-zero rate resubscribes, so the source must support resubscription. This may lead to redelivery of unacknowledged messages according to the receiver's behavior. Normal completion of a non-grouped source completes the limited stream; later rate updates do not restart it.

## Cumulative limiting across groups

`GroupFlux.limitCumulativeThroughput` shares one limiter mount across all inner groups in a downstream subscription. A rate of 1,000 therefore limits the combined throughput of those groups to 1,000 elements per second, subject to the bucket's available burst capacity:

```java
groups.limitCumulativeThroughput(Mono.just(Rate.perSecond(1000)));

// Prefetch applies separately to each inner group.
groups.limitCumulativeThroughput(
    Mono.just(Rate.perSecond(1000)), Schedulers.parallel(), 256);
```

Order is preserved within each group. When the limiter blocks, the outer source and active inner subscriptions are canceled, and those inner groups complete downstream. Unblocking resubscribes to the source and creates fresh groups.

Normal completion of the outer source allows existing groups to finish, but the transformed grouped sequence stays active until canceled or errored. This also applies when throughput is unlimited, including an empty limits publisher; it keeps the shared limiter mount available while groups remain active.

## `ReactiveThroughputLimiter` API

For an alternative implementation, supply a `ReactiveThroughputLimiter<? super T>`:

```java
source.limitThroughput(limiter);
source.limitThroughput(limiter, 256);

groups.limitCumulativeThroughput(limiter);
groups.limitCumulativeThroughput(limiter, 256);
```

Each downstream subscription calls `mount(stateConsumer, errorConsumer)` to obtain a `Mount<T>`. The limiter supplies its current state and subsequent state updates, and reports limiter failures to the error consumer. `State.blocked()` controls source cancellation and reconnection. While unblocked, the operator subscribes to `Mount.reserveCapacity(element)` and waits for its `Mono<?>` to complete successfully before emitting the element; any value emitted by that publisher is ignored. Reservation errors terminate the stream. `Mount.unmount()` releases resources when the downstream subscription ends.

A limiter may be shared across mounts. Whether those mounts share capacity depends on the implementation: the built-in token bucket uses one bucket per mount, while the Resilience4j adapter shares its supplied rate limiter.

## Resilience4j integration

Add the adapter dependency:

```xml
<dependency>
    <groupId>io.atleon</groupId>
    <artifactId>atleon-resilience4j-ratelimiter</artifactId>
    <version>${atleon.version}</version>
</dependency>
```

[`R4jThroughputLimiter`](https://github.com/atleon/atleon/blob/main/resiliency/resilience4j-ratelimiter/src/main/java/io/atleon/resilience4j/ratelimiter/R4jThroughputLimiter.java) adapts a Resilience4j `RateLimiter` to Atleon's capacity reservation API:

```java
import io.atleon.resilience4j.ratelimiter.R4jThroughputLimiter;
import io.github.resilience4j.ratelimiter.RateLimiter;
import io.github.resilience4j.ratelimiter.RateLimiterConfig;
import java.time.Duration;

RateLimiter rateLimiter = RateLimiter.of("downstream", RateLimiterConfig.custom()
    .limitForPeriod(1000)
    .limitRefreshPeriod(Duration.ofSeconds(1))
    .timeoutDuration(Duration.ofSeconds(1))
    .build());

source.limitThroughput(R4jThroughputLimiter.create(rateLimiter));
```

Resilience4j replenishes permissions per refresh period; its configuration differs from Atleon's continuously replenished token bucket. See the [Resilience4j rate limiter documentation](https://resilience4j.readme.io/docs/ratelimiter) for configuration details.

The adapter reserves permissions and realizes any wait as a non-blocking delay. If capacity cannot be reserved within the configured timeout, it emits `RequestNotPermitted`. It requires a `RateLimiter` implementation supporting `reservePermission(int)`. Cancellation does not refund reserved permissions, and the caller retains ownership of the supplied rate limiter and scheduler.

`R4jThroughputLimiter.create(rateLimiter, scheduler)` customizes the delay scheduler. The overload `create(rateLimiter, weighting, scheduler)` accepts a per-element `ToIntFunction` for weighted capacity: zero weight bypasses reservation, and negative weights fail. All mounts using the same underlying Resilience4j limiter share its capacity.
