Circuit breaking protects a failing dependency by temporarily suspending processing and allowing controlled attempts to resume when it may have recovered. Atleon connects circuit breaker permissions and outcomes to `Alo` acknowledgement, so a permit represents processing an element through the downstream pipeline.

## Processing lifecycle

Apply `AloFlux.addAloCircuitBreaking(ReactiveCircuitBreaker)` before the processing that should be protected:

1. Before emitting an element, Atleon acquires a permit from the breaker.
2. Positive acknowledgement reports success; negative acknowledgement reports the processing error.
3. When the breaker reports that it has tripped, Atleon cancels the upstream subscription and suspends consumption.
4. When the breaker reports recovery, Atleon resubscribes. A half-open breaker can allow a limited number of probe elements before deciding whether to close or reopen.

While connected, a denied permit waits for a state change notification before another acquisition attempt. The operator buffers within its prefetch bound instead of failing the element merely because permission is unavailable. The source must support resubscription. Normal source completion completes the resulting stream and does not cause later reconnection.

### Failure handling and operator placement

Enable [delegation failure handling mode](Resiliency#error-delegation) downstream of the protected processing so that per-element failures reach negative acknowledgement and can be reported to the breaker. A terminal stream error does not by itself report an error for each outstanding permit. `resubscribeOnError` can still recover from terminal errors, including errors emitted by a receiver's default negative acknowledger.

The breaker observes outcomes when the `Alo` is acknowledged, not simply when a mapping function returns.

Placement relative to [Sending Error Delegation](Sending-Error-Delegation) determines which outcome the breaker sees. If a downstream delegator successfully handles a processing failure, it positively acknowledges its input, so an upstream breaker sees success. Placing the breaker after the delegation operator lets it observe the processing failure before that failure reaches the delegator.

## Resilience4j integration

Add the adapter dependency:

```xml
<dependency>
    <groupId>io.atleon</groupId>
    <artifactId>atleon-resilience4j-circuitbreaker</artifactId>
    <version>${atleon.version}</version>
</dependency>
```

[`R4jCircuitBreaker`](https://github.com/atleon/atleon/blob/main/resiliency/resilience4j-circuitbreaker/src/main/java/io/atleon/resilience4j/circuitbreaker/R4jCircuitBreaker.java) wraps a Resilience4j `CircuitBreaker`. Configure **automatic transition from open to half-open** before creating the adapter. `R4jCircuitBreaker.create` rejects a breaker without this setting: while the source is disconnected, recovery must be signaled without relying on new processing attempts to trigger the transition.

For a resubscribable `AloFlux` named `source` and a processing method named `process`:

```java
import io.atleon.core.Alo;
import io.atleon.core.ReactiveCircuitBreaker;
import io.atleon.resilience4j.circuitbreaker.R4jCircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import java.time.Duration;

CircuitBreakerConfig config = CircuitBreakerConfig.custom()
    .slidingWindowSize(20)
    .minimumNumberOfCalls(10)
    .failureRateThreshold(50.0f)
    .waitDurationInOpenState(Duration.ofSeconds(10))
    .permittedNumberOfCallsInHalfOpenState(3)
    .automaticTransitionFromOpenToHalfOpenEnabled(true)
    .build();

ReactiveCircuitBreaker breaker = R4jCircuitBreaker.create(CircuitBreaker.of("downstream", config));

source.addAloCircuitBreaking(breaker)
    .map(this::process)
    .onAloErrorDelegate()
    .resubscribeOnError("circuit-protected-processing")
    .consumeAloAndGet(Alo::acknowledge)
    .subscribe();
```

The failure thresholds, observation window, wait duration, and permitted half-open calls belong to the underlying library; tune them for the protected dependency. See the [Resilience4j circuit breaker documentation](https://resilience4j.readme.io/docs/circuitbreaker) for these options and failure classification.

The adapter reports `OPEN` and `FORCED_OPEN` as tripped. `FORCED_OPEN` requires an explicit state change to resume. Recorded durations run from permit acquisition to acknowledgement, so they include downstream processing and acknowledgement delays. Disconnecting releases outstanding permissions without recording outcomes; duplicate settlements and outcomes received after release are ignored. A shared underlying Resilience4j breaker shares state and probe capacity across subscriptions.

## `ReactiveCircuitBreaker` API

[`ReactiveCircuitBreaker`](https://github.com/atleon/atleon/blob/main/base/core/src/main/java/io/atleon/core/ReactiveCircuitBreaker.java) separates the lifetime of the downstream subscription from individual connections to the source:

| API | Responsibility |
|-----|----------------|
| `mount(Consumer<? super State>)` | Return a `Mount` and deliver the current breaker state and subsequent notifications for one downstream subscription. |
| `State.tripped()` | Indicate whether processing must be suspended. Closed and half-open states return `false`, allowing individual permission requests. |
| `Mount.connect()` | Create a `Permitter` for the initial source connection or a reconnection, while continuing mounted state notifications. |
| `Permitter.tryAcquirePermit()` | Immediately return an `Optional<Permit>`. Empty means permission is denied, including when half-open probes are already in flight. |
| `Permit.success()` / `Permit.error(Throwable)` | Record the outcome when the corresponding `Alo` is positively or negatively acknowledged. |
| `Permitter.disconnect()` | Clean up a source connection and its unsettled reservations on source termination or cancellation. |
| `Mount.unmount()` | Release mounted state-listener resources when the downstream subscription ends. |

A custom implementation must deny permits while tripped and notify mounted consumers whenever denied requests may be retried, even if `tripped()` has not changed. Permit callbacks must not throw and must settle jointly at most once across threads; callbacks can arrive after their permitter has disconnected. The breaker may be shared by multiple concurrent mounts.
