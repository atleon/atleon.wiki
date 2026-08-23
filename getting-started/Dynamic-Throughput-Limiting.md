Atleon provides built-in support for dynamically limiting the throughput of `AloFlux` and `GroupFlux` pipelines. This is especially useful when interacting with resource-constrained I/O dependencies where you need to control the rate at which elements are processed.

## Overview

Throughput limiting is driven by a `Publisher<Rate>` that emits dynamic limit updates over time. The [Rate](../tree/main/base/core/src/main/java/io/atleon/core/Rate.java) class represents a unitless count over a discrete duration of time. Limits can be:

- **Positive** - Elements are emitted up to the specified rate, with non-blocking delays applied when the limit is exceeded
- **Zero** - The stream cancels itself until a subsequent non-zero rate is emitted, at which point it resubscribes
- **Infinite** - Throughput limiting is effectively disabled
- **Empty** (no emissions from the limit publisher) - The stream runs with permanently unlimited throughput

The underlying implementation uses a token bucket algorithm with continuous (rather than discrete) replenishment, resulting in smooth, non-blocking throughput limiting with no third party dependencies.

## AloFlux: `limitThroughput`

The `limitThroughput` operator on [AloFlux](../tree/main/base/core/src/main/java/io/atleon/core/AloFlux.java) applies a dynamic throughput limit to the emitted elements:

```java
AloFlux<MyData> flux = ...;

// Simple usage with a static limit
flux.limitThroughput(Mono.just(Rate.perSecond(1000)));

// With a custom scheduler
flux.limitThroughput(Mono.just(Rate.perSecond(1000)), Schedulers.parallel());

// With a custom scheduler and prefetch
flux.limitThroughput(Mono.just(Rate.perSecond(1000)), Schedulers.parallel(), 256);
```

### Dynamic limit updates

Since the limit is a `Publisher<Rate>`, you can emit new limits at any time to adjust throughput dynamically:

```java
Sinks.Many<Rate> limitSink = Sinks.many().multicast().onBackpressureBuffer();

AloFlux<MyData> flux = ...;
flux.limitThroughput(limitSink.asFlux());

// Later, adjust the limit based on external conditions
limitSink.tryEmitNext(Rate.perSecond(500));  // Throttle down
limitSink.tryEmitNext(Rate.perSecond(2000)); // Speed up
limitSink.tryEmitNext(Rate.zero());          // Pause processing
limitSink.tryEmitNext(Rate.perSecond(1000)); // Resume processing
limitSink.tryEmitNext(Rate.infinite());      // Remove limit entirely
```

## GroupFlux: `limitCumulativeThroughput`

When working with grouped streams via [GroupFlux](../tree/main/base/core/src/main/java/io/atleon/core/GroupFlux.java), the `limitCumulativeThroughput` operator applies a *cumulative* throughput limit across all inner grouped sequences. This means the total throughput across all groups is constrained, rather than each group independently:

```java
GroupFlux<String, MyData> groupFlux = ...;

// Limit the total throughput across all groups
groupFlux.limitCumulativeThroughput(Mono.just(Rate.perSecond(1000)));

// With a custom scheduler
groupFlux.limitCumulativeThroughput(Mono.just(Rate.perSecond(1000)), Schedulers.parallel());

// With a custom scheduler and prefetch
groupFlux.limitCumulativeThroughput(Mono.just(Rate.perSecond(1000)), Schedulers.parallel(), 256);
```

Note that when a non-empty limits publisher is used with `limitCumulativeThroughput`, the resulting `GroupFlux` behaves as an infinite publisher, i.e. it will never signal completion, even if the upstream source does. This is because the throughput limiting resources have their lifecycle tied to the outer stream.

## Use cases

- **Protecting downstream dependencies** - When a downstream service or database has known capacity limits, dynamically adjust throughput to avoid overwhelming it
- **Responding to backpressure signals** - Pair with external monitoring to throttle down when downstream systems show signs of degradation
- **Cost management** - Limit throughput to stay within usage quotas for pay-per-use services
- **Graceful degradation** - Temporarily reduce or pause throughput during incidents, then ramp back up during recovery
