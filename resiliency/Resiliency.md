Atleon provides resiliency mechanisms for handling failed messages and protecting dependencies in reactive processing pipelines. These mechanisms work with `Alo` acknowledgement so that recovery remains part of at-least-once processing.

## Error handling

Processing errors may be transient or permanent. `resubscribeOnError` recovers from terminal errors by resubscribing to the upstream pipeline. Repeatedly retrying permanently unprocessable data, however, can prevent further processing of valid messages (also known as "head-of-line blocking"). Such data may need to be explicitly skipped or sent to a dead-letter destination.

### Error emission and skipping unprocessable data

The default failure handling mode is **emission**: an unhandled processing failure becomes a terminal error in the stream. Without a recovery operator such as `resubscribeOnError`, that subscription terminates permanently.

Use `onAloErrorEmitUnless` to positively acknowledge and skip elements whose errors match a predicate, while emitting other errors:

```java
source
    .map(this::process)
    .onAloErrorEmitUnless(IllegalArgumentException.class::isInstance)
    .resubscribeOnError("processing");
```

The predicate can also examine both the data and the error through a `BiPredicate<Object, Throwable>`. Place the failure handling operator downstream of the operations it should affect. "Skipping" positively acknowledges the failed element without preserving it elsewhere; use [Sending Error Delegation](Sending-Error-Delegation) when failed data should be retained for inspection or another processing attempt.

## Error delegation

**Delegation** routes failures through the affected `Alo` element's negative acknowledger, or leaves failed result objects such as `SenderResult` for a downstream subscriber to handle.

Enable delegation with `onAloErrorDelegate()` downstream of the processing operators whose failures should be delegated:

```java
source
    .addAloErrorDelegation(errorDelegator)
    .map(this::process)
    .onAloErrorDelegate();
```

Failure handling mode is propagated through Reactor context to upstream operators. **Adding a delegator alone does not change that mode**. When consuming `Alo<SenderResult>` elements in delegation mode, use `DefaultAloSenderResultSubscriber` or another subscriber that negatively acknowledges failed results and positively acknowledges successful ones.

`onAloErrorDelegateUnless` positively acknowledges and skips matching failures, and delegates the rest. Like `onAloErrorEmitUnless`, it accepts either an error predicate or a predicate over the data and error. `onAloErrorEmit()` can restore emission mode for an upstream section of a pipeline or a sub-stream.

Some resiliency measures inherently depend on **delegation**. In particular, per-message retries through negative acknowledgement and asynchronous retries or dead-lettering through a sending delegator require the processing failure to reach that delegation path. Circuit breaking also relies on negative acknowledgement to observe per-message failures. Stream-level recovery with `resubscribeOnError` remains useful for terminal errors and does not itself require delegation mode.

### Choosing a delegation mechanism

There are two ways to handle delegated failures:

- **Receiver negative acknowledgement** uses the configured infrastructure behavior, such as requeuing a RabbitMQ message or resetting an SQS message's visibility. The default negative acknowledger emits the error into the stream, so enabling delegation alone does not automatically enable retries or dead-lettering.
- **Pipeline error delegation** uses `addAloErrorDelegation` to attach a `BiFunction<T, Throwable, Publisher<?>>` to each element. A downstream negative acknowledgement invokes that function with the data as it appeared at the delegation operator and the processing error. Successful completion of the returned publisher positively acknowledges the originating element. If delegation throws or its publisher fails, the originating element is negatively acknowledged with the delegation error, with the original error suppressed when it is a different exception. Multiple delegators run in reverse order of their placement in the pipeline when failures propagate through them.

All supported infrastructures—Kafka, RabbitMQ, AWS SQS, and AWS SNS—support **sending error delegation** through their sender APIs. This allows failed data to be sent to a retry or dead-letter destination, including a destination on another infrastructure. See [Sending Error Delegation](Sending-Error-Delegation) for the API, acknowledgement semantics, and an example.

### Native negative acknowledgement

Each receiving infrastructure provides built-in negative acknowledgement types:

| Broker | Configuration | Available types |
|--------|---------------|-----------------|
| [Kafka](Kafka) | `kafka.receiver.nacknowledger.type` | `emit` (default): emit the error into the stream; or an implementation of `io.atleon.kafka.NacknowledgerFactory`. |
| [RabbitMQ](RabbitMQ) | `rabbitmq.receiver.nacknowledger.type` | `emit` (default): emit the error; `requeue`: nack with `requeue=true`; `discard`: nack with `requeue=false`; or an implementation of `io.atleon.rabbitmq.NacknowledgerFactory`. |
| [AWS SQS](AWS-SQS) | `sqs.receiver.nacknowledger.type` | `emit` (default): emit the error; `visibility_reset`: change the message's visibility timeout; or an implementation of `io.atleon.aws.sqs.NacknowledgerFactory`. |

These factory interfaces do not support ignoring an error by positively acknowledging the message; use `onAloErrorDelegateUnless` or a successfully completing pipeline delegator for that behavior. Native retry and dead-letter behavior also depends on broker configuration. Requeueing or resetting visibility makes a message eligible for redelivery; it does not configure a retry limit or dead-letter destination by itself.

## Integrated libraries

Atleon integrates with the following resiliency libraries:

| Library | Throughput Limiting | Circuit Breaking |
|---------|:-------------------:|:----------------:|
| [Resilience4j](https://resilience4j.readme.io/) | [✅](Throughput-Limiting#resilience4j-integration) | [✅](Circuit-Breaking#resilience4j-integration) |

[Throughput Limiting](Throughput-Limiting) also has a built-in token bucket implementation in `atleon-core`, including dynamic limits supplied by a `Publisher<Rate>`. Sending error delegation is available through core and infrastructure sender APIs without an additional resiliency library.

## Topics

- [Sending Error Delegation](Sending-Error-Delegation): asynchronous retries and dead-lettering by sending failed data elsewhere.
- [Throughput Limiting](Throughput-Limiting): control processing rates with token bucketing or an integrated limiter.
- [Circuit Breaking](Circuit-Breaking): suspend processing when a dependency is failing and resume as it recovers.
