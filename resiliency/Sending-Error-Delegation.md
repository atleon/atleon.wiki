Sending error delegation handles a processing failure by sending the associated data to a messaging destination. It is the mechanism through which asynchronous retries and dead-lettering can be implemented while preserving the relationship between sending the replacement message and acknowledging the original.

- **Asynchronous retries** send failed data to a destination consumed for a later processing attempt, such as a retry topic or queue.
- **Dead-lettering** sends failed data to a destination used for inspection, repair, or later replay.

Both require [delegation failure handling mode](Resiliency#error-delegation) so that processing failures invoke the installed delegator. Applications choose the destination, retry policy, and data or error metadata to send.

## API and acknowledgement semantics

[`ErrorDelegator.sending`](https://github.com/atleon/atleon/blob/main/base/core/src/main/java/io/atleon/core/ErrorDelegator.java) accepts a sending function of type `Function<T, Mono<? extends SenderResult>>`. Its fluent API returns a new delegator for each customization:

| Method | Purpose |
|--------|---------|
| `composeData(Function)` | Convert the failed input into the outbound message. |
| `composeData(BiFunction)` | Convert the failed input and error into the outbound message, for example to include failure metadata. |
| `errorMustMatch(Predicate)` | Send only for matching errors. Non-matching errors propagate to the originating negative acknowledger; they are not silently skipped. |
| `beforeSend(UnaryOperator<Mono<S>>)` | Transform the outbound publisher before sending, for example to add a non-blocking delay. |

Install the delegator with `addAloErrorDelegation` **before** the processing that may fail. It captures the data at that point in the pipeline, so installing it before a transformation lets you send the original input when that transformation fails. Place `onAloErrorDelegate()` downstream to activate delegation.

On failure, Atleon subscribes to the delegation publisher. Successful completion positively acknowledges the original element. A send failure reported in `SenderResult.failureCause()` is converted into an error, even if the sender's publisher otherwise completes normally. If message construction or sending fails, the original element is negatively acknowledged with that failure; the original processing error is attached as a suppressed exception when it is a different error. With the default receiver negative acknowledger, this becomes a terminal stream error, which can be handled with `resubscribeOnError`.

As with other delegators, an empty successful completion also acknowledges the original element. For example, filtering out the outbound message in `beforeSend` skips it without sending.

## Kafka dead-lettering example

The runnable [`KafkaDeadlettering` example](https://github.com/atleon/atleon/blob/main/examples/core/src/main/java/io/atleon/examples/deadlettering/KafkaDeadlettering.java) demonstrates sending a failing `"bad"` value to a dead-letter topic. The example below uses `consume` for terminal processing: a `"good"` value is printed as `"GOOD"` and acknowledged.

Given a configured `AloKafkaSender<String, String>` named `sender` and an `AloKafkaReceiver<Object, String>` named `receiver`, the central pattern is:

```java
import io.atleon.core.ErrorDelegator;
import org.apache.kafka.clients.producer.ProducerRecord;

ErrorDelegator<String> deadletterDelegator = ErrorDelegator.sending(sender::sendRecord)
    .composeData(value -> new ProducerRecord<>("DEADLETTER", "key", value));

receiver.receiveAloValues("MAIN")
    .addAloErrorDelegation(deadletterDelegator)
    .consume(value -> {
        if (value.equalsIgnoreCase("bad")) {
            throw new UnsupportedOperationException("Boom");
        }
        System.out.println(value.toUpperCase());
    })
    .onAloErrorDelegate()
    .resubscribeOnError("main-with-deadlettering")
    .subscribe();
```

When consumption fails, acknowledgement is handled by the delegator after the dead-letter send completes. Successful consumption automatically acknowledges the value, and `consume` emits no values downstream. The example uses a fixed key for simplicity; use `receiveAloRecords` and map the received record when you need to preserve keys or headers. Keep the sender available for the lifetime of the processing subscription and close it when the stream is shut down.

## Asynchronous retries

Use the same mechanism to send to a retry destination. For example, this delegator delays sending for five seconds without blocking a thread:

```java
import java.time.Duration;

ErrorDelegator<String> retryDelegator = ErrorDelegator.sending(sender::sendRecord)
    .composeData((String value) -> new ProducerRecord<>("RETRY", "key", value))
    .beforeSend(outbound -> outbound.delayElement(Duration.ofSeconds(5)));
```

Install this delegator in the same position as the dead-letter delegator above and arrange for a consumer to process `RETRY`. The delay postpones sending; the original message remains unacknowledged until delegation completes. This does not automatically retry the failed function in place, limit retry attempts, or configure broker-side scheduling. Carry an attempt count or other retry metadata in the outbound message when implementing bounded retries, and route exhausted attempts to a dead-letter destination.

Sending and acknowledging the original are separate operations. A failure between them can result in duplicate sends, so retry and dead-letter consumers should tolerate duplicates. Stream cancellation or errors can cancel in-flight delegation; asynchronous delegation does not remove the need to manage stream and sender lifecycles.

## Supported infrastructures

All supported sender integrations can be used with `ErrorDelegator.sending`:

| Destination | Sending function |
|-------------|------------------|
| [Kafka](Kafka) | `sender::sendRecord` |
| [RabbitMQ](RabbitMQ) | `sender::sendMessage` |
| [AWS SQS](AWS-SQS) | `message -> sender.sendMessage(message, queueUrl)` |
| [AWS SNS](AWS-SNS) | `message -> sender.sendMessage(message, address)` |

Use `composeData` to construct the message type required by the destination's sender. The destination infrastructure can differ from the source.
