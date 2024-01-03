It's important to consider what happens when unhandled processing errors occur. Such errors may be transient or permanent. Transient errors are conventionally handled by retrying processing (`resubscribeOnError`). Dealing with permanent errors (i.e. "bad" data) may be a little more nuanced. In such cases, without explicitly handling such errors, manual intervention may be required.

In the worst case scenarios, a single message containing unprocessable data would prevent further processing of messages containing processable data. 

Atleon provides mechanisms for configuring error handling, specified as "emission" or "delegation".

### Error Emission (Default Mode)
The default error handling mode in Atleon is to emit errors into streams. Without any error handling, this would cause the stream to permanently die. This is why it's typically recommended to incorporate `resubscribeOnError` into your stream definitions.

#### Skipping Unprocessable Data
The following example shows how to skip invalid data:

```java
import io.atleon.core.AloStream;
import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.kafka.AloKafkaSender;
import reactor.core.Disposable;

public class MyStream extends AloStream<MyStreamConfig> {

    @Override
    public Disposable startDisposable(MyStreamConfig config) {
        AloKafkaSender<String, String> sender = config.buildKafkaMessageSender();

        return config.buildKafkaMessageReceiver()
            .receiveAloRecords(config.getSourceTopic())
            .map(record -> config.getService().transform(record.value()))
            .transform(sender.sendAloValues(config.getDestinationTopic(), message -> message.substring(0, 1)))
            .onAloErrorEmitUnless(IllegalArgumentException.class::isInstance)
            .resubscribeOnError(config.name())
            .doFinally(sender::close)
            .subscribe(new DefaultAloSenderResultSubscriber());
    }
}
```

This example makes use of `onAloErrorEmitUnless` to skip any errors that are `IllegalArgumentException`. Other errors are emitted.

### Error Delegation
Instead of immediately emitting errors, error handling can be "delegated". When errors are delegated, this typically results in invoking an `Alo` element's "negative acknowledger" (aka "nacknowledger").

Error delegation mode must be explicitly activated using `onAloErrorDelegate`. Without any other changes, this will result in invoking a given broker's native negative acknowledgement. This default behavior is usually to also emit the error, and therefore, `onAloErrorDelegate` must also be supplemented by explicitly configuring delegation behavior.

Here are the available "native" negative acknowledger types:

| Broker   | Configuration                          | Available Types                                                                                                                                                                                                                                             |
|----------|----------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Kafka    | `kafka.receiver.nacknowledger.type`    | `emit` (default): Emits error into stream<br> `<any other value>`: Implementation of `io.atleon.kafka.NacknowledgerFactory`                                                                                                                                 |
| RabbitMQ | `rabbitmq.receiver.nacknowledger.type` | `emit` (default): Emits error into stream<br> `requeue`: Nacks the message with `requeue` set to `true`<br> `discard`: Nacks the message with `requeue` set to `false`<br> `<any other value>`: Implementation of `io.atleon.rabbitmq.NacknowledgerFactory` |
| AWS SQS  | `sqs.receiver.nacknowledger.type`      | `emit` (default): Emits error into stream<br> `visibility_reset`: Changes message's visibility timeout<br> `<any other value>`: Implementation of `io.atleon.aws.sqs.NacknowledgerFactory`                                                                  |

In addition to the "native" negative acknowledger modes, you can also add fluent error delegation to your stream definitions via `addAloErrorDelegation`.

#### Re-sending Unprocessable Data (Dead-lettering)
Rather than skipping bad data (as previously shown), we can send unprocessable data somewhere else for potential further debugging. This is commonly known as "dead-lettering". The following example shows how to implement this behavior:

```java
import io.atleon.core.AloStream;
import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.core.ErrorDelegator;
import io.atleon.kafka.AloKafkaSender;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import reactor.core.Disposable;

public class MyStream extends AloStream<MyStreamConfig> {

    @Override
    public Disposable startDisposable(MyStreamConfig config) {
        AloKafkaSender<String, String> sender = config.buildKafkaMessageSender();

        ErrorDelegator<ConsumerRecord<String, String>> deadletterer = ErrorDelegator.sending(sender::sendRecord)
            .errorMustMatch(IllegalArgumentException.class::isInstance)
            .composeData(record -> new ProducerRecord<>(config.getDeadletterTopic(), record.key(), record.value()));

        return config.buildKafkaMessageReceiver()
            .receiveAloRecords(config.getSourceTopic())
            .addAloErrorDelegation(deadletterer)
            .map(record -> config.getService().transform(record.value()))
            .transform(sender.sendAloValues(config.getDestinationTopic(), message -> message.substring(0, 1)))
            .onAloErrorDelegate()
            .resubscribeOnError(config.name())
            .doFinally(sender::close)
            .subscribe(new DefaultAloSenderResultSubscriber());
    }
}
```

In the above example, we have built an `ErrorDelegator` that sends errored `ConsumerRecord` instances to a "dead-letter" topic. This delegation only occurs if the error is an `IllegalArgumentException`, and other errors will result in emission into the stream. This delegator is provided to `addAloErrorDelegation`, and lastly, we activate error delegation mode using `onAloErrorDelegate`.