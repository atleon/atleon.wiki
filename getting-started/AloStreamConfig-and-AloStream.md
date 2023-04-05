The main entry point into Atleon is through [AloStreamConfig](../tree/main/core/src/main/java/io/atleon/core/AloStreamConfig.java) and [AloStream](../tree/main/core/src/main/java/io/atleon/core/AloStream.java).

* `AloStreamConfig` is the interface used to configure and build the resources needed to define a message processing pipeline
* `AloStream` is to be extended and contain the message processing pipeline definition

Separating the pipeline definition from its configuration allows defining a reusable stream that can be dynamically configured. It also separates the pipeline definition from *how* the resources it needs are sourced, i.e. through a dependency injection framework like Spring.

An example `AloStreamConfig` based on Kafka might look like the following:

```java
import io.atleon.core.AloStreamConfig;
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Map;

public class MyStreamConfig implements AloStreamConfig {

    private final Map<String, ?> sourceKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final Map<String, ?> destinationKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final String sourceTopic;

    private final String destinationTopic;

    private final MyApplicationService service; // Some application service to delegate to for processing

    public MyStreamConfig(
        Map<String, ?> sourceKafkaConfig,
        Map<String, ?> destinationKafkaConfig,
        String sourceTopic,
        String destinationTopic,
        MyApplicationService service
    ) {
        this.sourceKafkaConfig = sourceKafkaConfig;
        this.destinationKafkaConfig = destinationKafkaConfig;
        this.sourceTopic = sourceTopic;
        this.destinationTopic = destinationTopic;
        this.service = service;
    }

    public AloKafkaReceiver<String, String> buildKafkaMessageReceiver() {
        KafkaConfigSource configSource = KafkaConfigSource.useClientIdAsName()
            .with(CommonClientConfigs.CLIENT_ID_CONFIG, name())
            .withAll(sourceKafkaConfig)
            .with(ConsumerConfig.GROUP_ID_CONFIG, "my-application-my-stream")
            .with(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName())
            .with(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return AloKafkaReceiver.from(configSource);
    }

    public AloKafkaSender<String, String> buildKafkaMessageSender() {
        KafkaConfigSource configSource = KafkaConfigSource.useClientIdAsName()
            .with(CommonClientConfigs.CLIENT_ID_CONFIG, name())
            .withAll(destinationKafkaConfig)
            .with(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName())
            .with(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        return AloKafkaSender.from(configSource);
    }

    public String getSourceTopic() {
        return sourceTopic;
    }

    public String getDestinationTopic() {
        return destinationTopic;
    }

    public MyApplicationService getService() {
        return service;
    }
}
```

The above config is constructed with all the parameters that are needed for our stream to build resources for receiving and sending messages to/from (possibly-different) Kafka clusters. 

We'll next define the message processing pipeline by extending `AloStream`:

```java
import io.atleon.core.AloStream;
import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.kafka.AloKafkaSender;
import reactor.core.Disposable;

import java.util.function.Function;

public class MyStream extends AloStream<MyStreamConfig> {

    @Override
    public Disposable startDisposable(MyStreamConfig config) {
        AloKafkaSender<String, String> sender = config.buildKafkaMessageSender(); // (1)

        return config.buildKafkaMessageReceiver() // (2)
            .receiveAloRecords(config.getSourceTopic()) // (3)
            .map(record -> config.getService().transform(record.value())) // (4)
            .transform(sender.sendAloValues(config.getDestinationTopic(), message -> message.substring(0, 1))) // (5)
            .resubscribeOnError(config.name()) // (6)
            .doFinally(sender::close) // (7)
            .subscribe(new DefaultAloSenderResultSubscriber()); // (8)
    }
}
```

The above stream definition does the following:
1. Build a Sender instance which will be used by the subsequent stream definition
2. Build a Receiver from which we can receive messages
3. Create an `AloFlux` (implementation of `Publisher`) of Kafka `ConsumerRecord` from the Receiver
4. Transform the messages my delegating the received record values to an application service
   1. The transform in this case is assumed to be a non-blocking computationally-bound transform
   2. Ideally, transforms that require I/O will return reactive types (`Publisher`, `Flux`, `Mono`) or types that can be wrapped as such (`CompletableFuture`, etc.), and the stream should use `.concatMap` or `.flatMap` instead of `.map`
   3. Blocking I/O transforms can also be applied, but must be isolated on their own [Scheduler](https://projectreactor.io/docs/core/release/api/reactor/core/scheduler/Scheduler.html). See [AloFlux Transforms](AloFlux-Transforms#io-bound-message-transforms-with-blocking-types) for more info.
5. Send the transformed values to the destination Kafka topic, using the first letter of each message as the `ProducerRecord` key
   1. Using the first letter of each message is just for demonstration purposes
6. Upon occurrence of any upstream error, resubscribe the whole sequence indefinitely
   1. In the case of Kafka, this provides resiliency in the face of rebalances, cluster cycling, etc.
   2. Resubscriptions happen with a configurable delay
7. If/when the stream is ever stopped, close the Sender
8. Trigger the pipeline by subscribing with a `Subscriber` that positively acknowledges each sent result that does not have an error
   1. If sending any given message results in an error, the result will be negatively acknowledged ("nacknowledged")
   2. Negatively acknowledging a result causes an error to be emitted in the receiver. Coupled with `.resubscribeOnError`, this will cause previous messages that could not be fully processed to be consumed again