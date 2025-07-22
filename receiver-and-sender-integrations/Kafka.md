Atleon provides an out-of-the-box integration with [Kafka](https://kafka.apache.org/), which is available from Maven Central as `io.atleon:atleon-kafka`.

## Low-Level KafkaReceiver

`io.atleon.kafka.KafkaReceiver` provides low-level reactive consumption of Kafka records with various acknowledgment controls. It wraps consumer records as `KafkaReceiverRecord` objects that expose acknowledgment methods.

### Basic Usage

```java
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaReceiverRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

public class BasicReceiverExample {

    public static void main(String[] args) {
        Map<String, Object> consumerProperties = new HashMap<>();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties)
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        // Manual acknowledgment - you control when records are acknowledged
        receiver.receiveManual(Collections.singletonList("my-topic"))
            .subscribe(record -> {
                // Process the record
                System.out.println("Received: " + record.consumerRecord().value());
                // Acknowledge the record after successful processing
                record.acknowledge();
            });
    }
}
```

### Error Handling with Negative Acknowledgment

```java
public class ErrorHandlingReceiverExample {

    public static void main(String[] args) {
        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        receiver.receiveManual(Collections.singletonList("my-topic"))
            .doOnNext(record -> {
                try {
                    // Process the record
                    processRecord(record.consumerRecord().value());
                    record.acknowledge(); // Success
                } catch (Exception e) {
                    // Negative acknowledgment causes error and reprocessing
                    record.nacknowledge(e);
                }
            }) // Can use other failure-recovery operators here, like retry or onErrorResume
            .subscribe();
    }
}
```

### Auto-Acknowledgment Mode

For simple use cases where you don't need manual control over acknowledgments:

```java
import java.util.function.Function;

public class AutoAckReceiverExample {

    public static void main(String[] args) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties)
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        // Auto acknowledgment - records are automatically acknowledged after emission
        receiver.receiveAutoAck(Collections.singletonList("my-topic"))
            .concatMap(Function.identity())
            .subscribe(record -> {
                // Process the record - it's automatically acknowledged upon successful processing
                System.out.println("Received: " + record.value());
            });
    }
}
```

## Low-Level KafkaSender

`io.atleon.kafka.KafkaSender` provides low-level reactive production of Kafka records. Records are wrapped as `KafkaSenderRecord` objects and results are emitted as `KafkaSenderResult` objects.

### Basic Usage

```java
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.KafkaSenderRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class BasicSenderExample {

    public static void main(String[] args) {
        Map<String, Object> producerProperties = new HashMap<>();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        KafkaSenderOptions<String, String> options = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperties(producerProperties)
            .build();

        KafkaSender<String, String> sender = KafkaSender.create(options);
        try {
            // Send a single record
            sender.send(KafkaSenderRecord.create("my-topic", "key1", "value1", null)).block();
        } finally {
            sender.close();
        }
    }
}
```

### Batch/Unbounded Sending

```java
public class BatchSenderExample {

    public static void main(String[] args) {
        KafkaSender<String, String> sender = KafkaSender.create(options);

        // Send multiple records
        Flux<KafkaSenderRecord<String, String, Object>> records = Flux.just(
            KafkaSenderRecord.create("my-topic", "key1", "value1", null),
            KafkaSenderRecord.create("my-topic", "key2", "value2", null),
            KafkaSenderRecord.create("my-topic", "key3", "value3", null)
        );

        sender.send(records)
            .doOnNext(result -> System.out.println("Record sent to partition " +
                result.recordMetadata().partition() + " at offset " +
                result.recordMetadata().offset()))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

### Error Handling Strategies

The KafkaSender provides different error handling approaches:

```java
public class ErrorHandlingSenderExample {

    public static void main(String[] args) {
        KafkaSender<String, String> sender = KafkaSender.create(options);

        Flux<KafkaSenderRecord<String, String, Object>> records = // ... your records

        // 1. Immediate error - stops on first failure
        sender.send(records)
            .doOnError(error -> System.err.println("Send failed: " + error))
            .subscribe();

        // 2. Delegate error - errors are captured in results, processing continues
        sender.sendDelegateError(records)
            .doOnNext(result -> {
                if (result.isFailure()) {
                    System.err.println("Record failed: " + result.failureCause());
                } else {
                    System.out.println("Record sent successfully");
                }
            })
            .subscribe();

        // 3. Delay error - process all records, then emit first error
        sender.sendDelayError(records)
            .doOnNext(result -> System.out.println("Record processed"))
            .doOnError(error -> System.err.println("Delayed error: " + error))
            .subscribe();
    }
}
```

### Transactional Sending

```java
public class TransactionalSenderExample {

    public static void main(String[] args) {
        Map<String, Object> producerProperties = new HashMap<>();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerProperties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transaction-id");
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        KafkaSenderOptions<String, String> options = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperties(producerProperties)
            .build();

        KafkaSender<String, String> sender = KafkaSender.create(options);

        // Send records in transactions - each inner Publisher is a separate transaction session
        Flux<Flux<KafkaSenderRecord<String, String, Object>>> batches = Flux.just(
            Flux.just(
                KafkaSenderRecord.create("my-topic", "key1", "value1", null),
                KafkaSenderRecord.create("my-topic", "key2", "value2", null)
            ),
            Flux.just(
                KafkaSenderRecord.create("my-topic", "key3", "value3", null),
                KafkaSenderRecord.create("my-topic", "key4", "value4", null)
            )
        );

        sender.sendTransactional(batches)
            .doOnNext(result -> System.out.println("Transactional send result: " + result))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

## Exactly-Once Processing Semantics

When you need to consume from one topic in a Kafka cluster, process the data, and produce to another topic **in the same Kafka cluster** with exactly-once semantics, you can combine transactional reception with a transactional sender. This ensures that consumed record offsets and produced records are committed atomically in the same transaction.

### Key Requirements

For exactly-once processing, you need:

1. **Transactional Sender/Producer**: Configure with `TRANSACTIONAL_ID_CONFIG`
2. **Transactional Reception with Shared Transaction Manager**: Use the sender's transaction manager (accessible via `txManager`) with transactional reception methods (i.e. `receiveTxManual`)
3. **Read-Committed Consumers**: Downstream consumers of transactionally produced records should set `ISOLATION_LEVEL_CONFIG` to `"read_committed"`

### Complete Example

```java
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.KafkaSenderRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;import java.util.Collections;import java.util.HashMap;

public class ExactlyOnceProcessingExample {

    public static void main(String[] args) {
        String inputTopic = "input-topic";
        String outputTopic = "output-topic";

        // 1. Configure transactional producer
        Map<String, Object> producerProperties = new HashMap<>();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        producerProperties.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transactional-id");
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);

        KafkaSenderOptions<String, String> senderOptions = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperties(producerProperties)
            .build();

        KafkaSender<String, String> sender = KafkaSender.create(senderOptions);

        // 2. Configure consumer
        Map<String, Object> consumerProperties = new HashMap<>();
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "my-processor-group");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties)
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(receiverOptions);

        // 3. Process with exactly-once semantics
        receiver.receiveTxManual(sender.txManager(), Collections.singletonList(inputTopic))
            .map(record -> {
                // Transform the data
                String processedValue = processBusinessLogic(record.consumerRecord().value());
                
                // Create output record with the original record as correlation metadata
                return KafkaSenderRecord.create(outputTopic, record.key(), processedValue, record);
            })
            .transform(sender::send) // Send the transformed records
            .doOnNext(result -> {
                // Acknowledge the original record after successful send
                result.correlationMetadata().acknowledge();
            })
            .doOnError(error -> {
                System.err.println("Processing failed: " + error.getMessage());
                // Transaction will be aborted automatically on error
            })
            .subscribe();
        
        // 4. Configure read_committed downstream consumption
        Map<String, Object> downstreamConsumerProperties = new HashMap<>(consumerProperties);
        downstreamConsumerProperties.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        KafkaReceiverOptions<String, String> downstreamReceiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(downstreamConsumerProperties)
            .build();

        KafkaReceiver<String, String> downstreamReceiver = KafkaReceiver.create(downstreamReceiverOptions);
        
        downstreamReceiver.receiveManual(Collections.singletonList(outputTopic))
            .subscribe(record -> {
                System.out.println("Processing transactionally produced record");
                record.acknowledge();
            });
    }

    private static String processBusinessLogic(String input) {
        // Your business logic here
        return input.toUpperCase();
    }
}
```

### How It Works

1. **Transaction Coordination**: `sender.txManager()` provides a transaction manager that enables external coordination of transaction lifecycle
2. **Atomic Operations**: When you use `receiveTxManual()`, each batch of consumed records and their corresponding produced records are processed within a single transaction.
3. **Offset Management**: Consumer offsets are sent to the transaction using `sendOffsets()` and only committed when the transaction succeeds.
4. **Failure Handling**: If any part of the processing fails (record transformation, sending, or acknowledgment), the entire transaction is aborted, and no offsets are committed.

This setup ensures that your stream processing application achieves exactly-once semantics: each input record is processed exactly once, and the corresponding output records are produced exactly once, even in the presence of failures and restarts.

## `Alo` Kafka Receiver
Reception of Kafka records can be decorated with Atleon's `Alo` abstraction, which enables transparent management of acknowledgement, propagation of per-element context (metrics, tracing, metadata, etc.), and convenient infrastructure interoperability. In order to receive messages from Kafka, you will need to construct an [AloKafkaReceiver](../tree/main/kafka/src/main/java/io/atleon/kafka/AloKafkaReceiver.java). `AloKafkaReceiver` is backed by a [Kafka Consumer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/KafkaConsumer.html) and can be configured with all of the natively supported configs from [ConsumerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/ConsumerConfig.html).

The following table shows all of the **required** configurations for building an `AloKafkaReceiver`:

| Configuration        | Description                                                                                   | Example                                                      |
|----------------------|-----------------------------------------------------------------------------------------------|--------------------------------------------------------------|
| `bootstrap.servers`  | A list of host/port pairs to use for establishing the initial connection to the Kafka cluster | `"localhost:9092"`                                           |
| `client.id`          | An id string used to identify the consumer and to pass to the server when making requests     | `"my-stream"`                                                |
| `group.id`           | A unique string that identifies the consumer group this stream belongs to                     | `"my-application-my-stream"`                                 |
| `key.deserializer`   | Qualified class name of a Kafka Deserializer used to deserialize ConsumerRecord keys          | `"org.apache.kafka.common.serialization.StringDeserializer"` |
| `value.deserializer` | Qualified class name of a Kafka Deserializer used to deserialize ConsumerRecord values        | `"org.apache.kafka.common.serialization.StringDeserializer"` |

Example construction of `AloKafkaRecevier`:
```java
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Example {
    public static AloKafkaReceiver<String, String> buildKafkaReceiver() {
        KafkaConfigSource configSource = KafkaConfigSource.useClientIdAsName()
            .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .with(CommonClientConfigs.CLIENT_ID_CONFIG, "my-stream")
            .with(ConsumerConfig.GROUP_ID_CONFIG, "my-application-my-stream")
            .with(ConsumerConfig.KEY_DESERIALIZER_CONFIG, StringDeserializer.class.getName())
            .with(ConsumerConfig.VALUE_DESERIALIZER_CONFIG, StringDeserializer.class.getName());
        return AloKafkaReceiver.from(configSource);
    }
}
```

Once you have an `AloKafkaReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from Kafka.

## `Alo` Kafka Sender
You can send `Alo` decorated records to Kafka using [AloKafkaSender](../tree/main/kafka/src/main/java/io/atleon/kafka/AloKafkaSender.java). `AloKafkaSender` is backed by a [Kafka Producer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/KafkaProducer.html) and can be configured with all the natively supported configs from [ProducerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/ProducerConfig.html).

The following table shows all the **required** configurations for building an `AloKafkaSender`:

| Configuration       | Description                                                                                   | Example                                                    |
|---------------------|-----------------------------------------------------------------------------------------------|------------------------------------------------------------|
| `bootstrap.servers` | A list of host/port pairs to use for establishing the initial connection to the Kafka cluster | `"localhost:9092"`                                         |
| `client.id`         | An id string used to identify the consumer and to pass to the server when making requests     | `"my-stream"`                                              |
| `key.serializer`    | Qualified class name of a Kafka Serializer used to serialize ProducerRecord keys              | `"org.apache.kafka.common.serialization.StringSerializer"` |
| `value.serializer`  | Qualified class name of a Kafka Serializer used to serialize ProducerRecord values            | `"org.apache.kafka.common.serialization.StringSerializer"` |

Example construction of `AloKafkaSender`:
```java
import io.atleon.kafka.AloKafkaSender;
import io.atleon.kafka.KafkaConfigSource;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class Example {
    public static AloKafkaSender<String, String> buildKafkaSender() {
        KafkaConfigSource configSource = KafkaConfigSource.useClientIdAsName()
            .with(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .with(CommonClientConfigs.CLIENT_ID_CONFIG, "my-stream")
            .with(ProducerConfig.KEY_SERIALIZER_CONFIG, StringSerializer.class.getName())
            .with(ProducerConfig.VALUE_SERIALIZER_CONFIG, StringSerializer.class.getName());
        return AloKafkaSender.from(configSource);
    }
}
```

Once you have an `AloKafkaSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing Kafka data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [KafkaSenderResult](../tree/main/kafka/src/main/java/io/atleon/kafka/KafkaSenderResult.java) which must be subscribed to in order for messages to actually be sent. 

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).