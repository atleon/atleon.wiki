Atleon provides an out-of-the-box integration with [Kafka](https://kafka.apache.org/), which is available from Maven Central as `io.atleon:atleon-kafka`.

## Low-Level KafkaReceiver

`io.atleon.kafka.KafkaReceiver` provides low-level reactive consumption of Kafka records with various acknowledgement controls. It wraps consumer records as `KafkaReceiverRecord` objects that expose acknowledgement methods.

The following table shows all the **required** configurations for building a `KafkaReceiver`:

| Configuration        | Description                                                                                   | Example                                                      |
|----------------------|-----------------------------------------------------------------------------------------------|--------------------------------------------------------------|
| `bootstrap.servers`  | A list of host/port pairs to use for establishing the initial connection to the Kafka cluster | `"localhost:9092"`                                           |
| `client.id`          | An id string used to identify the consumer and to pass to the server when making requests     | `"my-stream"`                                                |
| `group.id`           | A unique string that identifies the consumer group this client belongs to                     | `"my-application-my-stream"`                                 |
| `key.deserializer`   | Qualified class name of a Kafka Deserializer used to deserialize ConsumerRecord keys          | `"org.apache.kafka.common.serialization.StringDeserializer"` |
| `value.deserializer` | Qualified class name of a Kafka Deserializer used to deserialize ConsumerRecord values        | `"org.apache.kafka.common.serialization.StringDeserializer"` |

### Basic Usage

```java
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaReceiverRecord;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

public class BasicReceiverExample {

    public static void main(String[] args) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, "example")
            .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group")
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        // Manual acknowledgement - you control when records are acknowledged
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

### Error Handling with Negative Acknowledgement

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
                    // Negative acknowledgement causes error and reprocessing
                    record.nacknowledge(e);
                }
            }) // Can use other failure-recovery operators here, like retry or onErrorResume
            .subscribe();
    }
}
```

### Auto-Acknowledgement Mode

For simple use cases where you don't need manual control over acknowledgements:

```java
import java.util.function.Function;

public class AutoAckReceiverExample {

    public static void main(String[] args) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties)
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        // Auto acknowledgement - records are automatically acknowledged after emission
        receiver.receiveAutoAck(Collections.singletonList("my-topic"))
            .concatMap(Function.identity())
            .subscribe(record -> {
                // Process the record - it's automatically acknowledged upon successful processing
                System.out.println("Received: " + record.value());
            });
    }
}
```

### Bounded Consumption
Atleon also supports consuming a finite range of data from Kafka topics. Here are some examples:

```java
import java.util.Collections;

public class BoundedConsumptionExample {

    public static void main(String[] args) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, "example")
            .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, "my-consumer-group") // Required for stateful consumption
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .commitlessOffsets(true) // Make consumption stateless, if desired
            .build();

        KafkaReceiver<String, String> receiver = KafkaReceiver.create(options);

        Instant now = Instant.now();
        OffsetRange earliestToLatest = OffsetCriteria.earliest().to(OffsetCriteria.latest());
        OffsetRange lastDay = OffsetCriteria.timestamp(now.minus(Duration.ofDays(1)))
            .to(OffsetCriteria.timestamp(now));

        List<ConsumerRecord<String, String>> snapshotRecords = receiver
            .receiveAutoAckInRanges(Collections.singletonList("topic"), earliestToLatest)
            .concatMap(Function.identity()) // Must ensure acknowledgement triggering
            .collectList()
            .block();
        List<ConsumerRecord<String, String>> lastDayRecords = receiver
            .receiveManualInRanges("topic", lastDay)
            .doOnNext(KafkaReceiverRecord::acknowledge)
            .map(KafkaReceiverRecord::consumerRecord)
            .collectList()
            .block();
    }
}
```

## Low-Level KafkaSender

`io.atleon.kafka.KafkaSender` provides low-level reactive production of Kafka records. Records are wrapped as `KafkaSenderRecord` objects and results are emitted as `KafkaSenderResult` objects.

The following table shows all the **required** configurations for building a `KafkaSender`:

| Configuration       | Description                                                                                   | Example                                                    |
|---------------------|-----------------------------------------------------------------------------------------------|------------------------------------------------------------|
| `bootstrap.servers` | A list of host/port pairs to use for establishing the initial connection to the Kafka cluster | `"localhost:9092"`                                         |
| `client.id`         | An id string used to identify the consumer and to pass to the server when making requests     | `"my-stream"`                                              |
| `key.serializer`    | Qualified class name of a Kafka Serializer used to serialize ProducerRecord keys              | `"org.apache.kafka.common.serialization.StringSerializer"` |
| `value.serializer`  | Qualified class name of a Kafka Serializer used to serialize ProducerRecord values            | `"org.apache.kafka.common.serialization.StringSerializer"` |

### Basic Usage

```java
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.KafkaSenderRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

public class BasicSenderExample {

    public static void main(String[] args) {
        KafkaSenderOptions<String, String> options = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, "example")
            .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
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
        KafkaSenderOptions<String, String> options = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, "example")
            .producerProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transaction-id")
            .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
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
import org.apache.kafka.clients.producer.ProducerConfig;

import java.util.Collections;
import java.util.HashMap;

public class ExactlyOnceProcessingExample {

    public static void main(String[] args) {
        String inputTopic = "input-topic";
        String outputTopic = "output-topic";

        // 1. Configure transactional producer
        KafkaSenderOptions<String, String> senderOptions = KafkaSenderOptions.<String, String>newBuilder()
            .producerProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .producerProperty(ProducerConfig.CLIENT_ID_CONFIG, "example")
            .producerProperty(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "my-transactional-id")
            .producerProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .producerProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
            .build();

        KafkaSender<String, String> sender = KafkaSender.create(senderOptions);

        // 2. Configure consumer
        KafkaReceiverOptions<String, String> receiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, "example")
            .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, "my-processor-group")
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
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
        KafkaReceiverOptions<String, String> downstreamReceiverOptions = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
            .consumerProperty(ConsumerConfig.GROUP_ID_CONFIG, "my-processor-group")
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
            .consumerProperty(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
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
4. **Failure Handling**: If any part of the processing fails (record transformation, sending, or acknowledgement), the entire transaction is aborted, and no offsets are committed.

This setup ensures that your stream processing application achieves exactly-once semantics: each input record is processed exactly once, and the corresponding output records are produced exactly once, even in the presence of failures and restarts.

## `Alo` Kafka Receiver
Reception of Kafka records can be decorated with Atleon's `Alo` abstraction, which enables transparent management of acknowledgement, propagation of per-element context (metrics, tracing, metadata, etc.), and convenient infrastructure interoperability. In order to receive messages from Kafka, you will need to construct an [AloKafkaReceiver](../tree/main/infrastructures/kafka/src/main/java/io/atleon/kafka/AloKafkaReceiver.java). `AloKafkaReceiver` is backed by a [Kafka Consumer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/KafkaConsumer.html) and can be configured with all of the natively supported configs from [ConsumerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/ConsumerConfig.html).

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
        return AloKafkaReceiver.create(configSource);
    }
}
```

Once you have an `AloKafkaReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from Kafka.

## `Alo` Kafka Sender
You can send `Alo` decorated records to Kafka using [AloKafkaSender](../tree/main/infrastructures/kafka/src/main/java/io/atleon/kafka/AloKafkaSender.java). `AloKafkaSender` is backed by a [Kafka Producer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/KafkaProducer.html) and can be configured with all the natively supported configs from [ProducerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/ProducerConfig.html).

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
        return AloKafkaSender.create(configSource);
    }
}
```

Once you have an `AloKafkaSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing Kafka data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [KafkaSenderResult](../tree/main/infrastructures/kafka/src/main/java/io/atleon/kafka/KafkaSenderResult.java) which must be subscribed to in order for messages to actually be sent. 

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).

## Advanced Usage

The following options are available for advanced client usage/configurations.

### Configuring with Spring Boot KafkaProperties

If you are accustomed to using Spring Boot's [KafkaProperties](https://docs.spring.io/spring-boot/api/java/org/springframework/boot/kafka/autoconfigure/KafkaProperties.html) to configure your Kafka clients, the following example shows how you can use beans of that type to help construct Atleon clients:

```java
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class KafkaPropertiesExample {
    @Bean
    public KafkaReceiver<String, String> kafkaReceiver(KafkaProperties kafkaProperties) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(kafkaProperties.buildConsumerProperties())
            .consumerProperty(ConsumerConfig.KEY_DESERIALIZER_CONFIG, StringDeserializer.class.getName())
            .consumerProperty(ConsumerConfig.VALUE_DESERIALIZER_CONFIG, StringDeserializer.class.getName())
            .build();
        return KafkaReceiver.create(options);
    }

    @Bean
    public AloKafkaReceiver<String, String> buildAloKafkaReceiver(KafkaProperties kafkaProperties) {
        return KafkaConfigSource.useClientIdAsName()
            .withAll(kafkaProperties.buildConsumerProperties())
            .with(ConsumerConfig.KEY_DESERIALIZER_CONFIG, StringDeserializer.class.getName())
            .with(ConsumerConfig.VALUE_DESERIALIZER_CONFIG, StringDeserializer.class.getName())
            .as(AloKafkaReceiver::create);
    }
}
```

### Authenticating with (m)TLS/SSL

As receiver and sender clients are built on top of [KafkaConsumer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/KafkaConsumer.html) and [KafkaProducer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/KafkaProducer.html) respectively, you can configure (m)TLS/SSL according to [available documentation](https://docs.confluent.io/platform/current/kafka/configure-mds/mutual-tls-auth-rbac.html#ak-tls-ssl-settings). The following example shows how to configure Atleon clients with (m)TLS/SSL:

```java
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.util.HashMap;

public class TlsExample {
    public static KafkaReceiver<String, String> buildKafkaReceiver() {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties())
            .build();
        return KafkaReceiver.create(options);
    }

    public static AloKafkaReceiver<String, String> buildAloKafkaReceiver() {
        return KafkaConfigSource.useClientIdAsName()
            .withAll(consumerProperties())
            .as(AloKafkaReceiver::create);
    }

    private static Map<String, Object> consumerProperties() {
        Map<String, String> consumerProperties = new HashMap<>();
        consumerProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "client-id");
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "my-processor-group");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(SslConfigs.SSL_PROTOCOL_CONFIG, "SSL");
        consumerProperties.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, "/etc/kafka/secrets/.../client.truststore.jks");
        consumerProperties.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, "<password>");
        consumerProperties.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, "/etc/kafka/secrets/.../client.keystore.jks");
        consumerProperties.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, "<password>");
        consumerProperties.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, "<password>");
        return consumerProperties;
    }
}
```

#### (m)TLS/SSL via Spring `SslBundle`

If you are developing in a Spring Boot application and using Spring's [`SslBundle`](https://docs.spring.io/spring-boot/api/java/org/springframework/boot/ssl/SslBundle.html) to drive (m)TLS/SSL authentication, you can leverage Spring's provided implementation of [`SslEngineFactory`](https://kafka.apache.org/31/javadoc/org/apache/kafka/common/security/auth/SslEngineFactory.html) to configure authentication.

```java
import io.atleon.kafka.AloKafkaReceiver;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.autoconfigure.kafka.SslBundleSslEngineFactory;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.HashMap;

@Configuration
public class TlsExample {
    @Bean
    public KafkaReceiver<String, String> kafkaReceiver(SslBundles sslBundles) {
        KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
            .consumerProperties(consumerProperties(sslBundles.getBundle("kafka")))
            .build();
        return KafkaReceiver.create(options);
    }

    @Bean
    public AloKafkaReceiver<String, String> buildAloKafkaReceiver(SslBundles sslBundles) {
        return KafkaConfigSource.useClientIdAsName()
            .withAll(consumerProperties(sslBundles.getBundle("kafka")))
            .as(AloKafkaReceiver::create);
    }

    private static Map<String, Object> consumerProperties(SslBundle sslBundle) {
        Map<String, String> consumerProperties = new HashMap<>();
        consumerProperties.put(ConsumerConfig.CLIENT_ID_CONFIG, "client-id");
        consumerProperties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProperties.put(ConsumerConfig.GROUP_ID_CONFIG, "my-processor-group");
        consumerProperties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProperties.put(SslConfigs.SSL_ENGINE_FACTORY_CLASS_CONFIG, SslBundleSslEngineFactory.class.getName());
        consumerProperties.put(SslBundle.class.getName(), sslBundle);
        return consumerProperties;
    }
}
```