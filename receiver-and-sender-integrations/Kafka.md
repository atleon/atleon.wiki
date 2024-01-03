Atleon provides an out-of-the-box integration with [Kafka](https://kafka.apache.org/).

Kafka resources are created using instances of [KafkaConfigSource](../tree/main/kafka/src/main/java/io/atleon/kafka/KafkaConfigSource.java).

## Receiving
In order to receive messages from Kafka, you will need to construct an [AloKafkaReceiver](../tree/main/kafka/src/main/java/io/atleon/kafka/AloKafkaReceiver.java). `AloKafkaReceiver` is backed by a [Kafka Consumer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/KafkaConsumer.html) and can be configured with all of the natively supported configs from [ConsumerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/consumer/ConsumerConfig.html).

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

## Sending
In order to send messages to Kafka, you will need to construct an [AloKafkaSender](../tree/main/kafka/src/main/java/io/atleon/kafka/AloKafkaSender.java). `AloKafkaSender` is backed by a [Kafka Producer](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/KafkaProducer.html) and can be configured with all of the natively supported configs from [ProducerConfig](https://javadoc.io/doc/org.apache.kafka/kafka-clients/latest/org/apache/kafka/clients/producer/ProducerConfig.html).

The following table shows all of the **required** configurations for building an `AloKafkaSender`:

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