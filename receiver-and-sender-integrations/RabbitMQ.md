Atleon provides out-of-the-box integration with [RabbitMQ](https://www.rabbitmq.com/), which is available from Maven Central as `io.atleon:atleon-rabbitmq`.

## Low-Level RabbitMQReceiver

`io.atleon.rabbitmq.RabbitMQReceiver` provides low-level reactive consumption of RabbitMQ messages with manual settlement controls. It wraps deliveries as `RabbitMQReceiverMessage` objects that expose settlement methods (ack, reject, requeue).

The following table shows all the **required** configurations for building a `RabbitMQReceiver`:

| Configuration                 | Description                                                                                  | Example                  |
|-------------------------------|----------------------------------------------------------------------------------------------|--------------------------|
| [`host`&#124;`hosts`]         | Single (`host`) or comma-delimited set (`hosts`) of `<host>[:<port>]` specifier(s)           | `"localhost"`            |
| `port`                        | The port to use to connect to hosts (where the port is not explicitly given)                 | `5672`                   |
| [`virtual_host`&#124;`vhost`] | Virtual host                                                                                 | `"/"`                    |
| `username`                    | Username to use for authentication                                                           | `"guest"`                |
| `password`                    | Password to use for authentication                                                           | `"guest"`                |

### Basic Usage

```java
import io.atleon.rabbitmq.RabbitMQReceiver;
import io.atleon.rabbitmq.RabbitMQReceiverMessage;
import io.atleon.rabbitmq.RabbitMQReceiverOptions;
import com.rabbitmq.client.ConnectionFactoryConfigurator;

public class BasicReceiverExample {

    public static void main(String[] args) {
        RabbitMQReceiverOptions options = RabbitMQReceiverOptions.newBuilder()
            .connectionProperty(ConnectionFactoryConfigurator.HOST, "localhost")
            .connectionProperty(ConnectionFactoryConfigurator.PORT, 5672)
            .connectionProperty(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .connectionProperty(ConnectionFactoryConfigurator.USERNAME, "guest")
            .connectionProperty(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .build();

        RabbitMQReceiver receiver = RabbitMQReceiver.create(options);

        // Manual settlement - you control when messages are acknowledged
        receiver.receiveManual("my-queue")
            .subscribe(message -> {
                // Process the message
                System.out.println("Received: " + new String(message.body()));
                // Acknowledge the message after successful processing
                message.settleWithAck();
            });
    }
}
```

### Error Handling with Settlement

```java
public class ErrorHandlingReceiverExample {

    public static void main(String[] args) {
        RabbitMQReceiver receiver = RabbitMQReceiver.create(options);

        receiver.receiveManual("my-queue")
            .doOnNext(message -> {
                try {
                    // Process the message
                    processMessage(message.body());
                    message.settleWithAck(); // Success
                } catch (Exception e) {
                    // Requeue for retry, or reject to dead-letter
                    message.settleWithRequeue();
                }
            }) // Can use other failure-recovery operators here, like retry or onErrorResume
            .subscribe();
    }
}
```

### Configuring Receiver Options

The `RabbitMQReceiverOptions` builder provides control over reception behavior:

```java
public class ConfiguredReceiverExample {

    public static void main(String[] args) {
        RabbitMQReceiverOptions options = RabbitMQReceiverOptions.newBuilder()
            .connectionProperty(ConnectionFactoryConfigurator.HOST, "localhost")
            .connectionProperty(ConnectionFactoryConfigurator.PORT, 5672)
            .connectionProperty(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .connectionProperty(ConnectionFactoryConfigurator.USERNAME, "guest")
            .connectionProperty(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .prefetch(256)                           // Max unacknowledged messages per subscription
            .consumerTag("my-consumer")              // Consumer identification tag
            .closeTimeout(Duration.ofSeconds(30))    // Timeout for connection close
            .build();

        RabbitMQReceiver receiver = RabbitMQReceiver.create(options);

        receiver.receiveManual("my-queue")
            .subscribe(message -> {
                System.out.println("Received: " + new String(message.body()));
                message.settleWithAck();
            });
    }
}
```

## Low-Level RabbitMQSender

`io.atleon.rabbitmq.RabbitMQSender` provides low-level reactive sending of RabbitMQ messages. Messages are wrapped as `RabbitMQSenderMessage` objects and results are emitted as `RabbitMQSenderResult` objects.

The following table shows all the **required** configurations for building a `RabbitMQSender`:

| Configuration                 | Description                                                                                  | Example                  |
|-------------------------------|----------------------------------------------------------------------------------------------|--------------------------|
| [`host`&#124;`hosts`]         | Single (`host`) or comma-delimited set (`hosts`) of `<host>[:<port>]` specifier(s)           | `"localhost"`            |
| `port`                        | The port to use to connect to hosts (where the port is not explicitly given)                 | `5672`                   |
| [`virtual_host`&#124;`vhost`] | Virtual host                                                                                 | `"/"`                    |
| `username`                    | Username to use for authentication                                                           | `"guest"`                |
| `password`                    | Password to use for authentication                                                           | `"guest"`                |

### Basic Usage

```java
import io.atleon.rabbitmq.RabbitMQSender;
import io.atleon.rabbitmq.RabbitMQSenderMessage;
import io.atleon.rabbitmq.RabbitMQSenderOptions;
import com.rabbitmq.client.ConnectionFactoryConfigurator;

public class BasicSenderExample {

    public static void main(String[] args) {
        RabbitMQSenderOptions options = RabbitMQSenderOptions.newBuilder()
            .connectionProperty(ConnectionFactoryConfigurator.HOST, "localhost")
            .connectionProperty(ConnectionFactoryConfigurator.PORT, 5672)
            .connectionProperty(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .connectionProperty(ConnectionFactoryConfigurator.USERNAME, "guest")
            .connectionProperty(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .build();

        RabbitMQSender sender = RabbitMQSender.create(options);
        try {
            // Send a single message
            sender.send(
                RabbitMQSenderMessage.<Void>newBuilder()
                    .exchange("my-exchange")
                    .routingKey("my-routing-key")
                    .body("Hello, RabbitMQ!".getBytes())
                    .build()
            ).block();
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
        RabbitMQSender sender = RabbitMQSender.create(options);

        // Send multiple messages
        Flux<RabbitMQSenderMessage<Object>> messages = Flux.just(
            RabbitMQSenderMessage.<Object>newBuilder()
                .exchange("my-exchange").routingKey("key").body("message-1".getBytes()).build(),
            RabbitMQSenderMessage.<Object>newBuilder()
                .exchange("my-exchange").routingKey("key").body("message-2".getBytes()).build(),
            RabbitMQSenderMessage.<Object>newBuilder()
                .exchange("my-exchange").routingKey("key").body("message-3".getBytes()).build()
        );

        sender.send(messages)
            .doOnNext(result -> System.out.println("Sent to exchange: " + result.exchange()))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

### Error Handling Strategies

The RabbitMQSender provides different error handling approaches:

```java
public class ErrorHandlingSenderExample {

    public static void main(String[] args) {
        RabbitMQSender sender = RabbitMQSender.create(options);

        Flux<RabbitMQSenderMessage<Object>> messages = // ... your messages

        // 1. Immediate error - stops on first failure
        sender.send(messages)
            .doOnError(error -> System.err.println("Send failed: " + error))
            .subscribe();

        // 2. Delegate error - errors are captured in results, processing continues
        sender.sendDelegateError(messages)
            .doOnNext(result -> {
                if (result.failureCause().isPresent()) {
                    System.err.println("Message failed: " + result.failureCause().get());
                } else {
                    System.out.println("Message sent successfully");
                }
            })
            .subscribe();
    }
}
```

## `Alo` RabbitMQ Receiver

Reception of RabbitMQ messages can be decorated with Atleon's `Alo` abstraction, which enables transparent management of acknowledgement, propagation of per-element context (metrics, tracing, metadata, etc.), and convenient infrastructure interoperability. In order to receive messages from RabbitMQ, you will need to construct an [AloRabbitMQReceiver](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQReceiver.java). `AloRabbitMQReceiver` is backed by a RabbitMQ [ConnectionFactory](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactory.html) which is configured using [ConnectionFactoryConfigurator](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactoryConfigurator.html). As such, all configurations supported by the Configurator are supported for configuring receiving.

The following table shows the **required** configurations for building an `AloRabbitMQReceiver` (supplemented by common configurations above):

| Configuration                         | Description                                                                                                                                                 | Example Value                                 |
|---------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------|
| `rabbitmq.receiver.body.deserializer` | Qualified class name of [BodyDeserializer](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/BodyDeserializer.java) used to deserialize message bodies | `"io.atleon.rabbitmq.StringBodyDeserializer"` |

Note that unlike Kafka (where serializers/deserializers are a native client configuration), RabbitMQ natively works with `byte[]` message bodies. The `rabbitmq.receiver.body.deserializer` configuration is an Atleon-specific enablement that allows typed deserialization of message bodies. All available Atleon-specific receiver configuration options can be found in [AloRabbitMQReceiver](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQReceiver.java).

Example construction of `AloRabbitMQReceiver`:
```java
import com.rabbitmq.client.ConnectionFactoryConfigurator;
import io.atleon.rabbitmq.AloRabbitMQReceiver;
import io.atleon.rabbitmq.RabbitMQConfigSource;
import io.atleon.rabbitmq.StringBodyDeserializer;

public class Example {
    public static AloRabbitMQReceiver<String> buildRabbitMQReceiver() {
        RabbitMQConfigSource configSource = RabbitMQConfigSource.unnamed()
            .with(ConnectionFactoryConfigurator.HOST, "localhost")
            .with(ConnectionFactoryConfigurator.PORT, 5672)
            .with(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .with(ConnectionFactoryConfigurator.USERNAME, "guest")
            .with(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .with(AloRabbitMQReceiver.BODY_DESERIALIZER_CONFIG, StringBodyDeserializer.class.getName());
        return AloRabbitMQReceiver.create(configSource);
    }
}
```

Once you have an `AloRabbitMQReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from RabbitMQ.

## `Alo` RabbitMQ Sender

You can send `Alo` decorated messages to RabbitMQ using [AloRabbitMQSender](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQSender.java). `AloRabbitMQSender` is backed by a RabbitMQ [ConnectionFactory](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactory.html) which is configured using [ConnectionFactoryConfigurator](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactoryConfigurator.html). As such, all configurations supported by the Configurator are supported for configuring sending.

The following table shows the **required** configurations for building an `AloRabbitMQSender` (supplemented by common configurations above):

| Configuration                     | Description                                                                                                                                             | Example Value                               |
|-----------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------|
| `rabbitmq.sender.body.serializer` | Qualified class name of [BodySerializer](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/BodySerializer.java) used to serialize message bodies | `"io.atleon.rabbitmq.StringBodySerializer"` |

Note that unlike Kafka (where serializers/deserializers are a native client configuration), RabbitMQ natively works with `byte[]` message bodies. The `rabbitmq.sender.body.serializer` configuration is an Atleon-specific enablement that allows typed serialization of message bodies. All available Atleon-specific sender configuration options can be found in [AloRabbitMQSender](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQSender.java).

Example construction of `AloRabbitMQSender`:
```java
import com.rabbitmq.client.ConnectionFactoryConfigurator;
import io.atleon.rabbitmq.AloRabbitMQSender;
import io.atleon.rabbitmq.RabbitMQConfigSource;
import io.atleon.rabbitmq.StringBodySerializer;

public class Example {
    public static AloRabbitMQSender<String> buildRabbitMQSender() {
        RabbitMQConfigSource configSource = RabbitMQConfigSource.unnamed()
            .with(ConnectionFactoryConfigurator.HOST, "localhost")
            .with(ConnectionFactoryConfigurator.PORT, 5672)
            .with(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .with(ConnectionFactoryConfigurator.USERNAME, "guest")
            .with(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .with(AloRabbitMQSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloRabbitMQSender.create(configSource);
    }
}
```

Once you have an `AloRabbitMQSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing RabbitMQ data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [RabbitMQSenderResult](../tree/main/infrastructures/rabbitmq/src/main/java/io/atleon/rabbitmq/RabbitMQSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).