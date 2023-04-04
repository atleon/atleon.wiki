Atleon provides an out-of-the-box integration with [RabbitMQ](https://www.rabbitmq.com/)

RabbitMQ resources are created using instances of [RabbitMQConfigSource](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/RabbitMQConfigSource.java)

## Receiving
In order to receive messages from RabbitMQ, you will need to construct an [AloRabbitMQReciever](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQReceiver.java). `AloRabbitMQReceiver` is backed by a RabbitMQ [ConnectionFactory](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactory.html) which is configured using [ConnectionFactoryConfigurator](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactoryConfigurator.html). As such, all configurations supported by the Configurator are supported for configuring receiving.

The following table shows all of the **required** configurations for building an `AloRabbitMQReceiver`:

| Configuration                 | Description                                                                                                                                                 | Example Value                               |
|-------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------|---------------------------------------------|
| [`host`&#124;`hosts`]         | Single (`host`) or comma-delimited set (`hosts`) of `<host>[:<port>]` specifier(s) for connecting to cluster                                                | `localhost`                                 |
| `port`                        | The port to use to connect to hosts (where the port is not explicitly given)                                                                                | `5672`                                      |
| [`vhost`&#124;`virtual_host`] | Virtual host                                                                                                                                                | `/`                                         |
| `ssl`                         | SSL protocol to use, or `disabled`                                                                                                                          | `disabled`                                  |
| `username`                    | Username to use for authentication                                                                                                                          | `"guest"`                                   |
| `password`                    | Password to use for authentication                                                                                                                          | `"guest"`                                   |
| `body.deserializer`           | Qualified class name of [BodyDeserializer](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/BodyDeserializer.java) used to deserialize message bodies | `io.atleon.rabbitmq.StringBodyDeserializer` |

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
        return AloRabbitMQReceiver.from(configSource);
    }
}
```

Once you have an `AloRabbitMQReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from RabbitMQ.

## Sending
In order to send messages to RabbitMQ, you will need to construct an [AloRabbitMQSender](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/AloRabbitMQSender.java). `AloRabbitMQSender` is backed by a RabbitMQ [ConnectionFactory](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactory.html) which is configured using [ConnectionFactoryConfigurator](https://javadoc.io/doc/com.rabbitmq/amqp-client/latest/com/rabbitmq/client/ConnectionFactoryConfigurator.html). As such, all configurations supported by the Configurator are supported for configuring sending.

The following table shows all of the **required** configurations for building an `AloRabbitMQSender`:

| Configuration                 | Description                                                                                                                                             | Example Value                             |
|-------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------|
| [`host`&#124;`hosts`]         | Single (`host`) or comma-delimited set (`hosts`) of `<host>[:<port>]` specifier(s) for connecting to cluster                                                | `localhost`                                 |
| `port`                        | The port to use to connect to hosts (where the port is not explicitly given)                                                                                | `5672`                                      |
| [`vhost`&#124;`virtual_host`] | Virtual host                                                                                                                                                | `/`                                         |
| `ssl`                         | SSL protocol to use, or `disabled`                                                                                                                          | `disabled`                                  |
| `username`                    | Username to use for authentication                                                                                                                          | `"guest"`                                   |
| `password`                    | Password to use for authentication                                                                                                                          | `"guest"`                                   |
| `body.serializer`             | Qualified class name of [BodySerializer](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/BodySerializer.java) used to deserialize message bodies | `io.atleon.rabbitmq.StringBodySerializer` |

Example construction of `AloRabbitMQReceiver`:
```java
import com.rabbitmq.client.ConnectionFactoryConfigurator;
import io.atleon.rabbitmq.AloRabbitMQSender;
import io.atleon.rabbitmq.RabbitMQConfigSource;
import io.atleon.rabbitmq.StringBodySerializer;

public class Example {
    public static AloRabbitMQSender<String> buildRabbitMQReceiver() {
        RabbitMQConfigSource configSource = RabbitMQConfigSource.unnamed()
            .with(ConnectionFactoryConfigurator.HOST, "localhost")
            .with(ConnectionFactoryConfigurator.PORT, 5672)
            .with(ConnectionFactoryConfigurator.VIRTUAL_HOST, "/")
            .with(ConnectionFactoryConfigurator.USERNAME, "guest")
            .with(ConnectionFactoryConfigurator.PASSWORD, "guest")
            .with(AloRabbitMQSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloRabbitMQSender.from(configSource);
    }
}
```

Once you have an `AloRabbitMQSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing RabbitMQ data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [RabbitMQSenderResult](../tree/main/rabbitmq/src/main/java/io/atleon/rabbitmq/RabbitMQSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java)