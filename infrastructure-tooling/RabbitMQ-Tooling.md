Atleon provides the following (non-infinite-streaming) tooling for Kafka.

## RabbitMQ Routing Initializer
In order to quickly ensure that a RabbitMQ broker is setup with required exchanges, queues, and bindings, Atleon provides a utility called `io.atleon.rabbitmq.RoutingInitializer`. Here is an example of using it:

```java
public class Example {
    
    public static void main(String[] args) {
        RabbitMQConfigSource configSource = RabbitMQConfigSource.unnamed()
            .with(ConnectionFactoryConfigurator.HOST, "localhost")
            .with(ConnectionFactoryConfigurator.PORT, 5672);
        
        RoutingInitializer.using(configSource.createConnectionFactoryNow())
            .addExchangeDeclaration(ExchangeDeclaration.topic("exchange-name"))
            .addQueueDeclaration(QueueDeclaration.named("queue-name"))
            .addQueueBinding(QueueBinding.forQueue("queue-name").toExchange("exchange-name").usingRoutingKey("#"))
            .run();
    }
}
```