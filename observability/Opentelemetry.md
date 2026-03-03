You can decorate the consumption and processing of data in your message processing pipelines with distributed tracing using extensions of [TracingAloConsumptionDecorator](../tree/main/observability/opentelemetry/src/main/java/io/atleon/opentelemetry/TracingAloConsumptionDecorator.java). This decoration causes traces on `Alo` operations to be exported through Opentelemetry and is available through the following dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-opentelemetry</artifactId>
        <version>${atleon.version}</version>
    </dependency>
</dependencies>
```

It is possible to have Opentelemetry tracing decoration automatically applied to `Alo` items by including the following auto-decoration dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-opentelemetry-tracing-auto</artifactId>
        <version>${atleon.version}</version>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

### Distributed Tracing Behavior
Each received message is treated as its own context and will have a `Span` associated with it. That `Span` will be activated upon entry to any given mapping operation and deactivated on return. The same span is propagated with each message transformation, including one-to-one mappings and one-to-many ("fan-out") operations. With "fan-in" operations, such as deduplication or micro-batching, a *new* span is created (when more than one message is fanned in), and indicates that it "follows" from each of the originating messages' spans.

### Exported Span Names and Attributes
The exported span names and attributes are based on the message broker infrastructure being consumed from:

| Broker   | Span Name                 | Attributes                                                                                                                                                                                                                                                                                         |
|----------|---------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| Kafka    | `atleon.receive.kafka`    | `client_id`: The client ID of the stream<br>`group_id`: The consumer group ID used by the stream<br>`topic`: The topic from which a message originates<br>`partition`: The partition in the topic from which a message originates<br>`offset`: The offset of the received message in its partition |
| RabbitMQ | `atleon.receive.rabbitmq` | `queue`: The name of the queue from which a message originates<br>`exchange`: The exchange the message was sent to<br>`routing_key`: The routing key that was used to send the message                                                                                                             |
| AWS SQS  | `atleon.receive.aws.sqs`  | `queue_url`: The URL of the queue from which a message originates<br>`receipt_handle`: The receipt handle of the received message<br>`message_id`: The ID of the received message                                                                                                                  |