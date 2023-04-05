You can decorate the processing of data in your message processing pipelines using extensions of [MeteringAloDecorator](../tree/main/micrometer/src/main/java/io/atleon/micrometer/MeteringAloDecorator.java). This decoration causes metrics concerning `Alo` to be exported through Micrometer and is available through the following dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-micrometer</artifactId>
        <version>${atleon.version}</version>
    </dependency>
</dependencies>
```

It is possible to have Micrometer decoration automatically applied to `Alo` items by including the following auto-decoration dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-micrometer-auto</artifactId>
        <version>${atleon.version}</version>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

### Exported metrics
The following metrics are exported when Micrometer decoration is activated:

| Metric                | Type    | Description                                                           |
|-----------------------|---------|-----------------------------------------------------------------------|
| `atleon.alo.start`    | Counter | The number of received `Alo` items                                    |
| `atleon.alo.duration` | Timer   | The processing time of each `Alo` item (reception to acknowledgement) |

Each metric has a `type` indicating the message broker type being consumed from. Based on that type, there are other specific tags applied:

| Broker   | `type`     | Tags                                                                                        |
|----------|------------|---------------------------------------------------------------------------------------------|
| Kafka    | `kafka`    | `client`: The client ID of the stream<br>`topic`: The topic from which a message comes from |
| RabbitMQ | `rabbitmq` | `queue`: The name of the queue from which a message comes from                              |
| AWS SQS  | `sqs`      | `queueUrl`: The URL of the queue from which a message comes from                            |

### Native Infrastructure metrics
The `atleon-micrometer` module also provides bridges for certain native metrics.

#### Kafka
For both sending and receiving, you can configure [AloKafkaMetricsReporter](../tree/main/micrometer/src/main/java/io/atleon/micrometer/AloKafkaMetricsReporter.java) under `metric.reporters` for your Receiver and Sender configs. This will cause Kafka-native metrics concerning receiving and/or sending to be exported to Micrometer. These metrics include aspects like consumer lag, consumption rate, request rate, and others.