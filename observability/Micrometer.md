You can decorate the processing of elements in your message processing pipelines with various decorator and observer interfaces:
- [`MeteringAloSignalListenerFactory`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloSignalListenerFactory.java) exports metrics about reactive signals at any given point in a reactive `Alo` pipeline (e.g. throughput, (uncaught) errors, etc.)
- [`MeteringAloDecorator`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloDecorator.java) exports metrics regarding `Alo` processing, like processing duration (reception emission to acknowledgement)
- [`MeteringAloQueueListener`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloQueueListener.java) exports metrics regarding the queuing of `Alo` acknowledgement when active (e.g. number of in-flight `Alo` elements)

These resources are available through the following dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-micrometer</artifactId>
        <version>${atleon.version}</version>
    </dependency>
</dependencies>
```

It is possible to have these decorations automatically applied to `Alo` elements and Receivers by including the following auto-decoration dependency:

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
The following metrics are exported depending on the decoration(s) applied.

#### Alo Pipeline Throughput
Metrics about `Alo` throughput in reactive pipelines (like `AloFlux`) are available through `MeteringAloSignalListenerFactory`. This factory can be applied at any point in a reactive `Alo` pipeline using `.tap`. There are implementations for Receivers that may be applied manually or automatically. You may also create one manually using convenience methods from [AloMicrometer](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/AloMicrometer.java).

For Receivers, the following metrics are exported depending on the broker infrastructure being consumed from:

| Broker   | Metric                                         | Type    | Base Tags                                                                                       | `ON_NEXT` Tags                                     |
|----------|------------------------------------------------|---------|-------------------------------------------------------------------------------------------------|----------------------------------------------------|
| Kafka    | `atleon.alo.publisher.signal.receive.kafka`    | Counter | `signal_type`: Type of reactive signal<br>`client_id`: The client ID of the stream              | `topic`: The topic from which a message originates |
| RabbitMQ | `atleon.alo.publisher.signal.receive.rabbitmq` | Counter | `signal_type`: Type of reactive signal<br>`queue`: The name of the queue being consumed from    |                                                    |
| AWS SQS  | `atleon.alo.publisher.signal.receive.aws.sqs`  | Counter | `signal_type`: Type of reactive signal<br>`queue_url`: The URL of the queue being consumed from |                                                    |

#### Alo Processing
The following metrics about `Alo` processing are exported using `MeteringAloDecorator` and are dependent on the message broker infrastructure being consumed from:

| Broker   | Metric                                 | Type  | Tags                                                                                                                                                                             | Description                                   |
|----------|----------------------------------------|-------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------|
| Kafka    | `atleon.alo.receive.kafka.duration`    | Timer | `result`: `success` or `failure` based on positive or negative acknowledgement<br>`client_id`: The client ID of the stream<br>`topic`: The topic from which a message originates | Processing duration of Kafka `ConsumerRecord` |
| RabbitMQ | `atleon.alo.receive.rabbitmq.duration` | Timer | `result`: `success` or `failure` based on positive or negative acknowledgement<br>`queue`: The name of the queue from which a message originates                                 | Processing duration of a RabbitMQ `Delivery`  |
| AWS SQS  | `atleon.alo.receive.aws.sqs.duration`  | Timer | `result`: `success` or `failure` based on positive or negative acknowledgement<br>`queue_url`: The URL of the queue from which a message originates                              | Processing duration of an SQS `Message`       |

#### Alo Queueing
Certain broker infrastructures make use of [acknowledgement queueing](Alo,-AloFlux,-and-AloDecorator#Alo) in order to guarantee at least once processing. The following metrics are exported regarding that in-process queuing.

| Broker | Metric                             | Type  | Tags                                                                                                                                   | Description                                                                                                       |
|--------|------------------------------------|-------|----------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------------------------------------------------------------------------|
| Kafka  | `atleon.alo.queue.in.flight.kafka` | Gauge | `client_id`: The client ID of the stream<br> `topic`: The topic being consumed from<br> `partition`: The partition being consumed from | Indicates the number of in-flight (i.e. records whose offsets are not yet eligible for commitment) `Alo` elements |

### Native Infrastructure metrics
The `atleon-micrometer` module also provides bridges for certain native metrics.

#### Kafka
For both sending and receiving, you can configure [AloKafkaMetricsReporter](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/AloKafkaMetricsReporter.java) under `metric.reporters` for your Receiver and Sender configs. This will cause Kafka-native metrics concerning receiving and/or sending to be exported to Micrometer. These metrics include aspects like consumer lag, consumption rate, request rate, and others.