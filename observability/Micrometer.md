Atleon integrates with [Micrometer](https://micrometer.io/) in two distinct ways:

| Integration                                          | Module                          | What it Produces                                                                                          | Broker Coverage          | Auto-Decoration |
|------------------------------------------------------|---------------------------------|-------------------------------------------------------------------------------------------------------------|--------------------------|:---------------:|
| [Micrometer (Core) Metrics](#micrometer-core-metrics) | `atleon-micrometer`             | Meters (counters, timers, gauges) registered directly to a `MeterRegistry`                                    | Kafka, RabbitMQ, AWS SQS |       ✅        |
| [Micrometer Observations](#micrometer-observations)   | `atleon-micrometer-observation` | `Observation`s recorded to an `ObservationRegistry`, which handlers turn into metrics and/or distributed traces | Kafka                    |       ❌        |

The two integrations are independent of each other and may be used together or on their own. Note, though, that they overlap: an `ObservationRegistry` configured with a metrics handler (e.g. Micrometer's `DefaultMeterObservationHandler`) already produces processing-duration timers, so enabling both will report processing duration twice under different names and tags.

## Micrometer (Core) Metrics
You can decorate the processing of elements in your message processing pipelines with various decorator and observer interfaces:
- [`MeteringAloSignalListenerFactory`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloSignalListenerFactory.java) exports metrics about reactive signals at any given point in a reactive `Alo` pipeline (e.g. throughput, (uncaught) errors, etc.)
- [`MeteringAloDecorator`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloDecorator.java) exports metrics regarding `Alo` processing, like processing duration (reception emission to acknowledgement)
- [`MeteringAloQueueListener`](../tree/main/observability/micrometer/src/main/java/io/atleon/micrometer/MeteringAloQueueListener.java) exports metrics regarding the queuing of `Alo` acknowledgement when active (e.g. number of in-flight `Alo` elements)

These decorations emit meters and nothing else; metric names and tags are Atleon-specific, and no trace context is created or propagated. If you want a single instrumentation point that can be rendered as either metrics or spans (with trace context extracted from incoming messages), use [Micrometer Observations](#micrometer-observations) instead.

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

## Micrometer Observations
In addition to plain metering, Atleon integrates with [Micrometer Observation](https://docs.micrometer.io/micrometer/reference/observation.html). Rather than emitting meters directly, this integration records `Observation`s against an `ObservationRegistry`, and whatever `ObservationHandler`s are registered decide what those observations become: timers, spans, logs, or any combination thereof. Observations also carry a transport context, so trace context present on incoming Kafka record headers is extracted and used to link Atleon's observations to their upstream producers.

This integration currently covers the **Kafka** integration only, and is available through the following dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-micrometer-observation</artifactId>
        <version>${atleon.version}</version>
    </dependency>
</dependencies>
```

Note that, in contrast to [Micrometer (Core) Metrics](#micrometer-core-metrics), there is **no auto-decoration module** for observations. Observation decoration is always applied explicitly, either through configuration or programmatically.

### Applying Observation
There are two integration points, which may be used independently or together.

#### Observing Alo Processing
[`ObservingAloKafkaConsumerRecordDecorator`](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/ObservingAloKafkaConsumerRecordDecorator.java) is an `AloKafkaConsumerRecordDecorator` that observes the *processing* of each consumed record in an `Alo` pipeline. It is applied like any other [AloDecorator](Alo,-AloFlux,-and-AloDecorator#alodecorator), by referencing it under [AloDecoratorConfig#DECORATOR_TYPES_CONFIG](../tree/main/base/core/src/main/java/io/atleon/core/AloDecoratorConfig.java) in your `ConfigSource`:

```java
KafkaConfigSource configSource = KafkaConfigSource.named("my-stream")
    .with(ConsumerConfig.CLIENT_ID_CONFIG, "my-client")
    .with(AloDecoratorConfig.DECORATOR_TYPES_CONFIG, ObservingAloKafkaConsumerRecordDecorator.class.getName());
```

When instantiated this way, the decorator uses the global `ObservationRegistry` (`Observations.getGlobalRegistry()`) and picks up the stream's `client.id` from the consumer properties it is configured with. If you'd rather manage the registry yourself, construct it directly (`new ObservingAloKafkaConsumerRecordDecorator<>(registry)`) and either provide that instance in the same config property or apply it inline with `AloFlux::decorateAlo`.

#### Observing Polled Records
[`ObservingKafkaReceptionListenerFactory`](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/ObservingKafkaReceptionListenerFactory.java) observes each record as it is *polled* from the Kafka consumer. It is configured on the lower-level `KafkaReceiver` through `KafkaReceiverOptions`:

```java
KafkaReceiverOptions<String, String> options = KafkaReceiverOptions.<String, String>newBuilder()
    .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, "my-client")
    // ...other consumer properties...
    .receptionListenerFactory(new ObservingKafkaReceptionListenerFactory(registry))
    .build();
```

This is the 1:1 analog of `reactor-kafka`'s per-record receive observation, and is useful when migrating from `reactor-kafka` or when consuming without the `Alo` API.

If you are working directly with lower-level Kafka types, [KafkaObservations](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaObservations.java) also exposes `polled(..)` and `process(..)` convenience methods for creating either observation with the default convention.

### Observation Behavior
"Polled" observations are point-in-time: each polled `ConsumerRecord` is started and immediately stopped, which yields a count (and, with tracing handlers, a span) of records as they are received from the broker.

"Process" observations span the full processing lifecycle of an `Alo` element, and are backed by [ObservingAlo](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/ObservingAlo.java):
- The observation is started when the `Alo` element is decorated (i.e. upon reception), and its scope is opened around every mapping/execution of that element, such that anything instrumented downstream is correlated with it.
- The same observation is propagated through one-to-one transformations and one-to-many ("fan-out") operations. Only the originating element's acknowledgement terminates it.
- The observation is stopped on positive acknowledgement. On negative acknowledgement, the error is recorded on the observation before it is stopped, so failures are distinguishable from successes.
- With "fan-in" operations, such as deduplication or micro-batching, a *new* `atleon.fan.in` observation is created with the fanned-in element's observation as its parent.

### Exported Observations
Observation names and tags are based on published [OpenTelemetry messaging semantic conventions](https://opentelemetry.io/docs/specs/semconv/messaging/kafka), and are documented in [KafkaObservations](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaObservations.java).

| Broker | Observation             | Applied Via                             | Low Cardinality Tags                                                                                                                                                                                                                                                                                                                                                              | High Cardinality Tags                                                    | Description                                                                    |
|--------|-------------------------|-----------------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------|--------------------------------------------------------------------------------|
| Kafka  | `atleon.kafka.polled`   | `ObservingKafkaReceptionListenerFactory` | `messaging.system`: `kafka`<br>`messaging.operation.name`: `polled`<br>`messaging.operation.type`: `receive`<br>`messaging.client.id`: The client ID of the consumer (when configured)<br>`messaging.destination.name`: The topic from which the record originates<br>`messaging.destination.partition.id`: The partition from which the record originates | `messaging.kafka.offset`: The offset of the record in its topic-partition | Reception of a `ConsumerRecord` from `Consumer::poll`                          |
| Kafka  | `atleon.kafka.process`  | `ObservingAloKafkaConsumerRecordDecorator` | `messaging.system`: `kafka`<br>`messaging.operation.name`: `process`<br>`messaging.operation.type`: `process`<br>`messaging.client.id`: The client ID of the stream (when configured)<br>`messaging.destination.name`: The topic from which the record originates<br>`messaging.destination.partition.id`: The partition from which the record originates | `messaging.kafka.offset`: The offset of the record in its topic-partition | Processing of an `Alo` `ConsumerRecord`, from reception through acknowledgement |

### Customizing Conventions
Both observations are backed by an `ObservationConvention` that determines the observation's name and tags: [KafkaPolledObservationConvention](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaPolledObservationConvention.java) and [KafkaProcessObservationConvention](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaProcessObservationConvention.java), both of which extend the shared [KafkaConsumeObservationConvention](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaConsumeObservationConvention.java). To rename observations or adjust their tags, implement the relevant interface and register it on your `ObservationRegistry`:

```java
registry.observationConfig().observationConvention(new MyKafkaProcessObservationConvention());
```

Each convention derives its values from a [KafkaConsumeContext](../tree/main/observability/micrometer-observation/src/main/java/io/atleon/micrometer/observation/KafkaConsumeContext.java), which is a `ReceiverContext` whose carrier is the consumed record's `Headers`. That is what enables upstream trace context to be extracted (when a propagating handler is registered), and is deliberately scoped to headers only, since the lifecycle of an observation can extend beyond the visibility of the record it was created from.
