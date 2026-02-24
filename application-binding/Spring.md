In order to wire Atleon streams to Spring, we need to bind the appropriate `AloStreamConfig` types to corresponding `AloStream` implementations. This is done (either automatically or manually) through [AloStreamApplicationListener](../tree/main/spring/io/atleon/spring/AloApplicationListener.java). A more convenient option is to extend/implement `SelfConfigurableAloStream` or `SpringAloStream`.

## Consolidated `SelfConfigurableAloStream` or `SpringAloStream`
The most convenient method of adding a stream to a Spring application (compared to implementing separate `AloStreamConfig` and `AloStream`) is by extending `SelfConfigurableAloStream` or `SpringAloStream`.

### Defining a Self-Configurable `AloStream`
A self-configurable `AloStream` in Spring looks like the following:

```java
import io.atleon.core.SelfConfigurableAloStream;
import io.atleon.kafka.KafkaConfigSource;

public class MyStream extends SelfConfigurableAloStream {

    private final KafkaConfigSource originKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final KafkaConfigSource destinationKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final String originTopic;

    private final String destinationTopic;

    private final MyApplicationService service; // Some application service to delegate to for processing

    public MyStream(
        @Qualifier("originKafka") KafkaConfigSource originKafkaConfig,
        @Qualifier("destinationKafka") KafkaConfigSource destinationKafkaConfig,
        @Value("${stream.kafka.origin.topic}") String originTopic,
        @Value("${stream.kafka.destination.topic}") String destinationTopic,
        MyApplicationService service
    ) {
        this.originKafkaConfig = originKafkaConfig;
        this.destinationKafkaConfig = destinationKafkaConfig;
        this.originTopic = originTopic;
        this.destinationTopic = destinationTopic;
        this.service = service;
    }
    
    // Omitted body for brevity
}
```

Extending `SpringAloStream` would look something like this:

```java
import io.atleon.core.SelfConfigurableAloStream;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.spring.SpringAloStream;

public class MyStream extends SpringAloStream {

    private final KafkaConfigSource originKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final KafkaConfigSource destinationKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final String originTopic;

    private final String destinationTopic;

    private final MyApplicationService service; // Some application service to delegate to for processing

    public MyStream(ApplicationContext context) {
        super(context);
        this.originKafkaConfig = context.getBean("originKafka", KafkaConfigSource.class);
        this.destinationKafkaConfig = context.getBean("destinationKafka", KafkaConfigSource.class);
        this.originTopic = getRequiredProperty("stream.kafka.origin.topic");
        this.destinationTopic = getRequiredProperty("stream.kafka.destination.topic");
        this.service = context.getBean(MyApplicationService.class);
    }
    
    // Omitted body for brevity
}
```

### Binding
In order for Spring to manage the lifecycle of our stream, we need to annotate it with `@AutoConfigureStream`:

```java
import io.atleon.spring.AutoConfigureStream;
import io.atleon.spring.SpringAloStream;

@AutoConfigureStream
public class MyStream extends SpringAloStream {
    ...
}
```

## Separated `AloStreamConfig` and `Alostream`
The following instructions show how to separately define and bind `AloStreamConfig` and `AloStream`. This is a lower-level configuration and may be desirable if you want fine-grained control over how your stream and configs are bound.

### Making AloStreamConfig Discoverable
Your `AloStreamConfig` classes need to be registered with Spring, which is conventionally done with annotations. Atleon provides a custom annotation, `@AutoConfigureStream`, which is used for automatic binding. You can also use `@org.springframework.stereotype.Component` if you want to bind your Config and Stream manually.

Example binding using `@AutoConfigureStream`:
```java
import io.atleon.core.AloStreamConfig;
import io.atleon.kafka.KafkaConfigSource;
import io.atleon.spring.AutoConfigureStream;
import org.springframework.beans.factory.annotation.Qualifier;

import java.util.Map;

@AutoConfigureStream(MyStream.class)
public class MyStreamConfig implements AloStreamConfig {

    private final KafkaConfigSource originKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final KafkaConfigSource destinationKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final String originTopic;

    private final String destinationTopic;

    private final MyApplicationService service; // Some application service to delegate to for processing

    public MyStreamConfig(
        @Qualifier("originKafka") KafkaConfigSource originKafkaConfig,
        @Qualifier("destinationKafka") KafkaConfigSource destinationKafkaConfig,
        @Qualifier("originTopic") String originTopic,
        @Qualifier("destinationTopic") String destinationTopic,
        MyApplicationService service
    ) {
        this.originKafkaConfig = originKafkaConfig;
        this.destinationKafkaConfig = destinationKafkaConfig;
        this.originTopic = originTopic;
        this.destinationTopic = destinationTopic;
        this.service = service;
    }
    
    ...
}
```

### Binding
There are two ways to bind your registered stream configs with stream definitions: Automatically and manually.

#### Annotation-Driven Automatic Binding
You can use `@AutoConfigureStream` annotation on your stream configs to configure what stream to bind each config to:

```java
import io.atleon.core.AloStreamConfig;
import io.atleon.spring.AutoConfigureStream;

@AutoConfigureStream(MyStream.class)
public class MyStreamConfig implements AloStreamConfig {
    
    // Omitted body for brevity
}
```

Explicitly specifying the stream to bind the config to is optional if the applicable stream is registered with Spring, e.g. by annotating it with `@org.springframework.stereotype.Component`. In this case, streams compatible with the annotated config and registered with Spring are searched for. If the number of compatible streams is not strictly equal to one, an exception will be thrown.

Note that you can disable auto configuration of streams by setting `atleon.stream.configure.auto.enabled` to `false`

#### Manual Binding
You can manually bind your configs to streams by explicitly declaring `AloStreamApplicationListener` beans:

```java
import io.atleon.spring.AloStreamApplicationListener;
import org.springframework.context.ApplicationListener;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.event.ApplicationContextEvent;

@Configuration
public class StreamConfiguration {

    @Bean
    public ApplicationListener<ApplicationContextEvent> myStreamListener(MyStreamConfig config) {
        return new AloStreamApplicationListener<>(new MyStream(), config);
    }
}
```

### ConfigSource Binding
Your stream definitions/configurations will be dependent on some extension of `ConfigSource`. These beans can be configured manually, or they can be configured through application properties, like the following:

```yaml
atleon:
  config.sources:
    - type: kafka
      name: originKafkaConfig
      bootstrap.servers: localhost:9092
    - type: rabbitMQ
      name: originRabbitMQConfig
      host: localhost
    - type: sqs
      name: originSqsConfig
    - type: sns
      name: originSnsConfig
```

Where applicable, the properties provided in ConfigSource definitions support native configuration properties, i.e. `bootstrap.servers` for Kafka, `host` for RabbitMQ, etc.

### REST Management
You can enable management of registered resources by setting `atleon.management.rest.enabled` to `true`. This will enable REST endpoints under the path `atleonManagement`. This path can be overridden by setting `atleon.management.rest.path`.

The following endpoints are exposed:

| Endpoint                                    | Function                             |
|---------------------------------------------|--------------------------------------|
| `GET atleonManagement/streams`              | Get statuses of all streams          |
| `GET atleonManagement/streams/{name}`       | Get status of stream with given name |
| `PUT atleonManagement/streams/{name}/stop`  | Stops stream with given name         |
| `PUT atleonManagement/streams/{name}/start` | Starts stream with given name        |

Note that REST endpoints and DTOs are annotated with Swagger documentation, so integrating your application with a Swagger UI will provide a nicer graphical interface for the exposed REST endpoints.

### Tooling
Atleon provides wiring for certain infrastructure tooling within a Spring application's lifecycle

#### RabbitMQ Routing Initialization
You can define a bean of type `io.atleon.spring.RabbitMQRoutingInitialization` to make it such that exchanges, queues, and bindings are set up correctly at application runtime.