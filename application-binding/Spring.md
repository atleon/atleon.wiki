In order to wire Atleon streams to Spring, we need to bind the appropriate `AloStreamConfig` types to corresponding `AloStream` implementations. This is done (either automatically or manually) through [AloStreamApplicationListener](../tree/main/spring/io/atleon/spring/AloApplicationListener.java).

### Making AloStreamConfig Discoverable
Your `AloStreamConfig` classes need to be registered with Spring, which is usually/modernly done with annotations. Atleon provides a custom annotation, `@AutoConfigureStream`, which is used for automatic binding. You can also use `@org.springframework.stereotype.Component` if you want to bind your Config and Stream manually.

Example binding using `@AutoConfigureStream`:
```java
import io.atleon.core.AloStreamConfig;
import io.atleon.spring.AutoConfigureStream;
import org.springframework.beans.factory.annotation.Qualifier;

import java.util.Map;

@AutoConfigureStream(MyStream.class)
public class MyStreamConfig implements AloStreamConfig {

    private final Map<String, ?> sourceKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final Map<String, ?> destinationKafkaConfig; // Should contain entry for "bootstrap.servers", at minimum

    private final String sourceTopic;

    private final String destinationTopic;

    private final MyApplicationService service; // Some application service to delegate to for processing

    public MyStreamConfig(
        @Qualifier("sourceKafka") Map<String, ?> sourceKafkaConfig,
        @Qualifier("destinationKafka") Map<String, ?> destinationKafkaConfig,
        @Qualifier("sourceTopic") String sourceTopic,
        @Qualifier("destinationTopic") String destinationTopic,
        MyApplicationService service
    ) {
        this.sourceKafkaConfig = sourceKafkaConfig;
        this.destinationKafkaConfig = destinationKafkaConfig;
        this.sourceTopic = sourceTopic;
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