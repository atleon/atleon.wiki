In order to wire Atleon streams to Spring, we need to bind the appropriate `AloStreamConfig` types to corresponding `AloStream` implementations. This is done through [AloStreamApplicationListener](../tree/main/spring/io/atleon/spring/AloApplicationListener.java).

### Making AloStreamConfig Discoverable
You `AloStreamConfig` classes should be registered Spring using standard methods, like annotating with `@AutoConfiguresStream` (or `@org.springframework.stereotype.Component` if you want to bind your Config and Stream manually):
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
There are two ways to bind your stream configs with stream definitions: Automatically through annotations and manually.

#### Annotation-Driven Binding
You can use `@AutoConfigureStream` annotation on your stream configs to configure what stream to bind each config to:

```java
import io.atleon.core.AloStreamConfig;
import io.atleon.spring.AutoConfigureStream;

@AutoConfigureStream(MyStream.class)
public class MyStreamConfig implements AloStreamConfig {
    
    // Omitted body for brevity
}
```

Note that explicitly specifying the Stream to bind the Config to is optional if the applicable Stream is registered with Spring, e.g. by annotating it with `@org.springframework.stereotype.Component`.

#### Manual Binding
You can manually bind your Streams to Configs by explicitly declaring `AloStreamApplicationListener` beans:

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

Note that you disable auto configuration of streams by setting `atleon.stream.configure.auto.enabled` to `false`

### REST Management
You can enable management of registered streams by setting `atleon.management.rest.enabled` to `true`. This will enable REST endpoints under the path `atleonManagement`. This path can be overridden by setting `atleon.management.rest.path`.

The following endpoints are exposed:

| Endpoint                                    | Function                             |
|---------------------------------------------|--------------------------------------|
| `GET atleonManagement/streams`              | Get statuses of all streams          |
| `GET atleonManagement/streams/{name}`       | Get status of stream with given name |
| `PUT atleonManagement/streams/{name}/stop`  | Stops stream with given name         |
| `PUT atleonManagement/streams/{name}/start` | Starts stream with given name        |

Note that REST endpoints and DTOs are annotated with Swagger documentation, so integrating your application with a Swagger UI will provide a nicer graphical interface for the exposed REST endpoints.