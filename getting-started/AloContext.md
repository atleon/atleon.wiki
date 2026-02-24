It is commonly desirable to attach certain metadata to the processing lifecycle of any given data element. For example:
- In gRPC, you can attach metadata to [Context](https://grpc.github.io/grpc-java/javadoc/io/grpc/Context.html)
- In Opentracing, you can [set tags](https://www.javadoc.io/doc/io.opentracing/opentracing-api/0.32.0/io/opentracing/Span.html#setTag-java.lang.String-java.lang.String-) in the active Span
- in SLF4J, you can attach metadata to [MDC](https://www.slf4j.org/api/org/slf4j/MDC.html)

The ability to associate metadata with the active processing context makes it easier to implement diagnostic and verification functionalities, without having to explicitly bundle (or pollute) your data models with this information. For example, you might want to store the time at which a given operation is completed in order to provide fine-grained timing metrics. As another example, you might want to set feature flags at the beginning of processing which are active throughout the processing of a given data element.

Atleon provides functionality for setting, propagating, and querying processing metadata through [AloContext](../tree/main/base/core/src/main/java/io/atleon/context/AloContext.java). Enablement of `AloContext` must be done using [`ContextActivatingAloDecorator`](../tree/main/base/core/src/main/java/io/atleon/context/ContextActivatingAloDecorator.java). For supported infrastructures, including the dependency `io.atleon:atleon-context-auto` on your classpath (i.e. Maven, Gradle, etc.) will automatically enable this decoration of `Alo` elements.

When enabled, you can access the active context using `AloContext::active`. Context values are set and queried using `AloContext.Key<T>`. Keys require specifying how to reduce values when many-to-one operations are applied in a stream. See `AloContext.Key` for more information.

Note that values set in `AloContext` are _stable_, meaning that once a key's value is set, it cannot be changed.

Here's an example usage of `AloContext`:

```java
import io.atleon.context.AloContext;
import io.atleon.core.AloStream;
import io.atleon.core.DefaultAloSenderResultSubscriber;
import io.atleon.kafka.AloKafkaSender;
import reactor.core.Disposable;

public class MyStream extends AloStream<MyStreamConfig> {
    
    private static final AloContext.Key<String> TOPIC = AloContext.Key.single("topic");

    @Override
    public Disposable startDisposable(MyStreamConfig config) {
        AloKafkaSender<String, String> sender = config.buildKafkaMessageSender();

        return config.buildKafkaMessageReceiver()
            .receiveAloRecords(config.getSourceTopics())
            .doOnNext(record -> AloContext.active().set(TOPIC, record.topic()))
            .map(record -> config.getService().transform(record.value()))
            .transform(sender.sendAloValues(config.getDestinationTopic(), message -> message.substring(0, 1)))
            .doOnNext(__ -> System.out.println("Finished processing record originating from topic=" + AloContext.active().get(TOPIC).orElse(null)))
            .resubscribeOnError(config.name())
            .doFinally(sender::close)
            .subscribe(new DefaultAloSenderResultSubscriber());
    }
}
```

In the above example, we are setting a metadata field, `topic`, that is propagated through the stream. Once data is finished processing, we log the topic from which the data originated.