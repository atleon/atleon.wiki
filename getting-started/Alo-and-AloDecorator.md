Under the hood of `AloFlux`, the key abstraction that enables Atleon to receive, process, and observe data is [Alo](../tree/main/core/src/main/java/io/atleon/core/Alo.java).

Users do not typically need to interact with `Alo` directly, as `AloFlux` enables defining pipelines purely in terms of the type of data referenced by received `Alo` elements. Therefore, this page is largely educational in purpose.

### Alo
Each received message of type *T* is wrapped as an `Alo` [Functor](https://en.wikipedia.org/wiki/Functor) of type *T*. That `Alo` implementation, in addition to referencing *T* is responsible for knowing how to mark the corresponding message's processing as "completed" or "failed" at the native source of the message. 

A message that is successfully processed is "positively" acknowledged. A message that fails to be successfully process is "negatively" acknowledged, or "nacknowledged". Negative acknowledgement requires supplying a `Throwable` associated with the failure. `Alo` exposes callbacks for each of these cases via `getAcknowledger()` and `getNacknowledger()`.

In the case of Kafka, for example, Atleon keeps track of the offsets for any given received ConsumerRecord. When a message is positively acknowledged, its corresponding ConsumerRecord's offset is marked complete. However, that offset will not be committed until all offsets in the same partition as that ConsumerRecord have been positively acknowledged as well. Negatively acknowledging any offset, by default, results in emitting the error in to the stream, such that at least the corresponding ConsumerRecord will be re-received in the future.

As another example, in the case of RabbitMQ, single message acknowledgement is natively supported, so whenever a message is positively acknowledged, it is immediately ack'd back to the RabbitMQ broker(s). Negative acknowledgement for RabbitMQ is configurable, but by default results in emitting the error into the stream. This can be configured to instead "nack" the message, resulting in it either being requeued or dead-lettered.

### AloDecorator
`Alo` items can be decorated with extra context in order to support decorative functionalities. This is accomplished through [AloDecorator](../tree/main/core/src/main/java/io/atleon/core/AloDecorator.java). This interface is how cross-cutting concerns, like metrics and tracing are implemented in Atleon. 

Atleon receivers allow explicitly providing decorators through [AloDecoratorConfig#ALO_DECORATOR_TYPES_CONFIG](../tree/main/core/src/main/java/io/atleon/core/AloDecoratorConfig.java). However, if decorators are not explicitly defined, then applicable decorators on the class path are applied using Java's [ServiceLoader SPI](https://docs.oracle.com/javase/8/docs/api/java/util/ServiceLoader.html).