Atleon is reactive message processing framework based on [Reactive Streams](https://www.reactive-streams.org/) and backed by [Project Reactor](https://projectreactor.io/).

The primary goal of Atleon is to make it straightforward to implement infinite message processing pipelines compatible with non-blocking APIs, integrable with popular message brokers (like [Kafka](https://kafka.apache.org/), [RabbitMQ](https://www.rabbitmq.com/), [AWS SQS](https://aws.amazon.com/sqs/), [AWS SNS](https://aws.amazon.com/sns/) etc.), while maintaining "**At** **Le**ast **On**ce" processing guarantees.

By using Project Reactor as the foundation of building message processing pipelines, Atleon users gain all the advantages of using the Reactive Streams API:
* Non-blocking backpressure
* Arbitrary concurrency
* Infrastructural Interoperability (Kafka, RabbitMQ, etc.)
* Reactive Streams Interoperability (Project Reactor, [ReactiveX/RxJava](https://github.com/ReactiveX/RxJava), etc.)

On top of the above advantages, Atleon aims to consistently support "At Least Once" processing, even in the presence of asynchronous boundaries which are inherent to reactive pipelines. This is a nuanced and tricky challenge that users of Atleon's "high-level" APIs are afforded the luxury of not needing to explicitly handle nor think about. This is accomplished through an abstraction called `Alo` (**A**t **l**east **o**nce), which you can learn more about [here](Alo,-AloFlux,-and-Alodecorator).

The two levels of client APIs offered by Atleon can be described as follows:

- **Low-Level**: Low-level client APIs are thin reactive wrappers around third-party native infrastructure clients. These APIs are defined in terms of Reactor-native types (e.g. `Flux` and `Mono`), and emit elements that contain (or otherwise reference) native infrastructure types. Consumption of messages is implemented via `Receiver` implementations, with emitted elements containing callbacks for acknowledgement (both positive/successful and negative/failed). Production of messages is implemented via `Sender` implementations, with emitted elements (implementations of `SenderResult`) containing metadata about successes and/or errors indicating production failure.
- **High-Level**: High-level client APIs decorate low-level clients with an Atleon-native abstraction called `Alo` (short for At Least Once). `Alo` provides per-element context which (at minimum) facilitates acknowledgement, and allows for decorating that context with functionality like metrics, distributed tracing, and application-specific metadata. In order to make working with `Alo` about as simple as working with `Flux`, high-level clients produce a special `AloFlux<T>` type that wraps an underlying `Flux<Alo<T>>`, and allows for defining reactive pipelines purely in terms of data typing (`T`), while providing automatic context propagation.

The following table gives a high level comparison between aspects of the two types of client APIs:

|             Client Type             |               Low-Level              |           High-Level           |
|:-----------------------------------:|:------------------------------------:|:------------------------------:|
| Data type                           | `T` (native)                         | `Alo<T>`                       |
| Reactive wrapper                    | `Flux<T>`                            | `AloFlux<T>`                   |
| Context/Acknowledgement propagation | Manual/Explicit                      | Automatic/Implicit             |
| Client names                        | `*Receiver`, `*Sender`               | `Alo*Receiver`, `Alo*Sender`   |
| Configuration mechanism             | Options object-based                 | Property driven (string-value) |
| Configuration type                  | `*ReceiverOptions`, `*SenderOptions` | `*ConfigSource`                |
| Observability decoration            | Manual/Explicit                      | Configurable/Automatable       |

In summary, Atleon's high-level client APIs primarily add advantages over the low-level APIs by adopting a consistent (but thin) layer of abstraction (`Alo` and `AloFlux`) over native infrastructure behavior, particularly the behavior of acknowledgement (both positive and negative). This layer of abstraction and the conventions established around it provide several key benefits:

- Reduction of boilerplate code, mostly concerning acknowledgement and context propagation
- Ability to implement fluent connections between (possibly highly disparate) messaging infrastructures
- Enable consistent observability (logs, metrics, distributed tracing) across supported infrastructures
- Pure property-based configuration, easing integration into application frameworks

Each supported infrastructure has a subsection in this wiki detailing usage of both the corresponding low-level and high-level client APIs. 
