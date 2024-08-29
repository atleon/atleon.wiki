Atleon is reactive message processing framework based on [Reactive Streams](https://www.reactive-streams.org/) and backed by [Project Reactor](https://projectreactor.io/).

The primary goal of Atleon is to make it straightforward to implement infinite message processing pipelines compatible with non-blocking APIs, integrable with popular message brokers (like [Kafka](https://kafka.apache.org/), [RabbitMQ](https://www.rabbitmq.com/), [AWS SQS](https://aws.amazon.com/sqs/), [AWS SNS](https://aws.amazon.com/sns/) etc.), while maintaining "**At** **Le**ast **On**ce" processing guarantees.

By using Project Reactor as the foundation of building message processing pipelines, Atleon users gain all of the advantages of using the Reactive Streams API:
* Non-blocking backpressure
* Arbitrary concurrency
* Infrastructural Interoperability (Kafka, RabbitMQ, etc.)
* Reactive Streams Interoperability (Project Reactor, [ReactiveX/RxJava](https://github.com/ReactiveX/RxJava), etc.)

On top of the above advantages, Atleon aims to guarantee "At Least Once" processing, even in the face of asynchronous boundaries which are inherent to reactive pipelines. This is a nuanced and tricky challenge that Atleon users are afforded the luxury of not needing to explicitly handle nor think about. This is accomplished through an abstraction called `Alo` (**A**t **l**east **o**nce), which you can learn more about [here](Alo,-AloFlux,-and-Alodecorator).
