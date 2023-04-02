Atleon is a [Reactive Streams](https://www.reactive-streams.org/) library aimed at satisfying table stakes requirements of infinite stream processing use cases. One such typical use case is streaming from one message broker (i.e. [Kafka](https://kafka.apache.org/) or [RabbitMQ](https://www.rabbitmq.com/)), enriching the data, and producing to some other message broker.

As much as possible, Atleon is backed by [Project Reactor](https://projectreactor.io/) and its extensions (like [Reactor Kafka](https://github.com/reactor/reactor-kafka) and [Reactor RabbitMQ](https://github.com/reactor/reactor-rabbitmq)). Usage of Project Reactor allows Atleon to maintain the inherent developmental attributes afforded by the Reactive Streams specification:
* Non-blocking backpressure
* Arbitrary parallelism
* Infrastructural Interoperability (Kafka, RabbitMQ, etc.)
* Implementation Interoperability (Project Reactor, [ReactiveX/RxJava](https://github.com/ReactiveX/RxJava), etc.)

On top of the above attributes, the value that Atleon brings to the table is the guarantee of "At Least Once" processing. In the face of thread switching that typically happens in reactive pipelines, guaranteeing that any given received message is fully processed before acknowledging that message back to the source (i.e. committing a Kafka Record's offset, or ack'ing a RabbitMQ Delivery) is a tricky challenge. However, Atleon makes handling this concern as easy and as transparent as possible.

## TL;DR

If Atleon does only _one_ thing, it is to make it possible to implement infinite data processing pipelines using Reactive Streams (and implementations like Project Reactor) without having to explicitly manage message acknowledgement, while guaranteeing that every message is fully processed at least once.

## At Least Once Processing Guarantee

In typical use cases, it is required that a message is not abstractly marked "fully processed" at the source from which it came until it is known that the message has been fully processed by whatever pipeline we have defined for it. In Atleon, the concept of marking a message as "fully processed" is called "acknowledgement". Similarly, we typically want some functionality in place for when a message is unable to be "fully processed" due to some fatal error. In Atleon, the termination of a message's processing due to a fatal error is called "nacknowledgement" (negative acknowledgement).

For the purposes of concise documentation, unless otherwise explicitly indicated, we will use the term "acknowledgement" to refer to both positive and negative acknowledgement.

Propagating mechanisms for acknowledgement can be cumbersome in reactive pipelines. Explicitly doing so can make such pipelines less readable and takes away from developers' and readers' abilities to focus on what's being done to the actual data flowing through the pipeline. Atleon provides precisely the abstraction to propagate acknowledgement as data items are transformed. This abstraction is called [Alo](core/src/main/java/io/atleon/core/Alo.java). Implementations of `Alo` handle the responsibility of operating on their contained data item and propagating acknowledgement along with transformations of their data item.

Atleon makes most of the handling of Alo transparent to developers through [AloFlux](core/src/main/java/io/atleon/core/AloFlux.java). Much like Project Reactor's [Flux](https://javadoc.io/doc/io.projectreactor/reactor-core/latest/reactor/core/publisher/Flux.html), `AloFlux` allows developers to define logic purely in terms of data items while wrapping those transformations with appropriate operations on `Alo`.
