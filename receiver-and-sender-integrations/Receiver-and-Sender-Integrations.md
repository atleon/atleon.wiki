Receiving and sending messages to/from brokers with Atleon is done with `*Receiver` and `*Sender` implementations. Atleon provides several out-of-the-box integrations with some of the most popular message broker infrastructures, as shown in the table below:

| Broker Infrastructure | Low-Level Receiving | Low-Level Sending | High-Level Receiving | High-Level Sending |
|-----------------------|:-------------------:|:-----------------:|:--------------------:|:------------------:|
| [Kafka](Kafka)        |          ✅          |         ✅         |          ✅           |         ✅          |
| [RabbitMQ](RabbitMQ)  |          ⚠️          |         ⚠️         |          ✅           |         ✅          |
| [AWS SQS](AWS-SQS)    |          ✅          |         ✅         |          ✅           |         ✅          |
| [AWS SNS](AWS-SNS)    |          ❌          |         ✅         |          ❌           |         ✅          |

For low-level APIs, each supported infrastructure and client type ("sender" or "receiver") is a associated with an `Options` object which must be provided to create an instance of a Receiver or Sender. For high-level APIs, each supported infrastructure is associated with a specific extension of `ConfigSource`.

Low-level Receiver implementations expose methods for creating `Flux` pipelines that emit elements containing (or otherwise referencing) native types, along with executable callbacks for acknowledgement. High-level Receiver implementations expose methods for creating `AloFlux` exposing native types.

Low-level Sender implementations expose methods for sending single messages at a time, sending `Publisher` of native types, and other reasonable infrastructure-native sending operations (like transactional sending in Kafka). High-level Sender implementations expose methods for sending single messages at a time, sending `Publisher` of `Alo` items (which an `AloFlux` is), as well as sending `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [SenderResult](../tree/main/base/core/src/main/java/io/atleon/core/SenderResult.java) which must be subscribed to in order for messages to actually be sent. 

Note that you **must** use the `sendAlo*` methods of high-level Senders when sending is done via an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).