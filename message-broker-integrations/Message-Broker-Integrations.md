As Atleon is mainly targeted at infinite message processing pipelines, we provide several out-of-the-box integrations with some of the most popular message broker infrastructures.

Integration with message brokers for receiving and sending messages is done through `Alo*Receiver` and `Alo*Sender` implementations. The following table shows currently supported broker infrastructure functionalities:

| Broker Infrastructure | Receiving | Sending |
|-----------------------|:---------:|:-------:|
| [Kafka](Kafka)        |     ✅     |    ✅    |
| [RabbitMQ](RabbitMQ)  |     ✅     |    ✅    |
| [AWS SQS](AWS-SQS)    |     ✅     |    ✅    |
| [AWS SNS](AWS-SNS)    |     ❌     |    ✅    |

Each supported infrastructure is associated with a specific extension of `ConfigSource` which must be provided to create an instance of a Receiver or Sender.

All Receiver implementations expose methods for creating `AloFlux` of exposing native types.

All Sender implementations expose methods for sending single messages at a time, sending `Publisher` of `Alo` items (which an `AloFlux` is), as well as sending `Publisher` of non-`Alo` items.