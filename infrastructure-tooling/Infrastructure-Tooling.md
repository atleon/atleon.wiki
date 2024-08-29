When consistently working with certain infrastructures, it is common that certain administrative or non-infinite stream operations are repetitively needed. Atlon provides limited tooling for such circumstances. Such tooling includes:

1. Consuming a finite range of data (i.e. consuming a limited range of records from a Kafka topic)
2. Initializing/Ensuring configuration of queues and routing (i.e. RabbitMQ exchanges, queues, and bindings)