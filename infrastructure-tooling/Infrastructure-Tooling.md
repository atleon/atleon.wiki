When consistently working with particular infrastructures, it is common that certain administrative or non-infinite stream operations are repetitively needed. Atleon provides limited tooling for such circumstances. Such tooling includes:

1. Initializing/Ensuring configuration of resources
   - Creating message source(s) and destination(s) (i.e. Kafka topics, RabbitMQ exchanges+topics, etc.)
   - Initializing routing (i.e. RabbitMQ bindings, etc.)
2. Measuring back-pressure
   - Downstream messages awaiting processing (i.e. Kafka lag, etc.)