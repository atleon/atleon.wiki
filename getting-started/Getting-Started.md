Building message processing pipelines with Atleon involves the following steps:
1. Implement `AloStreamConfig` and construct the implementation with everything it needs to build/access your message processing resources
2. Extend `AloStream` and apply your `AloStreamConfig` to define the message processing pipeline
3. Bind your `AloStreamConfig` to your `AloStream` and hook in to your application's life cycle