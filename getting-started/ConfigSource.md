Atleon `Alo` resources, such as `Alo*Receiver` and `Alo*Sender`, are constructed using extensions of [ConfigSource](../tree/main/base/core/src/main/java/io/atleon/core/ConfigSource.java). `ConfigSource` is a reactive provider of configuration objects which are subscribed to at resource-creation time.

`ConfigSource` is **immutable**, and each operation on an instance returns a new instance.

`ConfigSource` allows providing [Processors](../tree/main/base/core/src/main/java/io/atleon/core/ConfigInterceptor.java) under the property `atleon.config.processors` that may enrich and/or transform configuration objects before they are given to the underlying resources for construction. This is helpful, for example, when configurations are externalized, and need to be either accessed from the environment or an external service.

Any given `ConfigSource` can be **named**. This name can be used by Processors to customize config processing.