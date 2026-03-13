Atleon provides out-of-the-box integration with [AWS' SQS](https://aws.amazon.com/sqs/), which is available from Maven Central as `io.atleon:atleon-aws-sqs`.

## Low-Level SqsReceiver

`io.atleon.aws.sqs.SqsReceiver` provides low-level reactive consumption of SQS messages with manual deletion and visibility controls. It wraps messages as `SqsReceiverMessage` objects that expose deletion and visibility management methods.

The following table shows the common configurations for building an `SqsReceiver`:

| Configuration                       | Description                                                                                                  | Example Value(s)                             |
|-------------------------------------|--------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SQS consumption                                                                     | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                     | `"default"`, `"static"`                      |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                        | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Secret Access Key                                                                    | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |

Note that these configurations are Atleon-specific property-based enablements for building the underlying [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html). All available configuration options can be found in [AwsConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/AwsConfig.java) and [SdkConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/SdkConfig.java).

### Basic Usage

```java
import io.atleon.aws.sqs.SqsReceiver;
import io.atleon.aws.sqs.SqsReceiverOptions;
import io.atleon.aws.sqs.SqsReceiverMessage;
import io.atleon.aws.util.AwsConfig;
import io.atleon.aws.util.SdkConfig;

public class BasicReceiverExample {

    public static void main(String[] args) {
        SqsReceiverOptions options = SqsReceiverOptions.newBuilder()
            .clientProperty(AwsConfig.REGION_CONFIG, "us-east-1")
            .clientProperty(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .clientProperty(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .clientProperty(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .build();

        SqsReceiver receiver = SqsReceiver.create(options);

        // Manual deletion - you control when messages are deleted from the queue
        receiver.receiveManual("https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
            .subscribe(message -> {
                // Process the message
                System.out.println("Received: " + message.body());
                // Delete the message after successful processing
                message.delete();
            });
    }
}
```

### Error Handling with Visibility Management

```java
public class ErrorHandlingReceiverExample {

    public static void main(String[] args) {
        SqsReceiver receiver = SqsReceiver.create(options);

        receiver.receiveManual("https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
            .doOnNext(message -> {
                try {
                    // Process the message
                    processMessage(message.body());
                    message.delete(); // Success
                } catch (Exception e) {
                    // Reset visibility so the message can be reprocessed
                    message.changeVisibility(Duration.ZERO);
                }
            }) // Can use other failure-recovery operators here, like retry or onErrorResume
            .subscribe();
    }
}
```

### Configuring Receiver Options

The `SqsReceiverOptions` builder provides fine-grained control over reception behavior:

```java
public class ConfiguredReceiverExample {

    public static void main(String[] args) {
        SqsReceiverOptions options = SqsReceiverOptions.newBuilder()
            .clientProperty(AwsConfig.REGION_CONFIG, "us-east-1")
            .clientProperty(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_DEFAULT)
            .maxMessagesPerReception(10)        // Max messages per receive call (1-10)
            .waitTimeSecondsPerReception(5)     // Long polling wait time
            .visibilityTimeoutSeconds(30)       // Visibility timeout for received messages
            .maxInFlightPerSubscription(4096)   // Max in-flight messages per subscription
            .deleteBatchSize(10)                // Max messages per delete batch
            .deleteInterval(Duration.ofSeconds(1)) // Max time to wait for delete batch
            .build();

        SqsReceiver receiver = SqsReceiver.create(options);

        receiver.receiveManual("https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
            .subscribe(message -> {
                System.out.println("Received: " + message.body());
                message.delete();
            });
    }
}
```

## Low-Level SqsSender

`io.atleon.aws.sqs.SqsSender` provides low-level reactive sending of SQS messages. Messages are wrapped as `SqsSenderMessage` objects and results are emitted as `SqsSenderResult` objects.

The following table shows the common configurations for building an `SqsSender`:

| Configuration                       | Description                                                                                                  | Example Value(s)                             |
|-------------------------------------|--------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SQS sending                                                                         | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                     | `"default"`, `"static"`                      |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                        | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Secret Access Key                                                                    | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |

Note that these configurations are Atleon-specific property-based enablements for building the underlying [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html). All available configuration options can be found in [AwsConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/AwsConfig.java) and [SdkConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/SdkConfig.java).

### Basic Usage

```java
import io.atleon.aws.sqs.SqsSender;
import io.atleon.aws.sqs.SqsSenderMessage;
import io.atleon.aws.sqs.SqsSenderOptions;
import io.atleon.aws.util.AwsConfig;

public class BasicSenderExample {

    public static void main(String[] args) {
        SqsSenderOptions options = SqsSenderOptions.newBuilder()
            .clientProperty(AwsConfig.REGION_CONFIG, "us-east-1")
            .clientProperty(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .clientProperty(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .clientProperty(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .build();

        SqsSender sender = SqsSender.create(options);
        try {
            // Send a single message
            sender.send(
                SqsSenderMessage.<Void>newBuilder().body("Hello, SQS!").build(),
                "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue"
            ).block();
        } finally {
            sender.close();
        }
    }
}
```

### Batch/Unbounded Sending

```java
public class BatchSenderExample {

    public static void main(String[] args) {
        SqsSender sender = SqsSender.create(options);

        // Send multiple messages
        Flux<SqsSenderMessage<Object>> messages = Flux.just(
            SqsSenderMessage.<Object>newBuilder().body("message-1").build(),
            SqsSenderMessage.<Object>newBuilder().body("message-2").build(),
            SqsSenderMessage.<Object>newBuilder().body("message-3").build()
        );

        sender.send(messages, "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue")
            .doOnNext(result -> result.successMetadata().ifPresent(
                metadata -> System.out.println("Sent message: " + metadata.messageId())))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

### FIFO Queue Sending

```java
public class FifoSenderExample {

    public static void main(String[] args) {
        SqsSender sender = SqsSender.create(options);

        // Send messages to a FIFO queue with deduplication and ordering
        Flux<SqsSenderMessage<Object>> messages = Flux.just(
            SqsSenderMessage.<Object>newBuilder()
                .body("order-event-1")
                .messageGroupId("order-123")
                .messageDeduplicationId("event-001")
                .build(),
            SqsSenderMessage.<Object>newBuilder()
                .body("order-event-2")
                .messageGroupId("order-123")
                .messageDeduplicationId("event-002")
                .build()
        );

        sender.send(messages, "https://sqs.us-east-1.amazonaws.com/123456789012/my-queue.fifo")
            .doOnNext(result -> System.out.println("Sent to FIFO queue"))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

## `Alo` SQS Receiver

Reception of SQS messages can be decorated with Atleon's `Alo` abstraction, which enables transparent management of acknowledgement, propagation of per-element context (metrics, tracing, metadata, etc.), and convenient infrastructure interoperability. In order to receive messages from SQS, you will need to construct an [AloSqsReceiver](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsReceiver.java). `AloSqsReceiver` is backed by [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the **required** configurations for building an `AloSqsReceiver` (supplemented by common configurations above):

| Configuration                       | Description                                                                                                                                             | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `sqs.receiver.body.deserializer`    | Implementation of [BodyDeserializer](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/BodyDeserializer.java) used to deserialize message bodies | `"io.atleon.aws.sqs.StringBodyDeserializer"` |

Note that unlike Kafka (where serializers/deserializers are a native client configuration), SQS natively works with `String` message bodies. The `sqs.receiver.body.deserializer` configuration is an Atleon-specific enablement that allows typed deserialization of message bodies. All available Atleon-specific receiver configuration options can be found in [AloSqsReceiver](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsReceiver.java).

Example construction of `AloSqsReceiver`:
```java
import io.atleon.aws.sqs.AloSqsReceiver;
import io.atleon.aws.sqs.StringBodyDeserializer;
import io.atleon.aws.sqs.SqsConfigSource;
import io.atleon.aws.util.AwsConfig;

public class Example {
    public static AloSqsReceiver<String> buildSqsReceiver() {
        SqsConfigSource configSource = SqsConfigSource.unnamed()
            .with(AwsConfig.REGION_CONFIG, "us-east-1")
            .with(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .with(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .with(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with(AloSqsReceiver.BODY_DESERIALIZER_CONFIG, StringBodyDeserializer.class.getName());
        return AloSqsReceiver.create(configSource);
    }
}
```

Once you have an `AloSqsReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from an SQS queue.

## `Alo` SQS Sender

You can send `Alo` decorated messages to SQS using [AloSqsSender](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsSender.java). `AloSqsSender` is backed by [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the **required** configurations for building an `AloSqsSender` (supplemented by common configurations above):

| Configuration                       | Description                                                                                                                                       | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `sqs.sender.body.serializer`        | Implementation of [BodySerializer](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/BodySerializer.java) used to serialize message bodies | `"io.atleon.aws.sqs.StringBodySerializer"`   |

Note that unlike Kafka (where serializers/deserializers are a native client configuration), SQS natively works with `String` message bodies. The `sqs.sender.body.serializer` configuration is an Atleon-specific enablement that allows typed serialization of message bodies. All available Atleon-specific sender configuration options can be found in [AloSqsSender](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsSender.java).

Example construction of `AloSqsSender`:
```java
import io.atleon.aws.sqs.AloSqsSender;
import io.atleon.aws.sqs.StringBodySerializer;
import io.atleon.aws.sqs.SqsConfigSource;
import io.atleon.aws.util.AwsConfig;

public class Example {
    public static AloSqsSender<String> buildSqsSender() {
        SqsConfigSource configSource = SqsConfigSource.unnamed()
            .with(AwsConfig.REGION_CONFIG, "us-east-1")
            .with(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .with(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .with(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with(AloSqsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloSqsSender.create(configSource);
    }
}
```

Once you have an `AloSqsSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing SQS data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [SqsSenderResult](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/SqsSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).