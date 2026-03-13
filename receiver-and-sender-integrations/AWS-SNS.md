Atleon provides out-of-the-box integration with [AWS' SNS](https://aws.amazon.com/sns/), which is available from Maven Central as `io.atleon:atleon-aws-sns`.

## Low-Level SnsSender

`io.atleon.aws.sns.SnsSender` provides low-level reactive sending of SNS messages. Messages are wrapped as `SnsSenderMessage` objects and results are emitted as `SnsSenderResult` objects.

The following table shows the common configurations for building an `SnsSender`:

| Configuration                       | Description                                                                                                  | Example Value(s)                             |
|-------------------------------------|--------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SNS sending                                                                         | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                     | `"default"`, `"static"`                      |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                        | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Secret Access Key                                                                    | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |

Note that these configurations are Atleon-specific property-based enablements for building the underlying [SnsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sns/SnsAsyncClient.html). All available configuration options can be found in [AwsConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/AwsConfig.java) and [SdkConfig](../tree/main/infrastructures/aws-util/src/main/java/io/atleon/aws/util/SdkConfig.java).

### Basic Usage

```java
import io.atleon.aws.sns.SnsSender;
import io.atleon.aws.sns.SnsSenderMessage;
import io.atleon.aws.sns.SnsSenderOptions;
import io.atleon.aws.sns.SnsAddress;
import io.atleon.aws.util.AwsConfig;

public class BasicSenderExample {

    public static void main(String[] args) {
        SnsSenderOptions options = SnsSenderOptions.newBuilder()
            .clientProperty(AwsConfig.REGION_CONFIG, "us-east-1")
            .clientProperty(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .clientProperty(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .clientProperty(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .build();

        SnsSender sender = SnsSender.create(options);
        try {
            // Send a single message to a topic ARN
            sender.send(
                SnsSenderMessage.<Void>newBuilder().body("Hello, SNS!").build(),
                SnsAddress.topicArn("arn:aws:sns:us-east-1:123456789012:my-topic")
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
        SnsSender sender = SnsSender.create(options);

        // Send multiple messages
        Flux<SnsSenderMessage<Object>> messages = Flux.just(
            SnsSenderMessage.<Object>newBuilder().body("message-1").build(),
            SnsSenderMessage.<Object>newBuilder().body("message-2").build(),
            SnsSenderMessage.<Object>newBuilder().body("message-3").build()
        );

        String topicArn = "arn:aws:sns:us-east-1:123456789012:my-topic";

        sender.send(messages, topicArn)
            .doOnNext(result -> result.successMetadata().ifPresent(
                metadata -> System.out.println("Sent message: " + metadata.messageId())))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

### FIFO Topic Sending

```java
public class FifoSenderExample {

    public static void main(String[] args) {
        SnsSender sender = SnsSender.create(options);

        // Send messages to a FIFO topic with deduplication and ordering
        Flux<SnsSenderMessage<Object>> messages = Flux.just(
            SnsSenderMessage.<Object>newBuilder()
                .body("order-event-1")
                .messageGroupId("order-123")
                .messageDeduplicationId("event-001")
                .build(),
            SnsSenderMessage.<Object>newBuilder()
                .body("order-event-2")
                .messageGroupId("order-123")
                .messageDeduplicationId("event-002")
                .build()
        );

        String topicArn = "arn:aws:sns:us-east-1:123456789012:my-topic.fifo";

        sender.send(messages, topicArn)
            .doOnNext(result -> System.out.println("Sent to FIFO topic"))
            .doFinally(signal -> sender.close())
            .subscribe();
    }
}
```

## `Alo` SNS Sender

You can send `Alo` decorated messages to SNS using [AloSnsSender](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/AloSnsSender.java). `AloSnsSender` is backed by [SnsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sns/SnsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the **required** configurations for building an `AloSnsSender` (supplemented by common configurations above):

| Configuration                       | Description                                                                                                                                       | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `sns.sender.body.serializer`        | Implementation of [BodySerializer](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/BodySerializer.java) used to serialize message bodies | `"io.atleon.aws.sns.StringBodySerializer"`   |

Note that unlike Kafka (where serializers/deserializers are a native client configuration), SNS natively works with `String` message bodies. The `sns.sender.body.serializer` configuration is an Atleon-specific enablement that allows typed serialization of message bodies. All available Atleon-specific sender configuration options can be found in [AloSnsSender](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/AloSnsSender.java).

Example construction of `AloSnsSender`:
```java
import io.atleon.aws.sns.AloSnsSender;
import io.atleon.aws.sns.StringBodySerializer;
import io.atleon.aws.sns.SnsConfigSource;
import io.atleon.aws.util.AwsConfig;

public class Example {
    public static AloSnsSender<String> buildSnsSender() {
        SnsConfigSource configSource = SnsConfigSource.unnamed()
            .with(AwsConfig.REGION_CONFIG, "us-east-1")
            .with(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .with(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .with(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with(AloSnsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloSnsSender.create(configSource);
    }
}
```

Once you have an `AloSnsSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing SNS data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [SnsSenderResult](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/SnsSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).