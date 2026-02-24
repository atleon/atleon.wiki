Atleon provides an out-of-the-box integration with [AWS' SQS](https://aws.amazon.com/sqs/).

SQS resources are created using instances of [SqsConfigSource](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/SqsConfigSource.java).

## Receiving
In order to receive messages from SQS, you will need to construct an [AloSqsReceiver](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsReceiver.java). `AloSqsReceiver` is backed by [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the common configurations for building an `AloSqsReceiver`:

| Configuration                       | Description                                                                                                                                             | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SQS consumption                                                                                                                | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                                                                | `"default"`, `"static"`                      |
| `aws.credentials.type`              | Configures type of statically provided credentials                                                                                                      | `"basic"`, `"session"`                       |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                                                                   | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Access Key ID                                                                                                                   | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |
| `sqs.endpoint.override`             | URI override of SQS endpoint to hit                                                                                                                     | `"sqs.us-east-1.amazonaws.com"`              |
| `sqs.receiver.body.deserializer`    | Implementation of [BodyDeserializer](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/BodyDeserializer.java) used to deserialize message bodies | `"io.atleon.aws.sqs.StringBodyDeserializer"` |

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
        return AloSqsReceiver.from(configSource);
    }
}
```

Once you have an `AloSqsReceiver`, you can use any of its `receive*` methods to create an `AloFlux` of data from an SQS queue.

## Sending
In order to send messages to SQS, you will need to construct an [AloSqsSender](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/AloSqsSender.java). `AloSqsSender` is backed by [SqsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sqs/SqsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the common configurations for building an `AloSqsSender`:

| Configuration                       | Description                                                                                                                                       | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SQS consumption                                                                                                          | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                                                          | `"default"`, `"static"`                      |
| `aws.credentials.type`              | Configures type of statically provided credentials                                                                                                | `"basic"`, `"session"`                       |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                                                             | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Access Key ID                                                                                                             | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |
| `sqs.endpoint.override`             | URI override of SQS endpoint to hit                                                                                                               | `"sqs.us-east-1.amazonaws.com"`              |
| `sqs.sender.body.serializer`        | Implementation of [BodySerializer](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/BodySerializer.java) used to serialize message bodies | `"io.atleon.aws.sqs.StringBodySerializer"`   |

Example construction of `AloSqsReceiver`:
```java
import io.atleon.aws.sqs.AloSqsSender;
import io.atleon.aws.sqs.StringBodySerializer;
import io.atleon.aws.sqs.SqsConfigSource;
import io.atleon.aws.util.AwsConfig;

public class Example {
    public static AloSqsSender<String> buildSqsReceiver() {
        SqsConfigSource configSource = SqsConfigSource.unnamed()
            .with(AwsConfig.REGION_CONFIG, "us-east-1")
            .with(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .with(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .with(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with(AloSqsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloSqsSender.from(configSource);
    }
}
```

Once you have an `AloSqsSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing SQS data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [SqsSenderResult](../tree/main/infrastructures/aws-sqs/src/main/java/io/atleon/aws/sqs/SqsSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).