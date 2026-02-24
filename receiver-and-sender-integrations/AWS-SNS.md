Atleon provides out-of-the-box integration with [AWS' SNS](https://aws.amazon.com/sns/).

SNS resources are created using instances of [SnsConfigSource](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/SnsConfigSource.java).

## Sending
In order to send messages to SNS, you will need to construct an [AloSnsSender](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/AloSnsSender.java). `AloSnsSender` is backed by [SnsAsyncClient](https://sdk.amazonaws.com/java/api/latest/software/amazon/awssdk/services/sns/SnsAsyncClient.html) and Atleon exposes properties through which that client can be configured.

The following table shows the common configurations for building an `AloSnsSender`:

| Configuration                       | Description                                                                                                                                       | Example Value(s)                             |
|-------------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------|
| `aws.region`                        | The region to target for SNS consumption                                                                                                          | `"us-east-1"`                                |
| `aws.credentials.provider.type`     | Configures the source of AWS credentials                                                                                                          | `"default"`, `"static"`                      |
| `aws.credentials.type`              | Configures type of statically provided credentials                                                                                                | `"basic"`, `"session"`                       |
| `aws.credentials.access.key.id`     | Statically provided AWS Access Key ID                                                                                                             | `"AKIAIOSFODNN7EXAMPLE"`                     |
| `aws.credentials.secret.access.key` | Statically provided AWS Access Key ID                                                                                                             | `"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"` |
| `sns.endpoint.override`             | URI override of SNS endpoint to hit                                                                                                               | `"sns.us-east-1.amazonaws.com"`              |
| `sns.sender.body.serializer`        | Implementation of [BodySerializer](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/BodySerializer.java) used to serialize message bodies | `"io.atleon.aws.sns.StringBodySerializer"`   |

Example construction of `AloSnsReceiver`:
```java
import io.atleon.aws.sns.AloSnsSender;
import io.atleon.aws.sns.StringBodySerializer;
import io.atleon.aws.sns.SnsConfigSource;
import io.atleon.aws.util.AwsConfig;

public class Example {
    public static AloSnsSender<String> buildSnsReceiver() {
        SnsConfigSource configSource = SnsConfigSource.unnamed()
            .with(AwsConfig.REGION_CONFIG, "us-east-1")
            .with(AwsConfig.CREDENTIALS_PROVIDER_TYPE_CONFIG, AwsConfig.CREDENTIALS_PROVIDER_TYPE_STATIC)
            .with(AwsConfig.CREDENTIALS_ACCESS_KEY_ID_CONFIG, "AKIAIOSFODNN7EXAMPLE")
            .with(AwsConfig.CREDENTIALS_SECRET_ACCESS_KEY_CONFIG, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
            .with(AloSnsSender.BODY_SERIALIZER_CONFIG, StringBodySerializer.class.getName());
        return AloSnsSender.from(configSource);
    }
}
```

Once you have an `AloSnsSender`, you can use its `send*` methods to send a single message at a time, send a `Publisher` of `Alo` items referencing SNS data (which an `AloFlux` is), as well as send `Publisher` of non-`Alo` items. Note that the result of invoking any `send` method is a `Publisher` of [SnsSenderResult](../tree/main/infrastructures/aws-sns/src/main/java/io/atleon/aws/sns/SnsSenderResult.java) which must be subscribed to in order for messages to actually be sent.

Note that you **must** use the `sendAlo*` methods of the Sender when sending is done in an `AloFlux` transform. The `Subscriber` for these `Publishers` is typically [DefaultAloSenderResultSubscriber](../tree/main/base/core/src/main/java/io/atleon/core/DefaultAloSenderResultSubscriber.java).