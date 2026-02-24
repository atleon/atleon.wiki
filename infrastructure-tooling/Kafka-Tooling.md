Atleon provides the following (non-infinite-streaming) tooling for Kafka.

## Reactive Admin
In order to reactively interact with a Kafka `Admin` client, Atleon provides `io.atleon.kafka.ReactiveAdmin`. Here are some examples of its usage:

```java
public class Example {

    public static void main(String[] args) {
        Map<String, Object> config = new HashMap<>();
        config.put(CommonClientsConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        ReactiveAdmin admin = ReactiveAdmin.create(config);

        // Get the total lag on all consumed topic-partitions for the provided consumer group
        long totalLag = admin.listTopicPartitionGroupOffsets("group-id")
            .reduce(0L, (sum, offsets) -> sum + offsets.estimateLag())
            .block();

        // List the earliest offsets for a given topic
        List<TopicPartition> topicPartitions = Collections.singletonList(new TopicPartition("topic", 0));
        Map<TopicPartition, Long> earliestOffsets = admin.listOffsets(topicPartitions, OffsetSpec.earliest()).block();

        // List a topic's partitions
        List<TopicPartition> topicPartitions = admin.listTopicPartitions("topic").collectList().block();
    }
}
```

## Lag-Based Dynamic Start-Stop
You can configure a stream to dynamically start and stop based on measured lag of any given consumer group. This is implemented via `io.atleon.kafka.KafkaLagThresholdStarterStopper` and configured via `io.atleon.core.StarterStopperConfig`. Here's an example:

```java
public class MyStreamConfig implements AloStreamConfig, StarterStopperConfig {

    @Override
    public StarterStopper buildStarterStopper() {
        return KafkaLagThresholdStarterStopper.create(configSource, "group-id")
            .withThresholds(10000, 1000); // Stop when lag is above 10000, start when at-or-below 1000
    }
}
```