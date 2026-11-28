# Producer acknowledgments and idempotence

**Level: Basic**

[Back to 01-kafka-basics](../README.md)

```text
send -> broker acknowledgment -> producer result
```

A producer can retry when it misses an acknowledgment. `acks=all` waits for all in-sync replicas; this single-broker demo has just one replica. Idempotence uses producer identities and sequence numbers to avoid broker duplicates from retries within one producer session. It does not deduplicate two application sends.

<!-- snippet: 01-kafka-basics/src/main/java/teaching/Main.java#producer-acks-and-idempotence -->

[Open Main.java on GitHub (lines 74-83)](../src/main/java/teaching/Main.java#L74-L83)

```java
    static KafkaProducer<String, String> producer() {
        return new KafkaProducer<>(Map.of(
                "bootstrap.servers", BROKER,
                "key.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "value.serializer", "org.apache.kafka.common.serialization.StringSerializer",
                "acks", "all",
                "enable.idempotence", true,
                "delivery.timeout.ms", 10000,
                "request.timeout.ms", 5000));
    }
```

<!-- /snippet -->

## Try it

Compare the explicit settings with the broker's replication factor in the topic creation code. Does this demo tolerate losing its only broker?
