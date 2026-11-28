# Consumer groups with offsets

**Level: Basic**

[Back to 01-kafka-basics](../README.md)

```text
group A -> commit next offset; group B -> own offsets
```

A consumer group shares partition assignments and tracks its own read position for each partition. After processing a record the demo commits the next offset, so reopening the same group resumes there. A new group with `earliest` has no commit and starts at the beginning.

<!-- snippet: 01-kafka-basics/src/main/java/teaching/Main.java#consumer-groups-with-offsets -->

[Open Main.java on GitHub (lines 97-111)](../src/main/java/teaching/Main.java#L97-L111)

```java
    static ConsumerRecord<String, String> readOneAndCommit(String topic, String group) {
        try (var consumer = consumer(group)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(250))) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    consumer.commitSync(Map.of(partition,
                            new org.apache.kafka.clients.consumer.OffsetAndMetadata(record.offset() + 1)));
                    return record;
                }
            }
            throw new IllegalStateException("No record found for " + group);
        }
    }
```

<!-- /snippet -->

## Try it

Compare the resumed and replayed offsets. Identify the commit you would defer until a real application had saved its result.
