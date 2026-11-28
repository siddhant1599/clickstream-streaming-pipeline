# Topics and partitions

**Level: Basic**

[Back to 01-kafka-basics](../README.md)

```text
producer -> topic -> partition 0 | 1 | 2
```

A topic is a named log. Kafka splits it into partitions so writes and reads can happen in parallel. Ordering is within a partition, not across the whole topic; the admin client creates and describes this demo topic before any writes.

<!-- snippet: 01-kafka-basics/src/main/java/teaching/Main.java#topics-and-partitions -->

[Open Main.java on GitHub (lines 47-54)](../src/main/java/teaching/Main.java#L47-L54)

```java
    static void createTopic(String topic) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
            var description = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
            System.out.println("Topic partitions: " + description.partitions().size());
        }
    }
```

<!-- /snippet -->

## Try it

Change the partition count in the topic constructor from 3 to 4 and rerun. Look for the new count in the output.
