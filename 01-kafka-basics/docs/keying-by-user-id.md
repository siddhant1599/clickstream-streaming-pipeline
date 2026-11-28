# Keying by user ID

**Level: Basic**

[Back to 01-kafka-basics](../README.md)

```text
click -> userId key -> chosen partition
```

Consumers often need a user's clicks in order. With the default producer partitioner and a fixed partition count, the same non-null key and serialization route clicks for that user to the same partition. The key is separate from the JSON value.

<!-- snippet: 01-kafka-basics/src/main/java/teaching/Main.java#keying-by-user-id -->

[Open Main.java on GitHub (lines 68-70)](../src/main/java/teaching/Main.java#L68-L70)

```java
    static ProducerRecord<String, String> keyByUser(String topic, ClickEvent event) {
        return new ProducerRecord<>(topic, event.userId(), event.json());
    }
```

<!-- /snippet -->

## Try it

Compare the returned partition and offsets for the two clicks. What ordering guarantee would still hold if they had different users?
