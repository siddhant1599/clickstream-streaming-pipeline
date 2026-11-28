# Deduplication within a watermark

**Level: Advanced**

[Back to 05-stateful](../README.md)

```text
event ID -> already tracked? drop : emit + track
```

Retries can deliver the same click ID more than once. `dropDuplicatesWithinWatermark` remembers recent IDs and suppresses repeats; the watermark bounds how long Spark needs to retain that history. It is not permanent deduplication.

<!-- snippet: 05-stateful/src/main/java/teaching/Main.java#deduplication-within-a-watermark -->

[Open Main.java on GitHub (lines 69-72)](../src/main/java/teaching/Main.java#L69-L72)

```java
    static Dataset<Row> deduplicate(Dataset<Row> clicks) {
        return clicks.withWatermark("eventTime", "1 minute")
                .dropDuplicatesWithinWatermark("eventId");
    }
```

<!-- /snippet -->

## Try it

Change the duplicate `c2` fixture to a fresh ID. Run and observe the uniqueness assertion fail.
