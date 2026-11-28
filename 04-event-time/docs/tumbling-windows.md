# Tumbling windows

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
10:00 |----- bucket -----| 10:01 |----- bucket -----|
```

Tumbling windows group timestamps into fixed, non-overlapping buckets. A click advances exactly one counter; the one-minute window contains its start time but not its end time.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#tumbling-windows -->

[Open Main.java on GitHub (lines 67-69)](../src/main/java/teaching/Main.java#L67-L69)

```java
    static Dataset<Row> tumbling(Dataset<Row> clicks) {
        return clicks.groupBy(window(col("eventTime"), "1 minute")).count();
    }
```

<!-- /snippet -->

## Try it

Change the second fixture's event time to `10:01:00`. Predict how many tumbling windows appear before running; the original assertion will no longer hold.
