# Event time against processing time

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
click timestamp ----> Spark batch execution timestamp
```

An old click can arrive in a new batch. Event time comes from the producer; processing time comes from the system evaluating the batch. The example projects both so an old fixture retains its original timestamp even when processed today.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#event-time-against-processing-time -->

[Open Main.java on GitHub (lines 58-60)](../src/main/java/teaching/Main.java#L58-L60)

```java
    static Dataset<Row> withBothClocks(Dataset<Row> clicks) {
        return clicks.select(col("eventId"), col("eventTime"), current_timestamp().as("processingTime"));
    }
```

<!-- /snippet -->

## Try it

Temporarily print the rows in `times` and compare the two timestamps for each click.
