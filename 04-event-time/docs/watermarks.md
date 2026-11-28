# Watermarks

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
maximum observed event time - delay -> watermark
```

Some event-time operations have to retain state for out-of-order arrivals. Spark moves the watermark using observed event times and the configured delay so old windows can be finalized and their state removed. It is not a wall-clock timer.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#watermarks -->

[Open Main.java on GitHub (lines 79-81)](../src/main/java/teaching/Main.java#L79-L81)

```java
    static Dataset<Row> withWatermark(Dataset<Row> clicks) {
        return clicks.withWatermark("eventTime", "1 minute");
    }
```

<!-- /snippet -->

## Try it

Find the advancing event at `10:05:00`. Which watermark does it make possible with the one-minute delay?
