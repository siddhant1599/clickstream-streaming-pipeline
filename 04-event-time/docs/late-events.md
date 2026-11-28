# Late events

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
event for closed window -> dropped; final count stays unchanged
```

Append mode publishes a window after the watermark passes its end. The demo advances the watermark before sending a click for the already closed window, so the late click does not revise that count and Spark records a watermark drop.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#late-events -->

[Open Main.java on GitHub (lines 82-87)](../src/main/java/teaching/Main.java#L82-L87)

```java
    static StreamingQuery finalWindows(Dataset<Row> clicks, String checkpoint, List<Row> closed) throws Exception {
        return tumbling(withWatermark(clicks)).writeStream().outputMode("append")
                .option("checkpointLocation", checkpoint).trigger(Trigger.AvailableNow())
                .foreachBatch((Dataset<Row> batch, Long id) -> closed.addAll(batch.collectAsList()))
                .start();
    }
```

<!-- /snippet -->

## Try it

Move the `too-late` send before the `advance` send. Predict how the finalized count and drop metric change; the original assertions should no longer hold.
