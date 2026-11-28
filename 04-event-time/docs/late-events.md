# Late events

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
event for closed window -> dropped; final count stays unchanged
```

Append mode publishes a window after the watermark passes its end. The demo advances the watermark before sending a click for the already closed window, so the late click does not revise that count and Spark records a watermark drop.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#late-events -->

[Open Main.java on GitHub (lines 40-45)](../src/main/java/teaching/Main.java#L40-L45)

```java
            demo.send(topic, "too-late", "ana", "/home", "10:00:20");
            var lateQuery = finalWindows(clicks, checkpoint, closed);
            Demo.finish(lateQuery);
            long dropped = Arrays.stream(lateQuery.recentProgress())
                    .flatMap(progress -> Arrays.stream(progress.stateOperators()))
                    .mapToLong(operator -> operator.numRowsDroppedByWatermark()).sum();
```

<!-- /snippet -->

## Try it

Move the `too-late` send before the `advance` send. Predict how the finalized count and drop metric change; the original assertions should no longer hold.
