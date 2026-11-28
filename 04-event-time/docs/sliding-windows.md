# Sliding windows

**Level: Intermediate**

[Back to 04-event-time](../README.md)

```text
window A: |-----------|
window B:       |-----------|
```

Sliding windows summarize overlapping periods. With a one-minute width and a 30-second slide, a single click contributes to two windows, and two neighboring clicks can share a window without sharing every window.

<!-- snippet: 04-event-time/src/main/java/teaching/Main.java#sliding-windows -->

[Open Main.java on GitHub (lines 73-75)](../src/main/java/teaching/Main.java#L73-L75)

```java
    static Dataset<Row> sliding(Dataset<Row> clicks) {
        return clicks.groupBy(window(col("eventTime"), "1 minute", "30 seconds")).count();
    }
```

<!-- /snippet -->

## Try it

Set the slide to `1 minute` and explain why the expected three windows no longer appear.
