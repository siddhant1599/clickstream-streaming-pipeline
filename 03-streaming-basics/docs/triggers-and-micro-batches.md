# Triggers and micro-batches

**Level: Basic**

[Back to 03-streaming-basics](../README.md)

```text
available offsets -> batch 0, batch 1, ... -> stop
```

A micro-batch processes a bounded range of offsets as one Spark job plan. `AvailableNow` captures the available backlog when the query begins, processes it in one or more micro-batches, and stops, which makes the demo repeatable.

<!-- snippet: 03-streaming-basics/src/main/java/teaching/Main.java#triggers-and-micro-batches -->

[Open Main.java on GitHub (lines 64-66)](../src/main/java/teaching/Main.java#L64-L66)

```java
    static Trigger microBatches() {
        return Trigger.AvailableNow();
    }
```

<!-- /snippet -->

## Try it

Compare the printed micro-batch IDs before and after restart. Why does the second run use the next ID?
