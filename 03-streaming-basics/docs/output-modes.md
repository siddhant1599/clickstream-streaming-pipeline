# Output modes

**Level: Basic**

[Back to 03-streaming-basics](../README.md)

```text
result table -> complete output -> whole snapshot
```

Output mode selects which result rows go to the sink. Complete mode emits the entire current result table even when a count changes. Update emits changed rows; append emits only new final rows, and an aggregation often needs a watermark before it can declare a row final.

<!-- snippet: 03-streaming-basics/src/main/java/teaching/Main.java#output-modes -->

[Open Main.java on GitHub (lines 64-66)](../src/main/java/teaching/Main.java#L64-L66)

```java
    static DataStreamWriter<Row> mode(DataStreamWriter<Row> aggregated) {
        return aggregated.outputMode("complete");
    }
```

<!-- /snippet -->

## Try it

Switch the complete-mode aggregation to `append` without adding a watermark. Observe the error, then restore complete mode.
