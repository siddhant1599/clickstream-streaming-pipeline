# foreachBatch

**Level: Advanced**

[Back to 06-enrichment-and-sinks](../README.md)

```text
micro-batch rows + batch ID -> ordinary batch operations
```

Some destinations have only a batch API. `foreachBatch` runs a callback on the driver with a bounded dataset and its batch ID, so you can use batch writers or other batch operations. A retry can invoke the callback again for the same ID.

<!-- snippet: 06-enrichment-and-sinks/src/main/java/teaching/Main.java#foreachbatch -->

[Open Main.java on GitHub (lines 81-88)](../src/main/java/teaching/Main.java#L81-L88)

```java
    static StreamingQuery forEachBatch(Dataset<Row> rows, String checkpoint, List<Row> snapshots) throws Exception {
        return rows.writeStream().trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<Row> batch, Long batchId) -> {
                    snapshots.addAll(batch.collectAsList());
                    System.out.println("foreachBatch processed batch " + batchId);
                }).start();
    }
```

<!-- /snippet -->

## Try it

Add a `batch.count()` print inside the callback and compare its result with the number of rows in the snapshot.
