# Failure recovery

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
batch fails before commit -> restart checkpoint -> same batch ID
```

A checkpoint stores the offset range for a batch as well as whether the batch committed. The demo throws before committing sink output, restarts the same query, and verifies that the uncommitted range runs again with the original batch ID. Side effects before failure would need idempotence.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#failure-recovery -->

[Open Main.java on GitHub (lines 103-126)](../src/main/java/teaching/Main.java#L103-L126)

```java
    static void recover(Dataset<Row> clicks, String checkpoint) throws Exception {
        List<Long> delivered = new ArrayList<>();
        try {
            Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                    .option("checkpointLocation", checkpoint)
                    .foreachBatch((Dataset<Row> batch, Long id) -> {
                        if (id == 1) throw new IllegalStateException(FAILURE);
                        delivered.add(id);
                    }).start());
            throw new IllegalStateException("Expected demo failure");
        } catch (StreamingQueryException expected) {
            if (!expected.getMessage().contains(FAILURE)) throw expected;
        }
        Demo.expect(delivered.equals(List.of(0L)), "Expected batch 0 to commit before batch 1 failed");
        List<Long> recovered = new ArrayList<>();
        Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<Row> batch, Long id) -> {
                    Demo.expect(batch.count() == (id == 1 ? 2 : 1), "Unexpected recovered range");
                    recovered.add(id);
                }).start());
        Demo.expect(recovered.equals(List.of(1L, 2L)), "Expected recovery without replaying batch 0");
        System.out.println("Failure recovery: skipped committed batch 0, retried batch 1, completed batch 2");
    }
```

<!-- /snippet -->

## Try it

Try a new checkpoint in the second start. The demo should catch the query reading batch 0 again instead of resuming at batch 1.
