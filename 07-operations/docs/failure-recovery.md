# Failure recovery

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
batch fails before commit -> restart checkpoint -> same batch ID
```

A checkpoint stores the offset range for a batch as well as whether the batch committed. The demo throws before committing sink output, restarts the same query, and verifies that the uncommitted range runs again with the original batch ID. Side effects before failure would need idempotence.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#failure-recovery -->

[Open Main.java on GitHub (lines 103-125)](../src/main/java/teaching/Main.java#L103-L125)

```java
    static void recover(Dataset<Row> clicks, String checkpoint) throws Exception {
        List<Long> attempted = new ArrayList<>();
        try {
            Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                    .option("checkpointLocation", checkpoint)
                    .foreachBatch((Dataset<Row> batch, Long id) -> {
                        attempted.add(id);
                        throw new IllegalStateException(FAILURE);
                    }).start());
            throw new IllegalStateException("Expected demo failure");
        } catch (StreamingQueryException expected) {
            if (!expected.getMessage().contains(FAILURE)) throw expected;
        }
        List<Long> recovered = new ArrayList<>();
        Demo.finish(clicks.writeStream().trigger(Trigger.AvailableNow())
                .option("checkpointLocation", checkpoint)
                .foreachBatch((Dataset<Row> batch, Long id) -> {
                    Demo.expect(batch.count() == 5, "Expected all five rows in the retried batch");
                    recovered.add(id);
                }).start());
        Demo.expect(attempted.equals(List.of(0L)) && recovered.equals(attempted), "Expected batch 0 to retry");
        System.out.println("Failure recovery: retried batch 0 with 5 rows");
    }
```

<!-- /snippet -->

## Try it

Try a new checkpoint in the second start and explain why this fixture can coincidentally use batch 0 again even without recovering recorded progress.
