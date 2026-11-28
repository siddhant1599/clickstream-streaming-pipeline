# Checkpoints with restart

**Level: Basic**

[Back to 03-streaming-basics](../README.md)

```text
Kafka offsets -> checkpoint -> restart at recorded progress
```

A restart should not read committed ranges again. Spark stores source offsets and batch commits at the checkpoint path; reusing that path with the same query lets it resume after its last successful micro-batch. An external sink still needs its own safe retry behavior.

<!-- snippet: 03-streaming-basics/src/main/java/teaching/Main.java#checkpoints-with-restart -->

[Open Main.java on GitHub (lines 70-76)](../src/main/java/teaching/Main.java#L70-L76)

```java
    static StreamingQuery start(Dataset<Row> clicks, String checkpoint, List<String> delivered) throws Exception {
        return clicks.writeStream().option("checkpointLocation", checkpoint)
                .trigger(microBatches()).foreachBatch((Dataset<Row> batch, Long batchId) -> {
                    batch.select("eventId").collectAsList().forEach(row -> delivered.add(row.getString(0)));
                    System.out.println("Finished micro-batch " + batchId);
                }).start();
    }
```

<!-- /snippet -->

## Try it

Give the second call to `start` a fresh checkpoint path. The demo assertion should catch `c1` being replayed.
