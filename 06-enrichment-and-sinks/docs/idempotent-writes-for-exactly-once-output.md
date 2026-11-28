# Idempotent writes for exactly-once output

**Level: Advanced**

[Back to 06-enrichment-and-sinks](../README.md)

```text
batch ID -> staging folder -> atomic rename -> committed folder
```

A crash between a sink commit and Spark's commit can repeat a batch. This local, single-writer sink stages output and atomically moves it to a directory named by batch ID; replay skips the committed directory. Keep that directory scoped to one logical query and use a sink-specific transaction for remote or concurrent writers.

<!-- snippet: 06-enrichment-and-sinks/src/main/java/teaching/Main.java#idempotent-writes-for-exactly-once-output -->

[Open Main.java on GitHub (lines 92-102)](../src/main/java/teaching/Main.java#L92-L102)

```java
    static void writeOnce(Dataset<Row> batch, long batchId, Path root) throws Exception {
        Files.createDirectories(root);
        Path committed = root.resolve("batch-" + batchId);
        if (Files.exists(committed)) {
            System.out.println("Skipped committed batch " + batchId);
            return;
        }
        Path staging = root.resolve(".staging-" + batchId);
        batch.write().mode("overwrite").parquet(staging.toString());
        Files.move(staging, committed, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
    }
```

<!-- /snippet -->

## Try it

Run the deliberate replay and look for `Skipped committed batch 0`. Why would appending rows on every retry create duplicates?
