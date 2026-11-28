# Partitioned Parquet output

**Level: Advanced**

[Back to 06-enrichment-and-sinks](../README.md)

```text
rows -> Parquet -> event_date=YYYY-MM-DD/
```

Partitioned output groups files by a column value, letting readers skip unrelated directories when filtering. The query derives a UTC date from event time and uses the streaming Parquet sink with a checkpoint.

<!-- snippet: 06-enrichment-and-sinks/src/main/java/teaching/Main.java#partitioned-parquet-output -->

[Open Main.java on GitHub (lines 106-110)](../src/main/java/teaching/Main.java#L106-L110)

```java
    static StreamingQuery partitionedParquet(Dataset<Row> clicks, String checkpoint, String output) throws Exception {
        return clicks.withColumn("event_date", to_date(col("eventTime"))).writeStream()
                .format("parquet").partitionBy("event_date").option("checkpointLocation", checkpoint)
                .trigger(Trigger.AvailableNow()).start(output);
    }
```

<!-- /snippet -->

## Try it

Inspect the `event_date=2025-01-01` directory under `target/demo-*/output/parquet` after running.
