# Stream-stream joins

**Level: Advanced**

[Back to 06-enrichment-and-sinks](../README.md)

```text
click stream + conversion stream -> match by user and time
```

Both streams can arrive out of order, so Spark retains candidates on both sides. Watermarks and a bounded time condition let old candidates be discarded. The demo joins a conversion to a click for the same user only if it occurs within the next minute.

<!-- snippet: 06-enrichment-and-sinks/src/main/java/teaching/Main.java#stream-stream-joins -->

[Open Main.java on GitHub (lines 71-77)](../src/main/java/teaching/Main.java#L71-L77)

```java
    static Dataset<Row> joinStreams(Dataset<Row> clicks, Dataset<Row> conversions) {
        var c = clicks.withWatermark("eventTime", "1 minute").alias("c");
        var p = conversions.withWatermark("eventTime", "1 minute").alias("p");
        return c.join(p, expr("c.userId = p.userId AND p.eventTime >= c.eventTime"
                        + " AND p.eventTime <= c.eventTime + INTERVAL 1 MINUTE"))
                .select(col("c.eventId").as("click"), col("p.eventId").as("conversion"));
    }
```

<!-- /snippet -->

## Try it

Move the conversion timestamp forward by two minutes and check that the original match assertion fails.
