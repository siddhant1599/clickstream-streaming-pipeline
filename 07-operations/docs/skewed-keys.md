# Skewed keys

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
hot user -> (user, salt) partial counts -> merge by user
```

One hot key can concentrate work even if there are many shuffle partitions. Splitting it across a deterministic salt creates multiple partial counts, then summing by user restores the result. This works for mergeable aggregates; it does not preserve per-user row order.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#skewed-keys -->

[Open Main.java on GitHub (lines 95-99)](../src/main/java/teaching/Main.java#L95-L99)

```java
    static Dataset<Row> saltedCounts(Dataset<Row> clicks) {
        return clicks.withColumn("salt", pmod(hash(col("eventId")), lit(4)))
                .groupBy("userId", "salt").count()
                .groupBy("userId").agg(sum("count").as("count"));
    }
```

<!-- /snippet -->

## Try it

Replace the salt expression with `lit(0)`. The counts still match; explain why it no longer spreads a hot key.
