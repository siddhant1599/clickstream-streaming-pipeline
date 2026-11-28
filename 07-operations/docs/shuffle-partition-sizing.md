# Shuffle partition sizing

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
upstream rows -> shuffle -> N downstream tasks
```

Grouping redistributes rows by key. Too few shuffle partitions can create large tasks; too many add overhead. The demo disables adaptive coalescing for its bounded comparison so the observed partition count matches the configured value.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#shuffle-partition-sizing -->

[Open Main.java on GitHub (lines 88-91)](../src/main/java/teaching/Main.java#L88-L91)

```java
    static void setShuffleSize(SparkSession spark, int partitions) {
        spark.conf().set("spark.sql.adaptive.enabled", false);
        spark.conf().set("spark.sql.shuffle.partitions", partitions);
    }
```

<!-- /snippet -->

## Try it

Set the count to 4 and update the assertion. Rerun to see the effect on the grouped snapshot's number of partitions.
