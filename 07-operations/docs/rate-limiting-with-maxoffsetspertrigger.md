# Rate limiting with maxOffsetsPerTrigger

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
5 Kafka offsets -> batch of 2 -> 2 -> 1
```

A large backlog can overload a batch. `maxOffsetsPerTrigger` limits the Kafka offsets taken in each trigger and shares the source-wide budget across partitions. This single-partition fixture makes the effect deterministic.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#rate-limiting-with-maxoffsetspertrigger -->

[Open Main.java on GitHub (lines 80-84)](../src/main/java/teaching/Main.java#L80-L84)

```java
    static Dataset<Row> limited(SparkSession spark, String topic) {
        return Demo.parse(spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", Demo.BROKER).option("subscribe", topic)
                .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 2).load());
    }
```

<!-- /snippet -->

## Try it

Change the limit to 3, adjust the expected progress to two batches, and verify the split is 3 then 2.
