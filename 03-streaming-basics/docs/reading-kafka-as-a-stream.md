# Reading Kafka as a stream

**Level: Basic**

[Back to 03-streaming-basics](../README.md)

```text
Kafka topic -> readStream -> streaming rows
```

Spark treats new Kafka records as new rows in an input table. The Kafka source returns metadata and binary key/value columns. `earliest` controls where a new query starts; a query restarting from its checkpoint uses saved offsets instead.

<!-- snippet: 03-streaming-basics/src/main/java/teaching/Main.java#reading-kafka-as-a-stream -->

[Open Main.java on GitHub (lines 43-48)](../src/main/java/teaching/Main.java#L43-L48)

```java
    static Dataset<Row> readKafka(SparkSession spark, String topic) {
        return spark.readStream().format("kafka")
                .option("kafka.bootstrap.servers", Demo.BROKER)
                .option("subscribe", topic).option("startingOffsets", "earliest")
                .load();
    }
```

<!-- /snippet -->

## Try it

Change `earliest` to `latest` and rerun. Explain why the demo's preloaded clicks are no longer available to its new query, then restore the option.
