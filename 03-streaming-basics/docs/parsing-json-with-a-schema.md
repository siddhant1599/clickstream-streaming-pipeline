# Parsing JSON with a schema

**Level: Basic**

[Back to 03-streaming-basics](../README.md)

```text
binary value -> string -> structured click columns
```

Kafka does not assign meaning to the value bytes. Cast to a string and use `from_json` with the named types in `Demo.SCHEMA`, including a timestamp for `eventTime`; selecting `click.*` turns the parsed struct into ordinary columns.

<!-- snippet: 03-streaming-basics/src/main/java/teaching/Main.java#parsing-json-with-a-schema -->

[Open Main.java on GitHub (lines 51-54)](../src/main/java/teaching/Main.java#L51-L54)

```java
    static Dataset<Row> parse(Dataset<Row> kafka) {
        return kafka.select(from_json(col("value").cast("string"), SCHEMA).as("click"))
                .select("click.*");
    }
```

<!-- /snippet -->

## Try it

Add `clicks.printSchema()` after parsing and confirm that `eventTime` is a timestamp rather than a string.
