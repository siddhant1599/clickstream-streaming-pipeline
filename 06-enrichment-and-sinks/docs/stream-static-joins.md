# Stream-static joins

**Level: Advanced**

[Back to 06-enrichment-and-sinks](../README.md)

```text
stream clicks + static page map -> enriched clicks
```

A click path may need human-readable metadata. A left join looks up the page in a bounded reference dataset while keeping clicks with no match. The static data does not advance independently like a second stream.

<!-- snippet: 06-enrichment-and-sinks/src/main/java/teaching/Main.java#stream-static-joins -->

[Open Main.java on GitHub (lines 65-67)](../src/main/java/teaching/Main.java#L65-L67)

```java
    static Dataset<Row> enrich(Dataset<Row> clicks, Dataset<Row> pages) {
        return clicks.join(pages, "page", "left_outer");
    }
```

<!-- /snippet -->

## Try it

Change the label `Checkout` to `Order`. Update the corresponding assertion and inspect the enriched value in the batch snapshot.
