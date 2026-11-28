# The state store

**Level: Advanced**

[Back to 05-stateful](../README.md)

```text
keyed operator -> checkpoint/state -> restored versions
```

State has to survive executor and query restarts. Spark keeps versioned state for stateful operators under the checkpoint; progress metrics expose totals without reading the storage format. The demo measures the store and checks that its directory exists.

<!-- snippet: 05-stateful/src/main/java/teaching/Main.java#state-store -->

[Open Main.java on GitHub (lines 114-117)](../src/main/java/teaching/Main.java#L114-L117)

```java
    static long stateRows(StreamingQuery query) {
        return Arrays.stream(query.lastProgress().stateOperators())
                .mapToLong(operator -> operator.numRowsTotal()).sum();
    }
```

<!-- /snippet -->

## Try it

After running, find `target/demo-*/checkpoints/users/state` and compare the filesystem entry with the printed state-row count.
