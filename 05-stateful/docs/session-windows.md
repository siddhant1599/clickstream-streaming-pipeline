# Session windows

**Level: Advanced**

[Back to 05-stateful](../README.md)

```text
click + click within gap -> session | gap | next session
```

A session groups a burst of activity rather than a fixed calendar bucket. Spark joins overlapping event intervals for each user, and a click after the inactivity gap starts a new session.

<!-- snippet: 05-stateful/src/main/java/teaching/Main.java#session-windows -->

[Open Main.java on GitHub (lines 62-65)](../src/main/java/teaching/Main.java#L62-L65)

```java
    static Dataset<Row> sessions(Dataset<Row> clicks) {
        return clicks.groupBy(col("userId"), session_window(col("eventTime"), "30 seconds"))
                .count();
    }
```

<!-- /snippet -->

## Try it

Try a `3 minutes` gap instead of 30 seconds. Predict why the two-session assertion no longer holds.
