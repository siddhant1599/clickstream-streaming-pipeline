# State timeouts

**Level: Advanced**

[Back to 05-stateful](../README.md)

```text
watermark passes stored deadline -> timeout callback -> remove
```

Idle keys need an explicit lifecycle. The query selects event-time timeouts, so Spark calls the function with `hasTimedOut()` when the watermark passes a key's deadline. The timeout branch removes that state and emits an observable expiration.

<!-- snippet: 05-stateful/src/main/java/teaching/Main.java#state-timeouts -->

[Open Main.java on GitHub (lines 103-111)](../src/main/java/teaching/Main.java#L103-L111)

```java
    static String withTimeout(String user, Iterator<Row> clicks, GroupState<Long> state) {
        if (state.hasTimedOut()) {
            state.remove();
            return user + " timed out";
        }
        var update = countUser(clicks, state);
        state.setTimeoutTimestamp(update.latest() + 60_000);
        return user + " count=" + update.count();
    }
```

<!-- /snippet -->

## Try it

Change the advancing click from `10:05:00` to `10:02:10`. Predict whether Ana's timeout can fire and check the assertion.
