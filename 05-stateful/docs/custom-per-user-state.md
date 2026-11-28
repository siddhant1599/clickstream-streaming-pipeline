# Custom per-user state

**Level: Advanced**

[Back to 05-stateful](../README.md)

```text
(user, new clicks, previous count) -> next count
```

When a built-in aggregate does not fit a business rule, keyed state gives your function the previous value and this batch's rows for one key. This demo reads the old count, counts the new clicks, and saves the resulting total for the next batch.

<!-- snippet: 05-stateful/src/main/java/teaching/Main.java#custom-per-user-state -->

[Open Main.java on GitHub (lines 88-98)](../src/main/java/teaching/Main.java#L88-L98)

```java
    static UserUpdate countUser(Iterator<Row> clicks, GroupState<Long> state) {
        long count = state.exists() ? state.get() : 0;
        long latest = 0;
        while (clicks.hasNext()) {
            Row click = clicks.next();
            latest = Math.max(latest, click.<java.sql.Timestamp>getAs("eventTime").getTime());
            count++;
        }
        state.update(count);
        return new UserUpdate(count, latest);
    }
```

<!-- /snippet -->

## Try it

Change a fixture's `userId` to a third user and find which assertion detects the extra key in state.
