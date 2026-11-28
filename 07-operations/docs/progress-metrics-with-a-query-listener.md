# Progress metrics with a query listener

**Level: Advanced**

[Back to 07-operations](../README.md)

```text
completed batch -> progress event -> input rows + timing
```

A query can be alive while throughput falls or batch duration rises. The listener receives asynchronous progress events and logs input rows and trigger execution time for each nonempty batch; the driver waits for the expected notifications.

<!-- snippet: 07-operations/src/main/java/teaching/Main.java#progress-metrics-with-a-query-listener -->

[Open Main.java on GitHub (lines 61-76)](../src/main/java/teaching/Main.java#L61-L76)

```java
    static class Progress extends StreamingQueryListener {
        final CountDownLatch observed = new CountDownLatch(3);

        @Override public void onQueryStarted(QueryStartedEvent event) {}

        @Override public void onQueryProgress(QueryProgressEvent event) {
            var batch = event.progress();
            if ("limited".equals(batch.name()) && batch.numInputRows() > 0) {
                System.out.printf("Progress batch=%d input=%d durationMs=%s%n", batch.batchId(),
                        batch.numInputRows(), batch.durationMs().get("triggerExecution"));
                observed.countDown();
            }
        }

        @Override public void onQueryTerminated(QueryTerminatedEvent event) {}
    }
```

<!-- /snippet -->

## Try it

Run the demo and compare the three `input=` values. Which timing value varies across repeated runs?
