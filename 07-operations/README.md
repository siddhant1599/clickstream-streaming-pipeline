# 07 · Operations

**Level: Advanced**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project). An error log for the deliberately failed batch is expected; the process then recovers.

## Expected output

```text
Progress batch=0 input=2 durationMs=<milliseconds>
Rate-limited input batches: [2, 2, 1]
Shuffle partitions: 3; hot user ana has 4 clicks after salting
Failure recovery: skipped committed batch 0, retried batch 1, completed batch 2
```

## Concepts

- [Progress metrics with a query listener](docs/progress-metrics-with-a-query-listener.md)
- [Rate limiting with maxOffsetsPerTrigger](docs/rate-limiting-with-maxoffsetspertrigger.md)
- [Shuffle partition sizing](docs/shuffle-partition-sizing.md)
- [Skewed keys](docs/skewed-keys.md)
- [Failure recovery](docs/failure-recovery.md)
