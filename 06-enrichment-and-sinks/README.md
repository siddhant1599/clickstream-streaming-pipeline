# 06 · Enrichment and Sinks

**Level: Advanced**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Stream-static join: /buy => Checkout
Stream-stream match: c1 + p1
Skipped committed batch 0
Replay left 2 durable rows
Partitioned Parquet: event_date=2025-01-01 (2 rows)
```

## Concepts

- [Stream-static joins](docs/stream-static-joins.md)
- [Stream-stream joins](docs/stream-stream-joins.md)
- [foreachBatch](docs/foreachbatch.md)
- [Idempotent writes for exactly-once output](docs/idempotent-writes-for-exactly-once-output.md)
- [Partitioned Parquet output](docs/partitioned-parquet-output.md)
