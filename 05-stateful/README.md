# 05 · Stateful Streaming

**Level: Advanced**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Session click counts: 1, 3
Unique click IDs: 3
State store rows before timeout: 1
User updates: [...ana count=4...ana timed out...]
```

## Concepts

- [Session windows](docs/session-windows.md)
- [Deduplication within a watermark](docs/deduplication-within-a-watermark.md)
- [Custom per-user state](docs/custom-per-user-state.md)
- [State timeouts](docs/state-timeouts.md)
- [The state store](docs/state-store.md)
