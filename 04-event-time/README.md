# 04 · Event Time

**Level: Intermediate**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Clock comparison: event time precedes processing time
Tumbling windows: 1; sliding windows: 3
Closed 10:00 window: 2 clicks; dropped late events: 1
```

## Concepts

- [Event time against processing time](docs/event-time-against-processing-time.md)
- [Tumbling windows](docs/tumbling-windows.md)
- [Sliding windows](docs/sliding-windows.md)
- [Watermarks](docs/watermarks.md)
- [Late events](docs/late-events.md)
