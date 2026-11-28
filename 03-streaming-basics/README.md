# 03 · Streaming Basics

**Level: Basic**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Complete mode: /home=1
Finished micro-batch 0
Finished micro-batch 1
Checkpoint deliveries: [c1, c2] (c2 only on restart)
```

## Concepts

- [Reading Kafka as a stream](docs/reading-kafka-as-a-stream.md)
- [Parsing JSON with a schema](docs/parsing-json-with-a-schema.md)
- [Triggers and micro-batches](docs/triggers-and-micro-batches.md)
- [Output modes](docs/output-modes.md)
- [Checkpoints with restart](docs/checkpoints-with-restart.md)
