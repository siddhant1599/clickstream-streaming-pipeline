# 01 · Kafka Basics

**Level: Basic**

Run from this project directory:

```sh
./run.sh
```

The command starts the root Kafka broker if needed, builds this project with its Maven wrapper, runs its fixture and exits. It does not run any other project. To stop the broker afterward, follow the [root cleanup instructions](../README.md#run-one-project).

## Expected output

```text
Topic partitions: 3
Same user: partition=<number>, offsets=0,1
Same group resumed at 1; new group replayed offset 0
```

## Concepts

- [Topics and partitions](docs/topics-and-partitions.md)
- [The click event schema](docs/click-event-schema.md)
- [Keying by user ID](docs/keying-by-user-id.md)
- [Producer acknowledgments and idempotence](docs/producer-acks-and-idempotence.md)
- [Consumer groups with offsets](docs/consumer-groups-with-offsets.md)
