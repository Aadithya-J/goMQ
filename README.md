# GoMQ

A small persistent message broker written in Go with only the standard library. Producers and consumers talk to it over TCP, and messages that haven't been acknowledged survive a broker crash.

## What it does

- **Acknowledgements:** a message stays with the broker until a consumer acks it.
- **Visibility timeout:** a message that isn't acked within 30 seconds is delivered again. If a consumer disconnects, its unacked messages go back in the queue straight away.
- **Dead-letter queues:** after 5 failed deliveries a message moves to `<queue>.dlq`.
- **Write-ahead log:** every publish and ack is written to a log per queue, with a CRC32 checksum on each record.
- **Crash recovery:** on startup the broker replays each log. If the last record was only half written, it is cut off and the rest is kept.
- **Compaction:** when a log passes 10 MB it is rewritten with only the messages that are still waiting.

## Run it

You need Go 1.24 or later. Use three terminals:

```bash
go run ./cmd/broker
```

```bash
go run ./cmd/consumer orders
```

```bash
echo "default orders hello" | go run ./cmd/producer
```

To see recovery, publish a few messages with no consumer running, stop the broker with `kill -9`, start it again, then start the consumer.

## How it works

```text
producer --TCP--> connection handler --> command channel --> broker loop --> queue --> WAL
                                                                  |
consumer <--TCP-- write loop <------- consumer channel <----------+
```

A single goroutine runs the broker loop, and publishes, subscribes and acks reach it as commands on a channel. That keeps message order simple and avoids most locking.

Each frame is a 4-byte big-endian length followed by a text command:

| Command | Sent by |
|---|---|
| `CONNECT <client-id>` | client |
| `PUBLISH <exchange> <key> <body>` | producer |
| `SUBSCRIBE <queue>` | consumer |
| `ACK <message-id>` | consumer |
| `DELIVER <message-id> <body>` | broker |

Each log record is:

```text
crc32 (4) | type (1) | timestamp (8) | key length (2) | key | value length (4) | value
```

## Design choices

**Batched fsync.** Calling fsync on every publish would limit throughput to the speed of the disk. The log is flushed and synced every 20 ms instead, so a crash can lose up to about the last 20 ms of messages.

**At-least-once delivery.** A consumer can see the same message twice, for example if it crashes after doing the work but before the ack. Consumers should be safe to run twice on the same message.

## Tests and benchmark

```bash
go test -race ./...
go test ./internal/storage -run xxx -bench Append
```

The tests cover restart recovery, half-written records, corrupted records, redelivery and dead-lettering. The benchmark measures buffered log appends with 256-byte values, with the 20 ms sync running in the background.

## Limits

- No publisher confirms, so a producer isn't told when a message is safely on disk.
- One broker only, with no replication or authentication.
- Retry counts reset when the broker restarts.
- Only the `default` direct exchange can be used by clients.
