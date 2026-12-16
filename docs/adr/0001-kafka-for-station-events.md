# 1. Use Kafka for station events

- Status: accepted
- Date: 2026-12-16

## Context

Stations publish events (for example "welding finished, module M-17") over MQTT. The MES must not lose these events when the processor is down, and it must process the events of one work order in order.

RabbitMQ could do this with fewer parts. It can accept MQTT through a plugin, so the stations could connect to it directly and the `ingest` process would not be needed.

## Decision

Stations publish to an MQTT broker. The `ingest` process reads from the broker and writes to Kafka. The `processor` process reads from Kafka.

## Why

- Kafka keeps events after they are processed, for a retention time that we set. If the processor has a bug, we can fix it and read the old events again.
- Kafka keeps the order of events inside a partition.
- Many factory devices speak MQTT but not Kafka, so a bridge between the two is a realistic design.

## Consequences

- There are two more parts to run and understand: Kafka and `ingest`.
- Kafka can deliver an event more than once. The processor must ignore an `event_id` that it has already handled.
- To read old events again, we also need a way to rebuild the stored results. The duplicate check alone would skip those events.

## Alternatives

- **RabbitMQ with classic queues:** simpler, and enough for the size of this project. Rejected because a message is removed after it is acknowledged, so it cannot be read again.
- **RabbitMQ streams:** can read old messages again. Rejected because a retained event log is the main use of Kafka, but an addition to RabbitMQ.
- **Stations write directly to Kafka:** no bridge is needed. Rejected because it does not match how most factory devices connect.
