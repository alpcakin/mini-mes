# 6. Mosquitto saves kept messages to disk

- Status: accepted
- Date: 2026-12-18

## Context

`ingest` uses a persistent MQTT session. While `ingest` is stopped or Kafka is down, Mosquitto keeps the station events for it, up to 100,000 messages. Without persistence, Mosquitto keeps them in memory only, and a restart of Mosquitto loses them.

## Decision

We keep Mosquitto and turn on its persistence. It writes its state to a volume every 30 seconds and when it stops normally.

## Consequences

- A normal restart of Mosquitto does not lose kept messages.
- A crash of Mosquitto can lose the messages of the last 30 seconds. A shorter interval costs more disk writes. For more safety, a broker with a replicated log (for example EMQX or HiveMQ in a cluster) is necessary.
