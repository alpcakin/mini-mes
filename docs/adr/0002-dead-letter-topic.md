# 2. Send rejected events to a dead-letter topic

- Status: accepted
- Date: 2026-12-18

## Context

The processor rejects an event that breaks a rule of the line, for example an event that skips a station. Before this decision, the processor only wrote the rejected event to its log. A log line is easy to lose, and an operator cannot send the event again after a fix.

## Decision

The processor writes each rejected event to the Kafka topic `station-events-dlq` (a dead-letter topic: a place for messages that cannot be processed). The record keeps the original key and value. Headers tell the reason and the place of the original record: `error`, `source-topic`, `source-partition` and `source-offset`.

The processor commits the position of the original record only after Kafka has stored the dead-letter record. If Kafka does not accept it, the processor tries again.

## Consequences

- No rejected event is lost, and the reason stays with the event.
- An operator can read the topic, correct the cause and publish the event again to `station-events`.
- A crash after the dead-letter write but before the commit writes the same record twice. The dead-letter topic has at-least-once delivery, the same as the main topic.
- Prometheus counts the rejected events (`mes_processor_events_total{result="rejected"}`) and raises an alert when there are many.
