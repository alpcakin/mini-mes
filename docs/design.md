# Mini MES: design notes

This file holds the scenario, the rules, the scope and the open decisions.

## Scenario
A battery pack assembly line. Product hierarchy: cell → module → pack.

Stations, in order:
1. Cell inspection (the incoming cell lot is scanned)
2. Module assembly (cells → module)
3. Welding
4. Pack assembly (modules → pack)
5. Final test (end-of-line)

## Concepts
- **Work order:** "produce 200 packs" (comes from the ERP, with the recipe/BOM).
- **Product:** a module or a pack with a serial number.
- **Station** and **part lot** (a batch of cells).
- **Event types:** product arrived, operation started, operation finished (cycle time), fault (fault code), part installed (serial number / lot), station stopped / running.

## Rules
- A product goes through the stations in order. An event that breaks the order is rejected (dead-letter).
- A faulty product goes to rework once. After a second fault, it is scrap.
- If the same event arrives twice, it counts once (idempotency with `event_id`).

## Questions the system answers
1. Work order progress (finished / on the line / scrap).
2. Product history: stations, times, durations, and the modules and cell lots inside.
3. Station performance: output, fault rate, average cycle time, OEE.
4. Recall: which packs contain a given cell lot?
5. Live alarm: the fault rate is above the threshold / a station stopped.

## Architecture
Diagram: [architecture.md](architecture.md). Decisions: [adr/](adr/) (the first one: [why Kafka](adr/0001-kafka-for-station-events.md)).

- **MES:** one codebase with modules inside; a few processes if necessary (ingest, processor, api). The MES itself is not split into microservices. That would create consistency problems between services that use the same data, with no benefit.
- **Surrounding systems:** separate processes (`cmd/erp-sim`, `cmd/plc-sim`, `cmd/wms-sim`), each in its own container in Compose. Each one has adjustable failures: delay, error rate, shutdown.

| Connection | Protocol | Main concern |
|---|---|---|
| ERP → MES (work order, recipe) | REST | Idempotent API |
| MES → ERP (production report) | REST + outbox pattern | No report is lost while the ERP is down |
| Stations → MES | MQTT (broker) → ingest → Kafka | Edge gateway, concurrency, backpressure |
| MES → WMS (is the lot approved?) | gRPC | `context` deadline, retry, circuit breaker, cache |

Kafka partition key: `work_order_id` (the events of one work order must be processed in order). Delivery: at-least-once + idempotency; the offset is committed after the database write.

`ingest` confirms an MQTT message only after Kafka has stored the event. It handles one message at a time, which keeps the order but limits the speed. While `ingest` is stopped or Kafka is down, Mosquitto keeps up to 100,000 messages in memory. A restart of Mosquitto loses them.

`processor` saves an event and updates its product in one database transaction. Then it saves its position in Kafka. If the database is down, it waits and tries again. It skips an event that can never be applied and prints its position in Kafka.

Docker Compose is for daily development. Kubernetes comes later, when `ingest`, `processor` and `api` work.

## Data model
Tables are in [internal/store/migrations](../internal/store/migrations/). `processor` creates and updates them when it starts.

- `work_orders`: one row for each order. The first event of an unknown order creates it, with an empty quantity, because the ERP connection does not exist yet.
- `products`: the current station and state (`on_line`, `finished`, `scrap`) of each module or pack.
- `events`: the history. `event_id` is the primary key, so a repeated event counts once.

Not built yet: the station order check, rework and scrap, cell lots, the modules inside a pack, and the dead-letter topic for rejected events.

## Out of scope
User login and permissions, production planning, integration with a real ERP, a separate web interface (Grafana and a simple SSE page are enough).

## Other parts
PostgreSQL (`pgx`, `goose`), Prometheus `/metrics`, Grafana, OpenTelemetry traces, Docker Compose (one command), Kubernetes manifests (smoke test in CI with kind), `go test` + integration tests with testcontainers-go, `-race`, GitHub Actions (tests + golangci-lint), k6 load test, chaos scenarios.

## Open decisions
- MQTT broker: Mosquitto or another one. If Mosquitto stays: must it save its messages to disk?
- Data model: tables for cell lots and for the modules inside a pack.
- Repository and folder structure.
