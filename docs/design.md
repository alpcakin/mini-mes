# Mini MES: design notes

This file holds the scenario, the rules, the scope and the decisions.

## Scenario
A battery pack assembly line. Product hierarchy: cell → module → pack.

Stations, in order:
1. Cell inspection (the incoming cell lot is scanned)
2. Module assembly (cells → module)
3. Welding
4. Pack assembly (modules → pack)
5. Final test (end-of-line)

A module goes through stations 1 to 3. A pack goes through stations 4 and 5. The first station of a product tells its kind.

## Concepts
- **Work order:** "produce 20 packs, with 2 modules in each pack". It comes from the order system (ERP) with the recipe.
- **Product:** a module or a pack with a serial number.
- **Station** and **cell lot** (a batch of cells).
- **Events:** see [Event format](#event-format).

## Rules
The rules are in [internal/line](../internal/line/line.go). They do not use the database ([ADR 5](adr/0005-line-rules-without-database.md)).

- A product goes through the stations of its route in order. Each operation is `started`, then `finished` or `fault`.
- An event that breaks a rule is rejected. It goes to the dead-letter topic `station-events-dlq` ([ADR 2](adr/0002-dead-letter-topic.md)).
- The first fault of a product sends it to rework: the same station again. The second fault makes it scrap.
- A module gets exactly one cell lot at cell inspection. The WMS must approve the lot ([ADR 4](adr/0004-wms-check-holds-events.md)).
- A pack gets exactly the number of modules that the recipe gives, at pack assembly. Each module must be finished, of the same work order, and not in another pack.
- An event of an unknown work order is rejected.
- If the same event arrives twice, it counts once (idempotency with `event_id`).

## Event format
Stations publish JSON to the MQTT topic `factory/line1/<station>/events`.

| Field | Used by | Meaning |
|---|---|---|
| `event_id` | all | Unique ID. A repeated ID counts once. |
| `type` | all | See the list below. |
| `station` | all | One of the five stations. |
| `occurred_at` | all | Time at the station (RFC 3339). |
| `work_order_id`, `serial` | product events | The work order and the product. |
| `cycle_ms` | `finished` | Duration of the operation. |
| `fault_code` | `fault` | What went wrong. |
| `lot` | `part_installed` at cell inspection | The cell lot that goes into the module. |
| `part_serial` | `part_installed` at pack assembly | The module that goes into the pack. |

Product event types: `started`, `finished`, `fault`, `part_installed`.
Station event types: `station_stopped`, `station_running`. They have no work order and no product.

The Kafka key is the work order ID, so the events of one work order stay in order. Station events use the key `station:<name>`.

## Questions the system answers
All answers come from `api` (port 8080).

| Question | Endpoint |
|---|---|
| Work order progress (finished / on the line / rework / scrap) | `GET /api/work-orders`, `GET /api/work-orders/{id}` |
| Newest products | `GET /api/products?kind=pack&limit=20` |
| Product history: stations, times, durations, modules and cell lots | `GET /api/products/{serial}` |
| Station performance: output, fault rate, average cycle time, OEE | `GET /api/stations?window=1h` |
| Recall: which packs contain a cell lot? | `GET /api/recall?lot=...` |
| Live alarms: a station stopped, a fault rate above the limit | `GET /api/alarms`, `GET /api/live` (SSE) |

The ERP sends work orders with `PUT /api/work-orders/{id}` and the body `{"quantity": 20, "modules_per_pack": 2}`. The same request twice changes nothing. A different body for a known ID gives `409 Conflict`.

**OEE** (overall equipment effectiveness) = availability × performance × quality:
- availability: the part of the window in which the station was not stopped,
- performance: ideal cycle time × operations ÷ running time,
- quality: finished operations ÷ all operations.

The window is the planned time. So OEE is low when the line has no work, for example when all orders are done.

## Live page
`api` serves one page at `/`. It has no build step and loads nothing from the internet, because plant networks are often closed.

- **Style:** ISA-101 "high-performance HMI". The normal state is grey. Color shows only an abnormal state: red for a stopped station, an alarm or scrap; amber for a warning or rework. So an operator sees a problem at once.
- **Alarms:** stopped stations first (priority 1), then high fault rates (priority 2). The page keeps the time when it first saw each alarm.
- **Stale data:** if no update arrives for 6 seconds, the page turns grey and shows a warning. An operator must not act on old numbers.
- **Traceability:** a pack shows its modules and the cell lot of each module. A cell lot shows every module and pack that contains it, with a CSV export for a recall. Links use the URL fragment (`#p/P-…`, `#lot/LOT-…`), so a link can be sent to a colleague.
- **Load:** all open pages share one snapshot. The database load does not grow with the number of screens.

## Architecture
Diagram: [architecture.md](architecture.md). Decisions: [adr/](adr/).

- **MES:** one codebase with modules inside, and three processes: `ingest`, `processor`, `api`. The MES itself is not split into microservices. That would create consistency problems between services that use the same data, with no benefit.
- **Surrounding systems:** separate processes (`cmd/erp-sim`, `cmd/plc-sim`, `cmd/wms-sim`), each in its own container in Compose. `erp-sim` and `wms-sim` have adjustable failures: delay and error rate, through `PUT /faults` while they run. Shutdown is `docker compose stop`.

| Connection | Protocol | Main concern |
|---|---|---|
| ERP → MES (work order, recipe) | REST | Idempotent API |
| MES → ERP (production report) | REST + outbox pattern | No report is lost while the ERP is down ([ADR 3](adr/0003-outbox-for-production-reports.md)) |
| Stations → MES | MQTT (broker) → ingest → Kafka | Edge gateway, order, backpressure |
| MES → WMS (is the lot approved?) | gRPC | `context` deadline, retry, circuit breaker, cache ([ADR 4](adr/0004-wms-check-holds-events.md)) |

Delivery: at-least-once + idempotency; the Kafka offset is committed after the database write.

`ingest` confirms an MQTT message only after Kafka has stored the event. It handles one message at a time, which keeps the order but limits the speed. While `ingest` is stopped or Kafka is down, Mosquitto keeps up to 100,000 messages and saves them to disk ([ADR 6](adr/0006-mosquitto-persistence.md)).

`processor` checks an event, saves it and updates its product in one database transaction. Then it saves its position in Kafka. If the database or the WMS is down, it waits and tries again. It sends an event that can never be applied to the dead-letter topic. Up to three processors can run: one for each Kafka partition. If a processor crashes, Kafka gives its partitions to another processor after a session timeout of 10 seconds.

## Data model
Tables are in [internal/store/migrations](../internal/store/migrations/). `processor` and `api` create and update them when they start.

- `work_orders`: one row for each order, with the quantity and the recipe.
- `products`: the current state of each module or pack: kind, station, phase (`started`, `done`), state (`on_line`, `rework`, `finished`, `scrap`), faults, cell lot, number of modules.
- `pack_modules`: the modules inside each pack. A module can be in one pack only.
- `events`: the history. `event_id` is the primary key, so a repeated event counts once.
- `stations`: the newest state of each station (running or stopped).
- `outbox`: production reports that wait for the ERP.

## Observability
- **Metrics:** each program serves `/metrics` for Prometheus. `api` also reads the production figures (progress, OEE, fault rate, alarms) from the database when Prometheus asks. Grafana shows the dashboard "Mini MES". Prometheus has alert rules in [deploy/prometheus/alerts.yml](../deploy/prometheus/alerts.yml).
- **Traces:** OpenTelemetry. The trace context goes in the Kafka record headers, so one trace follows an event from `ingest` through `processor` to the WMS. Jaeger shows the traces.
- **Health:** each program serves `/livez` and `/healthz`. `/livez` answers while the process runs: Kubernetes uses it for the liveness probe, because a restart does not repair a database or a broker that is down. `/healthz` also checks the dependencies: Kubernetes uses it for the readiness probe.
- **Start order:** Kubernetes has no start order. So a program does not stop when its database or broker is not ready yet: it tries again, with a wait that grows up to 10 seconds. The startup probe gives it 5 minutes.

## Tests
- Unit tests: rules, OEE, circuit breaker, WMS client, API handlers, simulators.
- Integration tests with testcontainers-go: the store against a real PostgreSQL.
- The simulator test sends all simulated events through the line rules.
- [scripts/chaos.sh](../scripts/chaos.sh): breaks one part of the running system and checks that no data was lost.
- [load/api.js](../load/api.js): k6 load test for the API.
- [scripts/kind-smoke.sh](../scripts/kind-smoke.sh): starts everything in a local Kubernetes cluster and waits for a finished work order. CI runs it.

## Out of scope
User login and permissions, production planning, integration with a real ERP, a separate web application (Grafana and the live page are enough), high availability of Kafka, PostgreSQL and Mosquitto.

## Folder structure
- `cmd/`: one folder for each program.
- `internal/`: the packages. `line` (rules), `store` (database), `api`, `wms` (gRPC client and server), `erp`, `plc` (station simulation), `breaker`, `obs` (metrics, health, traces), `kafkatrace`, `sim`, `event`.
- `proto/`: the gRPC contract. The generated code is in `internal/wms/wmspb`.
- `deploy/`: settings for Mosquitto, Kafka, Prometheus, Grafana and Kubernetes.

## Possible next steps
- Replay: read old events again into an empty database (Kafka keeps them, see [ADR 1](adr/0001-kafka-for-station-events.md)).
- A tool to send events from the dead-letter topic back to the main topic.
- An MQTT load generator for the ingest path.
