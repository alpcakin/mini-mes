# Mini MES

A small manufacturing execution system (MES) for a battery pack assembly line, written in Go. An MES follows each product through the factory and records what happens at each station.

Simulated stations build modules from cell lots and packs from modules. The MES checks each event against the rules of the line, keeps the history, and answers questions: how far is a work order, what is inside a pack, how well does a station work, and which packs contain a bad cell lot.

```text
plc-sim → Mosquitto (MQTT) → ingest → Kafka → processor → PostgreSQL → api → live page
                                                  │  ├─ gRPC → wms-sim (is the cell lot approved?)
                                                  │  └─ REST → erp-sim (production reports, outbox)
                                                  └─ rejected events → dead-letter topic
erp-sim → REST → api (work orders)
```

Diagram: [docs/architecture.md](docs/architecture.md).

## Run it

You need Docker. One command builds and starts everything:

```bash
docker compose up -d --build
```

Then open:

| Page | Address |
|---|---|
| Live view: alarms, line, work orders, product genealogy, recall | http://localhost:8080 |
| Grafana dashboard | http://localhost:3000 |
| Traces (Jaeger) | http://localhost:16686 |
| Prometheus | http://localhost:9090 |

`erp-sim` sends two work orders (WO-1 with 20 packs, WO-2 with 10 packs). `plc-sim` builds them in real time: the line finishes about one pack every 10 to 15 seconds. To change the line, set these variables before `docker compose up`:

| Variable | Default | Meaning |
|---|---|---|
| `ORDERS` | `WO-1:20:2,WO-2:10:3` | Work orders: ID, packs, modules per pack |
| `SPEED` | `1` | `10` makes the line ten times faster |
| `FAULT_RATE` | `0.03` | Chance of a fault in one operation |
| `BAD_LOT_RATE` | `0.02` | Chance that an operator scans a blocked cell lot |
| `STOP_RATE` | `0.005` | Chance that a station stops after an operation |

To start again with empty data: `docker compose down -v`.

## Ask questions

```bash
curl localhost:8080/api/work-orders
curl "localhost:8080/api/products?kind=pack"      # newest packs
curl localhost:8080/api/products/P-...            # history, modules, cell lots
curl "localhost:8080/api/stations?window=1h"      # output, fault rate, cycle time, OEE
curl "localhost:8080/api/recall?lot=LOT-..."      # packs with this cell lot
curl localhost:8080/api/alarms
curl -X PUT localhost:8080/api/work-orders/WO-3 -d '{"quantity":5,"modules_per_pack":2}'
```

To see the rejected events in the dead-letter topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic station-events-dlq --from-beginning --formatter-property print.headers=true
```

## Break it

The simulators of the other systems can be made slow or unreliable while they run:

```bash
curl -X PUT localhost:8081/faults -d '{"error_rate":0.5}'   # order system
curl -X PUT localhost:9104/faults -d '{"delay":"2s"}'       # warehouse system
```

[scripts/chaos.sh](scripts/chaos.sh) runs a complete scenario. It breaks one part, repairs it, and checks that no event and no report was lost:

```bash
./scripts/chaos.sh erp-down
```

Other scenarios: `erp-flaky`, `wms-down`, `wms-slow`, `processor-crash`, `kafka-restart`, `mosquitto-restart`, `db-restart`.

## Load test

With the system running, [load/api.js](load/api.js) sends up to 50 parallel users to the API with [k6](https://k6.io):

```bash
docker run --rm -i --network host grafana/k6:2.4.0 run - <load/api.js
```

## Develop

You need Go 1.26 or later. To run a program outside Docker, start the other parts in Compose and stop the container of that program, for example:

```bash
docker compose up -d && docker compose stop processor
go run ./cmd/processor
```

Check the code. The database tests start PostgreSQL in Docker; `-short` skips them:

```bash
go vet ./... && go test -race ./...
```

After a change to [proto/wms/v1/wms.proto](proto/wms/v1/wms.proto), generate the Go code again:

```bash
go run github.com/bufbuild/buf/cmd/buf@v1.76.0 generate
```

## Kubernetes

The manifests are in [deploy/k8s](deploy/k8s). [scripts/kind-smoke.sh](scripts/kind-smoke.sh) creates a local cluster with kind, loads the images, applies the manifests and waits until a work order is done. CI runs the same script.

```bash
./scripts/kind-smoke.sh
```

## Documents

- [Architecture](docs/architecture.md): the system in one diagram.
- [Design notes](docs/design.md): scenario, rules, event format, data model and tests.
- [Decisions](docs/adr/): the reasons for the important choices.

## License

[MIT](LICENSE)
