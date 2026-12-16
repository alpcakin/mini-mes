# Mini MES

A small manufacturing execution system (MES) for a battery pack assembly line, written in Go. An MES follows each product through the factory and records what happens at each station.

**Status:** early development. The first part works: a simulated station sends events over MQTT, and `ingest` checks them and stores them in Kafka. The `processor` is the next step.

```text
Works now:  plc-sim → Mosquitto → ingest → Kafka
Planned:    plc-sim → Mosquitto → ingest → Kafka → processor → PostgreSQL → api
```

## Run it

You need Go 1.26 or later and Docker.

1. Start the MQTT broker and Kafka:

   ```bash
   docker compose up -d
   ```

2. Start `ingest`:

   ```bash
   go run ./cmd/ingest
   ```

3. In a second terminal, start the simulated station:

   ```bash
   go run ./cmd/plc-sim
   ```

`ingest` prints one line for each event that Kafka has stored:

```text
stored: welding finished M-1 (WO-1)
```

To see the events in Kafka (press Ctrl+C to stop):

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic station-events --from-beginning
```

## Test it

```bash
go test -race ./...
```

## Documents

- [Architecture](docs/architecture.md): the planned system in one diagram.
- [Design notes](docs/design.md): scenario, rules, scope and open decisions.
- [Decisions](docs/adr/): the reasons for the important choices.

## License

[MIT](LICENSE)
