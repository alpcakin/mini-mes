# Mini MES

A small manufacturing execution system (MES) for a battery pack assembly line, written in Go. An MES follows each product through the factory and records what happens at each station.

**Status:** early development. The first part works: a simulated station sends events over MQTT, and `ingest` receives and checks them. Kafka is the next step.

```text
Works now:  plc-sim → Mosquitto → ingest
Planned:    plc-sim → Mosquitto → ingest → Kafka → processor → PostgreSQL → api
```

## Run it

You need Go 1.23 or later and Docker.

1. Start the MQTT broker:

   ```bash
   docker compose up -d
   ```

2. Start the receiver:

   ```bash
   go run ./cmd/ingest
   ```

3. In a second terminal, start the simulated station:

   ```bash
   go run ./cmd/plc-sim
   ```

`ingest` prints one line for each event:

```text
received: welding finished M-1 (WO-1)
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
