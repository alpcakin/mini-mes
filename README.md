# Mini MES

A small manufacturing execution system (MES) for a battery pack assembly line, written in Go. An MES follows each product through the factory and records what happens at each station.

**Status:** early development. The first part works: a simulated station sends events over MQTT, `ingest` checks them and stores them in Kafka, and `processor` saves them in PostgreSQL. The station order rule and the `api` are the next steps.

```text
Works now:  plc-sim → Mosquitto → ingest → Kafka → processor → PostgreSQL
Planned:    plc-sim → Mosquitto → ingest → Kafka → processor → PostgreSQL → api
```

## Run it

You need Go 1.26 or later and Docker.

1. Start the MQTT broker, Kafka and PostgreSQL:

   ```bash
   docker compose up -d
   ```

2. Start `ingest`:

   ```bash
   go run ./cmd/ingest
   ```

3. In a second terminal, start `processor`. It also creates the database tables:

   ```bash
   go run ./cmd/processor
   ```

4. In a third terminal, start the simulated station:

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

To see the products in the database:

```bash
docker compose exec postgres psql -U mes -c "SELECT * FROM products ORDER BY updated_at DESC LIMIT 10"
```

## Test it

The database tests start a real PostgreSQL, so Docker must run:

```bash
go test -race ./...
```

Without Docker, use `go test -short -race ./...`. This skips the database tests.

## Documents

- [Architecture](docs/architecture.md): the planned system in one diagram.
- [Design notes](docs/design.md): scenario, rules, scope and open decisions.
- [Decisions](docs/adr/): the reasons for the important choices.

## License

[MIT](LICENSE)
