# Architecture

```mermaid
flowchart TD
    plc["plc-sim<br/>imitates the 5 stations"] -->|MQTT| broker["Mosquitto<br/>MQTT broker"]
    broker -->|MQTT| ingest["ingest<br/>moves events to Kafka"]
    ingest --> kafka[("Kafka<br/>station-events")]
    kafka --> processor["processor<br/>checks and applies the rules"]
    processor -->|rejected events| dlq[("Kafka<br/>station-events-dlq")]
    processor -->|"gRPC: is this lot approved?"| wms["wms-sim<br/>imitates the warehouse system"]
    processor --> db[("PostgreSQL<br/>state, history, outbox")]
    processor -->|"REST: production reports (outbox)"| erp["erp-sim<br/>imitates the order system"]
    erp -->|"REST: work orders"| api["api<br/>answers questions"]
    db <--> api
    plc -->|"REST: open work orders"| api
    api -->|SSE| page["Live page<br/>progress and alarms"]

    classDef mes fill:#EEEDFE,stroke:#534AB7,color:#26215C
    classDef sim fill:#E1F5EE,stroke:#0F6E56,color:#04342C
    class ingest,processor,api mes
    class plc,wms,erp sim
```

- Purple: the MES, written in Go.
- Green: simulators of other factory systems, written in Go.
- Other boxes: ready-made tools and the live page.

Not shown: Prometheus and Grafana (metrics from all programs), and Jaeger (OpenTelemetry traces from all programs except `plc-sim`).

Decisions are in [adr/](adr/).
