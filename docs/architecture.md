# Architecture

```mermaid
flowchart TD
    plc["plc-sim<br/>imitates the 5 stations"] -->|MQTT| broker["MQTT broker"]
    broker -->|MQTT| ingest["ingest<br/>moves events to Kafka"]
    ingest --> kafka[("Kafka<br/>stores events in order")]
    kafka --> processor["processor<br/>checks and applies the rules"]
    processor -->|"gRPC: is this lot approved?"| wms["wms-sim<br/>imitates the warehouse system"]
    processor --> db[("PostgreSQL<br/>current state and history")]
    db <--> api["api<br/>answers questions"]
    erp["erp-sim<br/>imitates the order system"] <-->|"REST: work orders, production reports"| api
    api -->|SSE| page["Live page<br/>progress and alarms"]

    classDef mes fill:#EEEDFE,stroke:#534AB7,color:#26215C
    classDef sim fill:#E1F5EE,stroke:#0F6E56,color:#04342C
    class ingest,processor,api mes
    class plc,wms,erp sim
```

- Purple: the MES, written in Go.
- Green: simulators of other factory systems, written in Go.
- Other boxes: ready-made tools and the live page.

Not shown: Prometheus, Grafana and OpenTelemetry.

Still open: which process sends the production reports to the ERP. The diagram shows `api` for now.

Decisions are in [adr/](adr/).
