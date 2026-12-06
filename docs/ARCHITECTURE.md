# Architecture

Described with the C4 model: each level zooms in one step.

## Level 1: System context

```mermaid
flowchart LR
    Robot["WonderDuck robot<br/>(robotd runtime)"] -->|robot.state frames| RS["RoboStream<br/>realtime data platform"]
    RS -->|live tiles and charts| Viewer["Dashboard viewer"]
    RS -->|fall and health alerts| Phone["Owner's phone"]
    Analyst["Data engineer / analyst"] -->|SQL on Gold tables| RS
```

## Level 2: Containers (local stack)

```mermaid
flowchart LR
    subgraph Edge
        SRC["robotctl monitor --json<br/>or simulator"] --> EP["edge_publisher.py<br/>envelope, seq, spool"]
    end
    EP -->|MQTT QoS 1<br/>robostream/{device}/state| MQ[Mosquitto]
    MQ --> BR["bridge<br/>mqtt_to_kafka.py"]
    BR -->|key = device_id| KF[("Kafka<br/>robot.telemetry.raw")]
    KF --> SP["Spark Structured Streaming<br/>telemetry_stream.py + normalize.py"]
    SP --> DL[("Delta Lake<br/>bronze / silver / gold")]
```

## Level 2: Containers (Azure target, Phase 2)

```mermaid
flowchart LR
    EP[Edge publisher] -->|MQTT or AMQP| EH[(Azure Event Hubs<br/>Kafka endpoint)]
    EH --> DBX["Azure Databricks<br/>streaming job (Asset Bundle)"]
    DBX --> UC[("ADLS Gen2 + Unity Catalog<br/>bronze / silver / gold")]
    UC --> FAB["Microsoft Fabric<br/>Eventhouse, realtime dashboard, Activator"]
    KV[Key Vault] -.secrets.-> DBX
    TF[Terraform] -.provisions.-> EH & DBX & UC & KV
```

## Level 3: Components of the streaming job

| Component | File | Responsibility |
|---|---|---|
| Kafka source | `telemetry_stream.py` | read envelopes, add Kafka metadata |
| Bronze writer | `telemetry_stream.py` | land every message unchanged |
| Envelope parser | `normalize.py: parse_envelopes` | typed envelope columns, event time |
| Robot state normalizer | `normalize.py: to_robot_state` | native frame to canonical columns, quality flags |
| Servo normalizer | `normalize.py: to_servo_readings` | one row per joint per frame |
| Deduplication | `telemetry_stream.py` | `(device_id, robot_t_ns)` within a 2 minute watermark |
| Health aggregator | `telemetry_stream.py` | 1 minute windows per device |
| Alert aggregator | `telemetry_stream.py` | one row per device, alert type and minute |

## Key properties

| Property | How it is achieved |
|---|---|
| No data loss at the edge | QoS 1 plus on-disk spool replayed in order |
| No data loss in the platform | Bronze stores everything; Kafka offsets in checkpoints |
| Exactly once into Delta | Structured Streaming checkpoints with idempotent Delta sinks |
| Ordering per robot | Kafka key = device_id |
| Late data | 2 minute event time watermark on `captured_at` |
| Format changes | absorbed in `normalize.py` only |

Decisions behind these choices are recorded in [adr/](adr/).
