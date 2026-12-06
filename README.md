# RoboStream: Realtime Robot Telemetry Lakehouse

A realtime data platform that streams live telemetry from a walking robot (15 servos, IMU, battery) into a medallion lakehouse, with data quality checks, fall detection and servo health monitoring.

The pipeline runs locally with Docker and is built to move to Azure (Event Hubs, Databricks, Microsoft Fabric) with config changes only.

## Architecture

```mermaid
flowchart LR
    R[Robot or simulator<br/>10 events/sec] -->|MQTT| M[Mosquitto]
    M --> B[MQTT to Kafka bridge]
    B -->|key = device_id| K[(Kafka<br/>robot.telemetry.raw)]
    K --> S[Spark Structured Streaming]
    S --> BR[(Bronze<br/>raw events)]
    S --> SI[(Silver<br/>typed, deduped,<br/>quality flagged)]
    S --> SV[(Silver<br/>servo readings)]
    S --> G1[(Gold<br/>1 min device health)]
    S --> G2[(Gold<br/>fall and overheat alerts)]
```

| Layer | Table | What it holds |
|---|---|---|
| Bronze | `bronze/telemetry` | Every message exactly as received, plus Kafka partition, offset and ingest time |
| Silver | `silver/telemetry_events` | Parsed and typed events, deduplicated by `event_id`, with a `dq_issues` array and `is_valid` flag |
| Silver | `silver/servo_readings` | One row per servo per event, out of range readings removed |
| Gold | `gold/device_health_1m` | 1 minute windows: event count, average tilt, max servo temperature, battery, walking and fallen counts |
| Gold | `gold/alerts` | `FALL_DETECTED` (roll beyond 45°) and `SERVO_OVERHEAT` (above 70 °C) |

## Event schema

```json
{
  "schema_version": "1.0",
  "event_id": "3f6c...",
  "device_id": "duck-01",
  "session_id": "a91e...",
  "seq": 1842,
  "event_ts": "2026-12-06T08:15:30.120+00:00",
  "state": "walking",
  "battery": {"pct": 87.4, "voltage_v": 8.17},
  "imu": {"roll_deg": 3.1, "pitch_deg": 2.2, "yaw_rate_dps": 0.4, "accel_x": 0.31, "accel_y": -0.02, "accel_z": 9.79},
  "servos": [{"id": 1, "joint": "l_hip_yaw", "angle_deg": 2.4, "load_pct": 21.5, "temp_c": 38.2}]
}
```

## Data quality handling

The simulator injects the same problems real hardware produces, and the pipeline handles each one:

| Problem | How it is handled |
|---|---|
| IMU dropout (null roll) | Flagged `imu_dropout`, kept in Silver, excluded from Gold |
| Impossible sensor value (999 °C) | Flagged `servo_temp_out_of_range`, removed from servo readings |
| Late arriving events | Flagged `late_arrival`, handled by a 1 minute event time watermark |
| Duplicate delivery (MQTT QoS 1 retries) | Deduplicated on `event_id` within the watermark |
| Malformed payloads | Always landed in Bronze, so nothing is lost and it can be replayed |

## Quickstart

Requirements: Docker Desktop.

```bash
docker compose up -d --build
```

This starts the simulator, Mosquitto, the bridge, Kafka and the Spark streaming job. The first start downloads the Spark packages, so give it a minute or two.

Check what has landed in the lake:

```bash
docker compose run --rm inspect
```

Watch the raw stream:

```bash
docker compose logs -f bridge
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic robot.telemetry.raw --max-messages 3
```

Run the simulator on its own, without Docker:

```bash
python simulator/duck_simulator.py --count 5
```

Stop everything:

```bash
docker compose down
```

## Project layout

```
simulator/   telemetry generator (stdout or MQTT)
bridge/      MQTT to Kafka / Azure Event Hubs forwarder
streaming/   Spark Structured Streaming job and lake inspection tool
config/      Mosquitto broker config
```

## Roadmap

- [x] Phase 1: local streaming pipeline with simulated telemetry
- [ ] Phase 2: Azure Event Hubs ingestion and Databricks (Delta Live Tables, Unity Catalog)
- [ ] Phase 3: realtime dashboard in Microsoft Fabric Real-Time Intelligence
- [ ] Phase 4: live robot connected end to end
- [ ] Phase 5: anomaly detection on servo health and gait

## License

MIT
