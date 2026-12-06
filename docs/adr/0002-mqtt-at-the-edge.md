# 0002. MQTT between robot and platform

Date: 2026-12-06
Status: Accepted

## Context
The robot runs on WiFi with an RK3566 board. Its connection drops, and it should not carry a heavy client library. Kafka clients are heavy and expect a stable network; HTTP per frame at 10 Hz is wasteful.

## Decision
The edge publisher sends envelopes over MQTT (QoS 1) to a broker. A bridge forwards them to Kafka locally, or to Azure Event Hubs in the cloud.

## Consequences
* Lightweight client on the robot, built for unreliable networks.
* QoS 1 can deliver duplicates, so the platform must deduplicate (see 0003).
* One extra hop (the bridge) to operate.
