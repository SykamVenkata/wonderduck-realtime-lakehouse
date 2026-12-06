"""
MQTT to Kafka bridge.

Subscribes to RoboStream envelopes on MQTT and forwards each message to a Kafka topic,
keyed by device_id so every robot's events stay ordered within a partition.
The same code works against Azure Event Hubs through its Kafka endpoint
(set KAFKA_BOOTSTRAP to <namespace>.servicebus.windows.net:9093 and the SASL settings).
"""

import json
import logging
import os

import paho.mqtt.client as mqtt
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bridge")

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC", "robostream/+/state")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "robot.telemetry.raw")


def build_producer():
    config = {
        "bootstrap_servers": KAFKA_BOOTSTRAP,
        "key_serializer": lambda k: k.encode("utf-8"),
        "value_serializer": lambda v: v,
        "acks": "all",
        "linger_ms": 20,
    }
    # Azure Event Hubs (Kafka endpoint) settings, used only when a connection string is provided
    conn = os.getenv("EVENTHUB_CONNECTION_STRING")
    if conn:
        config.update(
            {
                "security_protocol": "SASL_SSL",
                "sasl_mechanism": "PLAIN",
                "sasl_plain_username": "$ConnectionString",
                "sasl_plain_password": conn,
            }
        )
    return KafkaProducer(**config)


producer = build_producer()
forwarded = 0


def on_connect(client, userdata, flags, reason_code, properties):
    log.info("Connected to MQTT %s:%s (%s), subscribing to %s", MQTT_HOST, MQTT_PORT, reason_code, MQTT_TOPIC)
    client.subscribe(MQTT_TOPIC, qos=1)


def on_message(client, userdata, msg):
    global forwarded
    try:
        device_id = msg.topic.split("/")[1]
    except IndexError:
        device_id = "unknown"
    try:
        json.loads(msg.payload)  # reject non JSON early; bronze keeps everything else as is
    except ValueError:
        log.warning("Dropping non JSON payload from %s", msg.topic)
        return
    producer.send(KAFKA_TOPIC, key=device_id, value=msg.payload)
    forwarded += 1
    if forwarded % 500 == 0:
        log.info("Forwarded %d messages", forwarded)


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="robostream-bridge")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
    client.loop_forever()


if __name__ == "__main__":
    main()
