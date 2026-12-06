"""
RoboStream edge publisher.

Reads robot.state lines on stdin (from `robotctl monitor --json` on the robot, or from
the simulator), wraps each frame in a RoboStream envelope and publishes it to MQTT.

Envelope v1:
    {
      "envelope_version": "1",
      "device_id":   "duck-01",
      "seq":         1234,                      # per process, gap = lost on the edge
      "captured_at": "2026-12-21T18:04:05.123Z",  # wall clock when the line was read
      "source":      "robotd.monitor",
      "payload":     { ...the native JSON-RPC frame, untouched... }
    }

Store and forward: if the broker is unreachable, envelopes are appended to a local
spool file and replayed in order once the connection is back, so a WiFi drop never
loses data. Replayed events arrive late, which the pipeline flags and handles.

Lines that are not valid JSON are still forwarded (payload_raw) so Bronze can keep them.
"""

import argparse
import json
import os
import sys
import threading
import time
from datetime import datetime, timezone

ENVELOPE_VERSION = "1"


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_envelope(line, device_id, seq, source="robotd.monitor", captured_at=None):
    """Wrap one raw line. Invalid JSON is kept as payload_raw instead of being dropped."""
    env = {
        "envelope_version": ENVELOPE_VERSION,
        "device_id": device_id,
        "seq": seq,
        "captured_at": captured_at or utc_now(),
        "source": source,
    }
    try:
        env["payload"] = json.loads(line)
    except ValueError:
        env["payload_raw"] = line
    return env


class StdoutSink:
    def publish(self, env):
        sys.stdout.write(json.dumps(env, separators=(",", ":")) + "\n")
        sys.stdout.flush()

    def close(self):
        pass


class MqttSink:
    """MQTT publisher with an on-disk spool for store and forward."""

    def __init__(self, host, port, topic, spool_path):
        import paho.mqtt.client as mqtt  # imported lazily so tests and stdout mode need no packages

        self.topic = topic
        self.spool_path = spool_path
        self.connected = threading.Event()
        self.lock = threading.Lock()
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"edge-{os.getpid()}")
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.reconnect_delay_set(min_delay=1, max_delay=30)
        self.client.connect_async(host, port, keepalive=30)
        self.client.loop_start()

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if not reason_code.is_failure:
            self.connected.set()
            log(f"connected to broker, replaying spool if any")
            self._flush_spool()

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        self.connected.clear()
        log(f"broker disconnected ({reason_code}), spooling to {self.spool_path}")

    def _flush_spool(self):
        with self.lock:
            if not os.path.exists(self.spool_path):
                return
            with open(self.spool_path, encoding="utf-8") as f:
                pending = f.readlines()
            os.remove(self.spool_path)
        for line in pending:
            self.client.publish(self.topic, line.strip(), qos=1)
        log(f"replayed {len(pending)} spooled envelopes")

    def publish(self, env):
        data = json.dumps(env, separators=(",", ":"))
        if self.connected.is_set():
            info = self.client.publish(self.topic, data, qos=1)
            if info.rc == 0:
                return
        with self.lock, open(self.spool_path, "a", encoding="utf-8") as f:
            f.write(data + "\n")

    def close(self):
        time.sleep(0.5)
        self.client.loop_stop()
        self.client.disconnect()


def log(msg):
    sys.stderr.write(f"[edge] {msg}\n")
    sys.stderr.flush()


def main():
    p = argparse.ArgumentParser(description="RoboStream edge publisher")
    p.add_argument("--device-id", default=os.getenv("DEVICE_ID", "duck-01"))
    p.add_argument("--sink", choices=["stdout", "mqtt"], default=os.getenv("EDGE_SINK", "stdout"))
    p.add_argument("--mqtt-host", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--mqtt-port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    p.add_argument("--topic-prefix", default=os.getenv("MQTT_TOPIC_PREFIX", "robostream"))
    p.add_argument("--spool", default=os.getenv("EDGE_SPOOL", "/tmp/robostream-spool.jsonl"))
    p.add_argument("--source", default=os.getenv("EDGE_SOURCE", "robotd.monitor"))
    args = p.parse_args()

    if args.sink == "mqtt":
        topic = f"{args.topic_prefix}/{args.device_id}/state"
        sink = MqttSink(args.mqtt_host, args.mqtt_port, topic, args.spool)
    else:
        sink = StdoutSink()

    seq = 0
    try:
        for raw in sys.stdin:
            raw = raw.strip()
            if not raw:
                continue
            seq += 1
            sink.publish(make_envelope(raw, args.device_id, seq, source=args.source))
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()


if __name__ == "__main__":
    main()
