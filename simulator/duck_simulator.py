"""
RoboStream telemetry simulator.

Generates realistic telemetry for a 15 servo bipedal robot (WonderDuck class)
so the streaming pipeline can be built and tested before the real robot arrives.
When the robot is live, replace this producer with the on-robot publisher; the
event schema stays the same.

Sinks:
  stdout  print JSON lines (default, no dependencies)
  mqtt    publish to an MQTT broker (needs paho-mqtt)
"""

import argparse
import json
import math
import os
import random
import sys
import time
import uuid
from datetime import datetime, timezone

SERVO_COUNT = 15
SCHEMA_VERSION = "1.0"

# Joint layout: 6 per leg (hip yaw, hip roll, hip pitch, knee, ankle pitch, ankle roll), 3 head/neck
JOINTS = [
    "l_hip_yaw", "l_hip_roll", "l_hip_pitch", "l_knee", "l_ankle_pitch", "l_ankle_roll",
    "r_hip_yaw", "r_hip_roll", "r_hip_pitch", "r_knee", "r_ankle_pitch", "r_ankle_roll",
    "neck_pitch", "neck_yaw", "beak",
]

STATES = ["idle", "walking", "turning", "sitting", "fallen", "recovering"]

# Probability of moving from one state to another on each tick
TRANSITIONS = {
    "idle":       {"idle": 0.95, "walking": 0.03, "turning": 0.01, "sitting": 0.01},
    "walking":    {"walking": 0.97, "idle": 0.015, "turning": 0.01, "fallen": 0.005},
    "turning":    {"turning": 0.90, "walking": 0.07, "idle": 0.02, "fallen": 0.01},
    "sitting":    {"sitting": 0.97, "idle": 0.03},
    "fallen":     {"fallen": 0.80, "recovering": 0.20},
    "recovering": {"recovering": 0.85, "idle": 0.15},
}


def utc_now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class DuckSimulator:
    def __init__(self, device_id, seed=None, fault_rate=0.002):
        self.device_id = device_id
        self.rng = random.Random(seed)
        self.state = "idle"
        self.t = 0.0
        self.seq = 0
        self.battery_pct = 100.0
        self.servo_temp = [32.0 + self.rng.uniform(-1, 1) for _ in range(SERVO_COUNT)]
        self.fault_rate = fault_rate
        # One worn servo heats up faster, so overheat alerts appear during long walks
        self.wear = [1.0] * SERVO_COUNT
        self.wear[JOINTS.index("l_knee")] = 3.5
        self.session_id = str(uuid.uuid4())

    def _next_state(self):
        options = TRANSITIONS[self.state]
        r = self.rng.random()
        cumulative = 0.0
        for state, p in options.items():
            cumulative += p
            if r <= cumulative:
                return state
        return self.state

    def _gait_angle(self, joint_idx):
        """Joint angle in degrees for the current state."""
        phase = self.t * 2 * math.pi * 1.5  # 1.5 Hz step cycle
        side = 0 if joint_idx < 6 else math.pi  # legs move in anti phase
        if self.state in ("walking", "turning") and joint_idx < 12:
            amplitude = [3, 4, 25, 35, 20, 4][joint_idx % 6]
            angle = amplitude * math.sin(phase + side)
            if self.state == "turning" and joint_idx % 6 == 0:
                angle += 10
            return angle
        if self.state == "sitting" and joint_idx < 12:
            return [0, 0, -60, 90, -30, 0][joint_idx % 6]
        if self.state == "fallen":
            return self.rng.uniform(-90, 90)
        if joint_idx >= 12:  # head looks around a little
            return 15 * math.sin(self.t * 0.5 + joint_idx)
        return 0.0

    def _imu(self):
        if self.state == "fallen":
            roll = self.rng.choice([-1, 1]) * self.rng.uniform(60, 90)
            pitch = self.rng.uniform(-30, 30)
            accel_z = self.rng.uniform(-2, 2)
        else:
            sway = 4 if self.state in ("walking", "turning") else 0.5
            roll = sway * math.sin(self.t * 2 * math.pi * 1.5) + self.rng.gauss(0, 0.3)
            pitch = self.rng.gauss(2 if self.state == "walking" else 0, 0.4)
            accel_z = 9.81 + self.rng.gauss(0, 0.15)
        yaw_rate = 25.0 if self.state == "turning" else self.rng.gauss(0, 0.5)
        return {
            "roll_deg": round(roll, 2),
            "pitch_deg": round(pitch, 2),
            "yaw_rate_dps": round(yaw_rate, 2),
            "accel_x": round(self.rng.gauss(0.3 if self.state == "walking" else 0, 0.1), 3),
            "accel_y": round(self.rng.gauss(0, 0.1), 3),
            "accel_z": round(accel_z, 3),
        }

    def tick(self, dt):
        self.t += dt
        self.seq += 1
        self.state = self._next_state()

        moving = self.state in ("walking", "turning", "recovering")
        drain = 0.004 if moving else 0.001
        self.battery_pct = max(0.0, self.battery_pct - drain * dt * 10)
        voltage = 6.6 + 1.8 * (self.battery_pct / 100.0)  # 2S LiPo, about 6.6V empty to 8.4V full

        servos = []
        for i, name in enumerate(JOINTS):
            load = abs(self._gait_angle(i)) / 90.0 * (0.8 if moving else 0.2)
            load = min(1.0, max(0.0, load + self.rng.gauss(0, 0.03)))
            # Temperature rises with load and cools toward ambient
            self.servo_temp[i] += (load * 0.15 * self.wear[i] - (self.servo_temp[i] - 30.0) * 0.002) * dt * 10
            servos.append({
                "id": i + 1,
                "joint": name,
                "angle_deg": round(self._gait_angle(i) + self.rng.gauss(0, 0.2), 2),
                "load_pct": round(load * 100, 1),
                "temp_c": round(self.servo_temp[i], 1),
            })

        event = {
            "schema_version": SCHEMA_VERSION,
            "event_id": str(uuid.uuid4()),
            "device_id": self.device_id,
            "session_id": self.session_id,
            "seq": self.seq,
            "event_ts": utc_now_iso(),
            "state": self.state,
            "battery": {"pct": round(self.battery_pct, 2), "voltage_v": round(voltage, 3)},
            "imu": self._imu(),
            "servos": servos,
        }

        # Inject realistic data quality problems so the pipeline has something to handle
        r = self.rng.random()
        if r < self.fault_rate:
            event["imu"]["roll_deg"] = None  # sensor dropout
        elif r < self.fault_rate * 2:
            event["servos"][self.rng.randrange(SERVO_COUNT)]["temp_c"] = 999.0  # bad reading
        elif r < self.fault_rate * 3:
            # late arriving event: timestamp from up to 30 seconds ago
            late = datetime.now(timezone.utc).timestamp() - self.rng.uniform(5, 30)
            event["event_ts"] = datetime.fromtimestamp(late, timezone.utc).isoformat(timespec="milliseconds")
        return event


def make_sink(args):
    if args.sink == "stdout":
        def send(event):
            sys.stdout.write(json.dumps(event) + "\n")
            sys.stdout.flush()
        return send, lambda: None

    if args.sink == "mqtt":
        import paho.mqtt.client as mqtt  # imported here so stdout mode needs no packages
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"sim-{args.device_id}")
        client.connect(args.mqtt_host, args.mqtt_port, keepalive=30)
        client.loop_start()
        topic = f"{args.topic_prefix}/{args.device_id}/telemetry"

        def send(event):
            client.publish(topic, json.dumps(event), qos=1)

        def close():
            client.loop_stop()
            client.disconnect()
        return send, close

    raise ValueError(f"Unknown sink {args.sink}")


def main():
    p = argparse.ArgumentParser(description="RoboStream telemetry simulator")
    p.add_argument("--sink", choices=["stdout", "mqtt"], default=os.getenv("SIM_SINK", "stdout"))
    p.add_argument("--device-id", default=os.getenv("DEVICE_ID", "duck-01"))
    p.add_argument("--hz", type=float, default=float(os.getenv("SIM_HZ", "10")), help="events per second")
    p.add_argument("--count", type=int, default=int(os.getenv("SIM_COUNT", "0")), help="0 means run forever")
    p.add_argument("--seed", type=int, default=None)
    p.add_argument("--fault-rate", type=float, default=float(os.getenv("SIM_FAULT_RATE", "0.002")))
    p.add_argument("--mqtt-host", default=os.getenv("MQTT_HOST", "localhost"))
    p.add_argument("--mqtt-port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    p.add_argument("--topic-prefix", default=os.getenv("MQTT_TOPIC_PREFIX", "robostream"))
    args = p.parse_args()

    sim = DuckSimulator(args.device_id, seed=args.seed, fault_rate=args.fault_rate)
    send, close = make_sink(args)
    dt = 1.0 / args.hz
    sent = 0
    try:
        while args.count == 0 or sent < args.count:
            send(sim.tick(dt))
            sent += 1
            time.sleep(dt)
    except KeyboardInterrupt:
        pass
    finally:
        close()


if __name__ == "__main__":
    main()
