"""Contract tests: simulator output must match the WonderDuck robot.state format."""

import json
import math
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "simulator"))

from duck_simulator import JOINT_NAMES, WonderDuckSim, quat_from_euler  # noqa: E402

REQUIRED_PARAMS = {
    "t",
    "t_ns",
    "move",
    "head",
    "policy",
    "safety",
    "loop",
    "joints",
    "targets",
    "velocities",
    "currents_ma",
    "servo_status",
    "odom",
    "imu",
}
SERVO_FIELDS = {"raw", "load_percent", "voltage", "temperature", "packet_status", "register_status", "moving"}


def frames(n=500, fault_rate=0.0, seed=7):
    sim = WonderDuckSim(seed=seed, fault_rate=fault_rate)
    out = []
    for _ in range(n):
        out.extend(sim.lines(0.1))
    return out


def test_frames_are_jsonrpc_robot_state():
    for line in frames(50):
        msg = json.loads(line)
        assert msg["jsonrpc"] == "2.0"
        assert msg["method"] == "robot.state"
        assert "id" not in msg  # notifications carry no id


def test_frame_shape_matches_contract():
    for line in frames(200):
        p = json.loads(line)["params"]
        assert set(p) >= REQUIRED_PARAMS
        for key in ("joints", "targets", "velocities", "currents_ma", "servo_status"):
            assert len(p[key]) == len(JOINT_NAMES) == 15
        assert set(p["servo_status"][0]) == SERVO_FIELDS
        assert len(p["imu"]["quat"]) == 4 and len(p["imu"]["gyro"]) == 3
        assert len(p["head"]) == 4


def test_robot_clock_is_monotonic():
    ts = [json.loads(line)["params"]["t_ns"] for line in frames(100)]
    assert ts == sorted(ts) and len(set(ts)) == len(ts)


def test_falls_and_overheat_occur_in_long_runs():
    params = [json.loads(line)["params"] for line in frames(20000)]
    assert any(p["safety"]["fallen"] for p in params)
    assert max(s["temperature"] for p in params for s in p["servo_status"]) > 65


def test_faults_are_injected():
    lines = frames(20000, fault_rate=0.01)
    truncated = repeated = missing_imu = bad_temp = 0
    prev = None
    for line in lines:
        repeated += line == prev
        prev = line
        try:
            p = json.loads(line)["params"]
        except ValueError:
            truncated += 1
            continue
        missing_imu += "imu" not in p
        bad_temp += any(s["temperature"] == 255 for s in p["servo_status"])
    assert truncated and repeated and missing_imu and bad_temp


def quat_to_roll_pitch(q):
    """Same formulas as streaming/normalize.py (quat_roll, quat_pitch)."""
    w, x, y, z = q
    roll = math.atan2(2 * (w * x + y * z), 1 - 2 * (x * x + y * y))
    pitch = math.asin(max(-1.0, min(1.0, 2 * (w * y - z * x))))
    return roll, pitch


def test_quaternion_round_trip():
    for roll, pitch, yaw in [(0.0, 0.0, 0.0), (0.3, -0.2, 1.0), (-1.4, 0.4, -2.5)]:
        r, p = quat_to_roll_pitch(quat_from_euler(roll, pitch, yaw))
        assert math.isclose(r, roll, abs_tol=1e-9)
        assert math.isclose(p, pitch, abs_tol=1e-9)
