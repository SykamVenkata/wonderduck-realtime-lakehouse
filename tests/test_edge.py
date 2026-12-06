"""Edge publisher envelope tests."""

import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "edge"))

from edge_publisher import ENVELOPE_VERSION, make_envelope  # noqa: E402


def test_envelope_wraps_native_frame_untouched():
    native = {"jsonrpc": "2.0", "method": "robot.state", "params": {"t": 1.0, "t_ns": 5}}
    env = make_envelope(json.dumps(native), "duck-01", 42)
    assert env["envelope_version"] == ENVELOPE_VERSION
    assert env["device_id"] == "duck-01"
    assert env["seq"] == 42
    assert env["source"] == "robotd.monitor"
    assert env["captured_at"].endswith("Z")
    assert env["payload"] == native
    assert "payload_raw" not in env


def test_invalid_line_is_kept_not_dropped():
    env = make_envelope('{"jsonrpc":"2.0","met', "duck-01", 1)
    assert "payload" not in env
    assert env["payload_raw"] == '{"jsonrpc":"2.0","met'


def test_envelope_is_json_serializable():
    env = make_envelope("not json at all", "duck-01", 1)
    assert json.loads(json.dumps(env))["payload_raw"] == "not json at all"
