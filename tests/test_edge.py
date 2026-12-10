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


def test_kafka_config_plain_for_local_kafka():
    from edge_publisher import kafka_config

    cfg = kafka_config("localhost:9092")
    assert cfg["bootstrap_servers"] == "localhost:9092"
    assert cfg["acks"] == "all"
    assert "sasl_mechanism" not in cfg
    assert "key_serializer" not in cfg and "value_serializer" not in cfg


def test_kafka_config_sasl_for_fabric_or_event_hubs():
    from edge_publisher import kafka_config

    cfg = kafka_config("example.servicebus.windows.net:9093", connection_string="Endpoint=sb://x/;Key=fake")
    assert cfg["security_protocol"] == "SASL_SSL"
    assert cfg["sasl_mechanism"] == "PLAIN"
    assert cfg["sasl_plain_username"] == "$ConnectionString"
    assert cfg["sasl_plain_password"] == "Endpoint=sb://x/;Key=fake"


def test_env_file_loads_without_overriding(tmp_path, monkeypatch):
    from edge_publisher import load_env_file

    env_file = tmp_path / ".env"
    env_file.write_text("# comment\nKAFKA_TOPIC=es_topic\nDEVICE_ID=duck-99\nBROKEN_LINE\n", encoding="utf-8")
    monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    monkeypatch.setenv("DEVICE_ID", "duck-01")
    load_env_file(str(env_file))
    assert os.environ["KAFKA_TOPIC"] == "es_topic"
    assert os.environ["DEVICE_ID"] == "duck-01"
