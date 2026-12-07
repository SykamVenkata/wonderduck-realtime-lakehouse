# 0003. Wrap native frames in an envelope at the edge

Date: 2026-12-06
Status: Accepted

## Context
The robot's `robot.state` frames have no device id and no wall clock time, only a monotonic robot clock. The format belongs to the robot vendor and can change with firmware updates.

## Decision
The edge publisher wraps each native frame, untouched, in an envelope adding `device_id`, `seq`, `captured_at` and `source`. Only `streaming/normalize.py` reads the native format. Duplicates are removed on `(device_id, robot_t_ns)`.

## Consequences
* Firmware changes are absorbed in one file.
* `seq` gaps reveal loss before MQTT; the robot clock gives a natural deduplication key.
* `captured_at` reflects the edge clock, so the edge host should run NTP.
