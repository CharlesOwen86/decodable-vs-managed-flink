# Sample events

Same JSON field lists as `amazon-managed-flink` (`CLICKSTREAM_FIELDS` / `IOT_FIELDS` in `compare/schema.py`).

The CodeWithYu recording produces three Kinesis streams (`temp_stream`, `humidity_stream`, `energy_stream`) with `{device_id, timestamp, sensor_type, value, unit}`. This folder keeps the sibling clickstream + IoT samples so both bake-off paths share one contract.

Do not commit `generated.jsonl` (`python -m compare.producer`).
