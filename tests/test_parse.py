from __future__ import annotations

import json
from pathlib import Path

import pytest

from compare.parse import ParseError, parse_event, parse_ts
from compare.schema import CLICKSTREAM_FIELDS, IOT_FIELDS


def _load(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_clickstream_fields_match_sample(events_dir: Path) -> None:
    row = _load(events_dir / "clickstream.jsonl")[0]
    assert list(row) == list(CLICKSTREAM_FIELDS)


def test_iot_fields_match_sample(events_dir: Path) -> None:
    row = _load(events_dir / "iot.jsonl")[0]
    assert list(row) == list(IOT_FIELDS)


def test_bot_and_negative_price_rejected(fixtures_dir: Path) -> None:
    rows = _load(fixtures_dir / "clickstream.jsonl")
    ok = parse_event(rows[0])
    assert ok.event_type == "purchase"
    with pytest.raises(ParseError, match="bot"):
        parse_event(rows[2])
    with pytest.raises(ParseError, match="negative price"):
        parse_event({**rows[0], "event_id": "bad-price", "price_usd": -1})


def test_iot_temperature_rejected(fixtures_dir: Path) -> None:
    rows = _load(fixtures_dir / "iot.jsonl")
    sensor = parse_event(rows[0])
    assert sensor.device_id == "sensor-a1"
    with pytest.raises(ParseError, match="temperature"):
        parse_event(rows[1])


def test_parse_ts_zulu_and_naive() -> None:
    zulu = parse_ts("2026-03-02T12:00:00Z")
    naive = parse_ts("2026-03-02T12:00:00")
    assert zulu.year == 2026
    assert naive.tzinfo is not None
    assert zulu.hour == naive.hour


def test_unknown_stream() -> None:
    with pytest.raises(ParseError, match="unknown stream"):
        parse_event({"stream": "mqtt", "event_id": "x", "ts": "2026-03-02T12:00:00Z"})
