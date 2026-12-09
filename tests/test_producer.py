from __future__ import annotations

from pathlib import Path

from compare.parse import parse_event
from compare.producer import generate, main


def test_generated_events_parse() -> None:
    rows = generate(6)
    assert len(rows) == 6
    parsed = [parse_event(row) for row in rows]
    assert {event.stream for event in parsed} == {"clickstream", "iot"}


def test_producer_writes_jsonl(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.chdir(tmp_path)
    dest = tmp_path / "out.jsonl"
    assert main(["--count", "4", "--out", str(dest)]) == 0
    assert dest.is_file()
    assert dest.read_text(encoding="utf-8").count("\n") == 4
