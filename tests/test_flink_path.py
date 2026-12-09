from __future__ import annotations

import json
from pathlib import Path

from compare.flink_path import run


def test_sample_events_end_to_end(events_dir: Path, tmp_path: Path) -> None:
    stats = run(events_dir=events_dir, output_dir=tmp_path)
    assert stats["path"] == "flink"
    assert stats["input_rows"] == 18
    assert stats["accepted"] == 13
    assert stats["dropped"] == 5
    assert stats["late"] == 0
    assert stats["category_sales"] == 3
    assert (tmp_path / "flink" / "postgres" / "category_sales.json").is_file()
    assert (tmp_path / "flink" / "search" / "documents.json").is_file()
    assert (tmp_path / "flink" / "druid" / "category_sales.json").is_file()


def test_gmv_from_committed_samples(events_dir: Path, tmp_path: Path) -> None:
    run(events_dir=events_dir, output_dir=tmp_path)
    sales = json.loads((tmp_path / "flink" / "postgres" / "category_sales.json").read_text(encoding="utf-8"))
    by_key = {(row["window_start"], row["category"]): row for row in sales}
    assert by_key[("2026-03-02T12:00:00Z", "shoes")]["gmv_usd"] == 80.0
    assert by_key[("2026-03-02T12:01:00Z", "electronics")]["gmv_usd"] == 100.0
    assert by_key[("2026-03-02T12:02:00Z", "shoes")]["gmv_usd"] == 25.0
