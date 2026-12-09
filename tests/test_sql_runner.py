from __future__ import annotations

from pathlib import Path

from compare.flink_path import run as run_flink
from compare.sql_runner import load_sql_files, run, run_detailed


def _gmv_map(rows: list[dict]) -> dict[tuple[str, str], float]:
    return {(row["window_start"], row["category"]): float(row["gmv_usd"]) for row in rows}


def test_sql_files_present(project_root: Path) -> None:
    names = {path.name for path in (project_root / "sql").glob("*.sql")}
    assert names == {
        "00_schema.sql",
        "01_union.sql",
        "02_filter.sql",
        "03_tumble.sql",
        "04_hop.sql",
        "05_sinks.sql",
    }
    blob = load_sql_files(project_root / "sql")
    assert "UNION ALL" in blob
    assert "TUMBLE" in blob
    assert "HOP" in blob


def test_sql_tumble_matches_flink_gmv(events_dir: Path, tmp_path: Path) -> None:
    flink = run_flink(events_dir=events_dir, output_dir=tmp_path / "f")
    sql = run_detailed(events_dir=events_dir, output_dir=tmp_path / "s", engine_name="sqlite")
    assert sql.stats["engine"] == "sqlite"
    assert sql.stats["accepted"] == flink["accepted"]
    assert sql.stats["dropped"] == flink["dropped"]
    assert _gmv_map(sql.category_sales) == {
        ("2026-03-02T12:00:00Z", "shoes"): 80.0,
        ("2026-03-02T12:01:00Z", "electronics"): 100.0,
        ("2026-03-02T12:02:00Z", "shoes"): 25.0,
    }
    assert (tmp_path / "s" / "decodable" / "postgres" / "category_sales.json").is_file()


def test_hop_has_overlapping_windows(events_dir: Path, tmp_path: Path) -> None:
    sql = run_detailed(events_dir=events_dir, output_dir=tmp_path, engine_name="sqlite")
    assert sql.stats["hop_device_metrics"] > sql.stats["device_metrics"]
    starts = {row["window_start"] for row in sql.hop_device_metrics}
    assert any("11:59:30" in item or item.endswith("11:59:30Z") for item in starts)


def test_run_wrapper(events_dir: Path, tmp_path: Path) -> None:
    stats = run(events_dir=events_dir, output_dir=tmp_path, engine_name="sqlite")
    assert stats["path"] == "decodable-sql"
    assert stats["union_rows"] == 18
