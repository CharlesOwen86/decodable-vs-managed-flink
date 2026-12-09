"""Path 2: Decodable-style SQL files executed on sqlite (or duckdb).

Decodable pipelines in the video are Flink SQL: UNION ALL of Kinesis streams,
then GROUP BY aggregations, then sinks. This runner loads the same JSONL events
into tables and runs sql/*.sql. TUMBLE/HOP are approximated with unix-epoch
buckets (bounded replay, not a continuous Flink job).
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from compare.io_util import load_jsonl
from compare.parse import ParseError, parse_event
from compare.schema import (
    DEFAULT_HOP_SLIDE_SECONDS,
    DEFAULT_WINDOW_SECONDS,
)
from compare.settings import REPO_ROOT, load_settings

LOGGER = logging.getLogger("compare.sql")

SQL_DIR = REPO_ROOT / "sql"


class SqlEngine(Protocol):
    def execute(self, sql: str) -> None: ...

    def executemany(self, sql: str, rows: Iterable[tuple[Any, ...]]) -> None: ...

    def fetchall(self, sql: str) -> list[tuple[Any, ...]]: ...

    def fetchdicts(self, sql: str) -> list[dict[str, Any]]: ...

    def close(self) -> None: ...


class SqliteEngine:
    def __init__(self) -> None:
        self.conn = sqlite3.connect(":memory:")
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")

    def execute(self, sql: str) -> None:
        self.conn.execute(sql)
        self.conn.commit()

    def executemany(self, sql: str, rows: Iterable[tuple[Any, ...]]) -> None:
        self.conn.executemany(sql, list(rows))
        self.conn.commit()

    def fetchall(self, sql: str) -> list[tuple[Any, ...]]:
        return [tuple(row) for row in self.conn.execute(sql).fetchall()]

    def fetchdicts(self, sql: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(sql)
        cols = [item[0] for item in cur.description]
        return [dict(zip(cols, row, strict=True)) for row in cur.fetchall()]

    def close(self) -> None:
        self.conn.close()


class DuckEngine:
    def __init__(self) -> None:
        import duckdb  # type: ignore[import-not-found]

        self.conn = duckdb.connect(":memory:")

    def execute(self, sql: str) -> None:
        self.conn.execute(sql)

    def executemany(self, sql: str, rows: Iterable[tuple[Any, ...]]) -> None:
        payload = list(rows)
        if not payload:
            return
        self.conn.executemany(sql, payload)

    def fetchall(self, sql: str) -> list[tuple[Any, ...]]:
        return self.conn.execute(sql).fetchall()

    def fetchdicts(self, sql: str) -> list[dict[str, Any]]:
        rel = self.conn.execute(sql)
        cols = [item[0] for item in rel.description]
        return [dict(zip(cols, row, strict=True)) for row in rel.fetchall()]

    def close(self) -> None:
        self.conn.close()


def open_engine(name: str) -> SqlEngine:
    if name == "duckdb":
        try:
            return DuckEngine()
        except ImportError as exc:
            raise RuntimeError("duckdb is not installed; pip install duckdb or use SQL_ENGINE=sqlite") from exc
    if name == "sqlite":
        return SqliteEngine()
    raise ValueError(f"unknown SQL_ENGINE {name}")


def _sqlite_ts(value: str) -> str:
    return value.strip().replace("Z", "").replace("T", " ")


def _split_statements(text: str) -> list[str]:
    statements: list[str] = []
    buf: list[str] = []
    for raw_line in text.splitlines():
        line = raw_line.split("--", 1)[0].rstrip()
        if not line.strip():
            continue
        buf.append(line)
        if line.rstrip().endswith(";"):
            stmt = "\n".join(buf).strip()
            buf = []
            if stmt:
                statements.append(stmt)
    leftover = "\n".join(buf).strip()
    if leftover:
        statements.append(leftover if leftover.endswith(";") else leftover + ";")
    return statements


def load_sql_files(sql_dir: Path | None = None) -> str:
    root = Path(sql_dir or SQL_DIR)
    chunks = []
    for path in sorted(root.glob("*.sql")):
        chunks.append(f"-- file: {path.name}\n{path.read_text(encoding='utf-8')}")
    return "\n\n".join(chunks)


def _apply_scripts(engine: SqlEngine, sql_text: str) -> None:
    # DuckDB has no executescript; run statement-by-statement for both engines.
    if isinstance(engine, SqliteEngine):
        engine.conn.executescript(sql_text)
        engine.conn.commit()
        return
    for stmt in _split_statements(sql_text):
        engine.execute(stmt)


CLICK_INSERT = """
INSERT INTO clickstream (
  event_id, stream, user_id, session_id, event_type, page, category,
  product_id, price_usd, quantity, country, device, ts
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

IOT_INSERT = """
INSERT INTO iot (
  event_id, stream, device_id, site, temperature_c, humidity_pct, battery_pct, status, ts
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
"""


def _load_tables(engine: SqlEngine, events_dir: Path) -> dict[str, int]:
    click_path = events_dir / "clickstream.jsonl"
    iot_path = events_dir / "iot.jsonl"
    clicks = load_jsonl(click_path) if click_path.exists() else []
    iots = load_jsonl(iot_path) if iot_path.exists() else []
    extra_files = [
        path
        for path in sorted(events_dir.glob("*.jsonl"))
        if path.name not in {"clickstream.jsonl", "iot.jsonl"}
    ]
    for path in extra_files:
        for row in load_jsonl(path):
            stream = str(row.get("stream") or "clickstream")
            if stream == "iot":
                iots.append(row)
            else:
                clicks.append(row)

    engine.executemany(
        CLICK_INSERT,
        [
            (
                row.get("event_id"),
                row.get("stream", "clickstream"),
                row.get("user_id"),
                row.get("session_id"),
                row.get("event_type"),
                row.get("page"),
                row.get("category"),
                row.get("product_id"),
                row.get("price_usd"),
                row.get("quantity"),
                row.get("country"),
                row.get("device"),
                _sqlite_ts(str(row.get("ts") or "")),
            )
            for row in clicks
        ],
    )
    engine.executemany(
        IOT_INSERT,
        [
            (
                row.get("event_id"),
                row.get("stream", "iot"),
                row.get("device_id"),
                row.get("site"),
                row.get("temperature_c"),
                row.get("humidity_pct"),
                row.get("battery_pct"),
                row.get("status"),
                _sqlite_ts(str(row.get("ts") or "")),
            )
            for row in iots
        ],
    )
    return {"clickstream": len(clicks), "iot": len(iots)}


def _write_json(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2, default=str) + "\n", encoding="utf-8")


def _normalize_window(value: Any) -> str:
    text = str(value).replace(" ", "T")
    if text.endswith("+00:00"):
        text = text[: -len("+00:00")] + "Z"
    if len(text) == 19:
        text += "Z"
    return text


def _normalize_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    out = []
    for row in rows:
        item = dict(row)
        for key in ("window_start", "window_end", "ts"):
            if key in item and item[key] is not None:
                item[key] = _normalize_window(item[key])
        out.append(item)
    return out


@dataclass
class SqlRun:
    stats: dict[str, int | str | dict[str, str]]
    category_sales: list[dict[str, Any]]
    page_views: list[dict[str, Any]]
    device_metrics: list[dict[str, Any]]
    hop_device_metrics: list[dict[str, Any]]


def run(
    events_dir: Path | None = None,
    output_dir: Path | None = None,
    sql_dir: Path | None = None,
    engine_name: str | None = None,
    window_seconds: int | None = None,
    hop_slide_seconds: int | None = None,
) -> dict[str, int | str | dict[str, str]]:
    result = run_detailed(
        events_dir=events_dir,
        output_dir=output_dir,
        sql_dir=sql_dir,
        engine_name=engine_name,
        window_seconds=window_seconds,
        hop_slide_seconds=hop_slide_seconds,
    )
    return result.stats


def run_detailed(
    events_dir: Path | None = None,
    output_dir: Path | None = None,
    sql_dir: Path | None = None,
    engine_name: str | None = None,
    window_seconds: int | None = None,
    hop_slide_seconds: int | None = None,
) -> SqlRun:
    settings = load_settings()
    source = Path(events_dir or settings.events_dir)
    dest = Path(output_dir or settings.output_dir) / "decodable"
    engine_id = (engine_name or settings.sql_engine).lower()
    window = settings.window_seconds if window_seconds is None else window_seconds
    slide = settings.hop_slide_seconds if hop_slide_seconds is None else hop_slide_seconds
    if window != DEFAULT_WINDOW_SECONDS or slide != DEFAULT_HOP_SLIDE_SECONDS:
        LOGGER.info("sql files pin tumble=%ss hop slide=%ss; extra args are recorded only", window, slide)

    engine = open_engine(engine_id)
    try:
        script = load_sql_files(sql_dir)
        _apply_scripts(engine, script)
        loaded = _load_tables(engine, source)
        _apply_scripts(engine, "INSERT INTO pipeline_meta(window_seconds, hop_slide_seconds) VALUES (60, 30);")

        dropped_click = engine.fetchdicts("SELECT event_id, reason FROM dropped_clickstream")
        dropped_iot = engine.fetchdicts("SELECT event_id, reason FROM dropped_iot")
        category_sales = _normalize_rows(engine.fetchdicts("SELECT * FROM category_sales ORDER BY window_start, category"))
        page_views = _normalize_rows(engine.fetchdicts("SELECT * FROM page_views ORDER BY window_start, page"))
        device_metrics = _normalize_rows(
            engine.fetchdicts("SELECT * FROM device_metrics ORDER BY window_start, device_id")
        )
        hop_device = _normalize_rows(
            engine.fetchdicts("SELECT * FROM hop_device_metrics ORDER BY window_start, device_id")
        )
        accepted = engine.fetchdicts("SELECT event_id, stream FROM accepted_events")
        union_count = engine.fetchall("SELECT COUNT(*) FROM all_events")[0][0]
    finally:
        engine.close()

    python_dropped = 0
    for payload in load_jsonl(source / "clickstream.jsonl") + (
        load_jsonl(source / "iot.jsonl") if (source / "iot.jsonl").exists() else []
    ):
        try:
            parse_event(payload)
        except ParseError:
            python_dropped += 1

    written = {
        "postgres_category_sales": str(dest / "postgres" / "category_sales.json"),
        "postgres_page_views": str(dest / "postgres" / "page_views.json"),
        "postgres_device_metrics": str(dest / "postgres" / "device_metrics.json"),
        "lake_category_sales": str(dest / "lake" / "category_sales.json"),
        "druid_category_sales": str(dest / "druid" / "category_sales.json"),
        "search": str(dest / "search" / "documents.json"),
        "hop_device_metrics": str(dest / "hop_device_metrics.json"),
    }
    _write_json(dest / "postgres" / "category_sales.json", category_sales)
    _write_json(dest / "postgres" / "page_views.json", page_views)
    _write_json(dest / "postgres" / "device_metrics.json", device_metrics)
    _write_json(dest / "lake" / "category_sales.json", category_sales)
    _write_json(
        dest / "druid" / "category_sales.json",
        [
            {
                "timestamp": row["window_start"],
                "datasource": "category_sales",
                "category": row["category"],
                "purchase_count": row["purchase_count"],
                "units": row["units"],
                "gmv_usd": row["gmv_usd"],
            }
            for row in category_sales
        ],
    )
    _write_json(
        dest / "search" / "documents.json",
        [{"_index": row["stream"], "_id": row["event_id"], "_source": row} for row in accepted],
    )
    _write_json(dest / "hop_device_metrics.json", hop_device)

    stats: dict[str, int | str | dict[str, str]] = {
        "path": "decodable-sql",
        "engine": engine_id,
        "input_rows": loaded["clickstream"] + loaded["iot"],
        "union_rows": int(union_count),
        "accepted": len(accepted),
        "dropped": len(dropped_click) + len(dropped_iot),
        "python_parse_dropped": python_dropped,
        "category_sales": len(category_sales),
        "page_views": len(page_views),
        "device_metrics": len(device_metrics),
        "hop_device_metrics": len(hop_device),
        "output_dir": str(dest),
        "paths": written,
    }
    LOGGER.info("%s", json.dumps({k: v for k, v in stats.items() if k != "paths"}))
    return SqlRun(
        stats=stats,
        category_sales=category_sales,
        page_views=page_views,
        device_metrics=device_metrics,
        hop_device_metrics=hop_device,
    )


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    stats = run()
    print(
        "sql_runner: "
        f"engine={stats['engine']} {stats['accepted']} accepted, {stats['dropped']} dropped, "
        f"{stats['category_sales']} tumble sales, {stats['hop_device_metrics']} hop device rows "
        f"-> {stats['output_dir']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
