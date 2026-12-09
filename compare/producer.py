"""Local file producer (video 11:06). Writes JSONL; does not call Kinesis."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from compare.settings import load_settings


def sample_click(i: int, ts: datetime) -> dict:
    kinds = ("page_view", "add_to_cart", "purchase")
    event_type = kinds[i % 3]
    return {
        "event_id": f"gen-clk-{i:04d}",
        "stream": "clickstream",
        "user_id": f"user-{(i % 5) + 1}",
        "session_id": f"sess-{i // 3}",
        "event_type": event_type,
        "page": "/checkout" if event_type == "purchase" else "/home",
        "category": ("shoes", "apparel", "electronics")[i % 3],
        "product_id": f"SKU-{100 + (i % 4)}",
        "price_usd": 0 if event_type == "page_view" else 12.5 * ((i % 4) + 1),
        "quantity": 1,
        "country": "US",
        "device": "web",
        "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def sample_iot(i: int, ts: datetime) -> dict:
    return {
        "event_id": f"gen-iot-{i:04d}",
        "stream": "iot",
        "device_id": f"sensor-{(i % 3) + 1}",
        "site": ("baltimore-dock", "seattle-yard", "newark-gate")[i % 3],
        "temperature_c": 18.0 + (i % 5),
        "humidity_pct": 40.0 + (i % 7),
        "battery_pct": 90.0 - (i % 10),
        "status": "ok",
        "ts": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def generate(count: int, start: datetime | None = None) -> list[dict]:
    origin = start or datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc)
    rows: list[dict] = []
    for i in range(count):
        ts = origin + timedelta(seconds=10 * i)
        rows.append(sample_click(i, ts) if i % 2 == 0 else sample_iot(i, ts))
    return rows


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write generated JSONL (no AWS)")
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument(
        "--out",
        type=Path,
        default=None,
        help="Default: data/events/generated.jsonl (gitignored)",
    )
    args = parser.parse_args(argv)
    settings = load_settings()
    dest = args.out or (Path(settings.events_dir) / "generated.jsonl")
    dest.parent.mkdir(parents=True, exist_ok=True)
    rows = generate(args.count)
    dest.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    print(f"wrote {len(rows)} events -> {dest}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
