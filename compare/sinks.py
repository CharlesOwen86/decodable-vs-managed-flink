"""Write pipeline outputs to local stand-ins for the video sinks."""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path
from typing import Any

from compare.parse import ClickEvent, IotEvent, ParsedEvent, iso_z


def _write_json(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def event_to_row(event: ParsedEvent) -> dict[str, Any]:
    if isinstance(event, ClickEvent):
        return {
            "event_id": event.event_id,
            "stream": event.stream,
            "user_id": event.user_id,
            "session_id": event.session_id,
            "event_type": event.event_type,
            "page": event.page,
            "category": event.category,
            "product_id": event.product_id,
            "price_usd": event.price_usd,
            "quantity": event.quantity,
            "country": event.country,
            "device": event.device,
            "ts": iso_z(event.ts),
        }
    if isinstance(event, IotEvent):
        return {
            "event_id": event.event_id,
            "stream": event.stream,
            "device_id": event.device_id,
            "site": event.site,
            "temperature_c": event.temperature_c,
            "humidity_pct": event.humidity_pct,
            "battery_pct": event.battery_pct,
            "status": event.status,
            "ts": iso_z(event.ts),
        }
    raise TypeError(f"unsupported event {type(event)}")


def search_docs(events: Iterable[ParsedEvent]) -> list[dict[str, Any]]:
    docs = []
    for event in events:
        row = event_to_row(event)
        index = "purchases" if isinstance(event, ClickEvent) and event.event_type == "purchase" else event.stream
        docs.append({"_index": index, "_id": event.event_id, "_source": row})
    return docs


def write_path_sinks(
    *,
    output_dir: Path,
    accepted: list[ParsedEvent],
    category_sales: list[dict[str, Any]],
    page_views: list[dict[str, Any]],
    device_metrics: list[dict[str, Any]],
    extra: dict[str, list[dict[str, Any]]] | None = None,
) -> dict[str, str]:
    root = Path(output_dir)
    written: dict[str, str] = {}
    written["postgres_category_sales"] = str(_write_json(root / "postgres" / "category_sales.json", category_sales))
    written["postgres_page_views"] = str(_write_json(root / "postgres" / "page_views.json", page_views))
    written["postgres_device_metrics"] = str(_write_json(root / "postgres" / "device_metrics.json", device_metrics))
    written["search"] = str(_write_json(root / "search" / "documents.json", search_docs(accepted)))
    written["lake_category_sales"] = str(_write_json(root / "lake" / "category_sales.json", category_sales))
    written["druid_category_sales"] = str(
        _write_json(
            root / "druid" / "category_sales.json",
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
    )
    written["delta_accepted"] = str(_write_json(root / "delta" / "accepted.json", [event_to_row(e) for e in accepted]))
    if extra:
        for name, rows in extra.items():
            written[name] = str(_write_json(root / f"{name}.json", rows))
    return written
