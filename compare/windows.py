"""Event-time tumbling windows with watermarks (Flink DataStream-like, no JVM)."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from compare.parse import ClickEvent, IotEvent, ParsedEvent
from compare.schema import CATEGORY_SALES_FIELDS, DEVICE_METRIC_FIELDS, PAGE_VIEW_FIELDS

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass(frozen=True)
class Window:
    start: datetime
    end: datetime


def assign_window(ts: datetime, window_seconds: int) -> Window:
    size = int(window_seconds)
    if size <= 0:
        raise ValueError("window_seconds must be positive")
    offset = int((ts - EPOCH).total_seconds())
    start_off = (offset // size) * size
    start = EPOCH + timedelta(seconds=start_off)
    return Window(start=start, end=start + timedelta(seconds=size))


def hop_windows(ts: datetime, size_seconds: int, slide_seconds: int) -> list[Window]:
    """Flink HOP(size, slide): every event belongs to size/slide overlapping windows."""
    size = int(size_seconds)
    slide = int(slide_seconds)
    if size <= 0 or slide <= 0 or size % slide != 0:
        raise ValueError("hop size must be a positive multiple of slide")
    offset = int((ts - EPOCH).total_seconds())
    aligned = (offset // slide) * slide
    windows: list[Window] = []
    for k in range(size // slide):
        start_off = aligned - k * slide
        start = EPOCH + timedelta(seconds=start_off)
        end = start + timedelta(seconds=size)
        if start <= ts < end:
            windows.append(Window(start=start, end=end))
    windows.sort(key=lambda item: item.start)
    return windows


def _iso(ts: datetime) -> str:
    return ts.isoformat().replace("+00:00", "Z")


@dataclass
class WindowAcc:
    window: Window
    purchases: list[ClickEvent] = field(default_factory=list)
    views: list[ClickEvent] = field(default_factory=list)
    iot: list[IotEvent] = field(default_factory=list)


@dataclass
class PipelineResult:
    accepted: list[ParsedEvent]
    dropped: list[tuple[str, str]]
    late: list[ParsedEvent]
    category_sales: list[dict]
    page_views: list[dict]
    device_metrics: list[dict]


def _close_windows(open_windows: dict[tuple[str, datetime], WindowAcc], watermark: datetime) -> list[WindowAcc]:
    closed: list[WindowAcc] = []
    for key, acc in list(open_windows.items()):
        if acc.window.end <= watermark:
            closed.append(open_windows.pop(key))
    closed.sort(key=lambda item: (item.window.start, item.window.end))
    return closed


def _sales_row(acc: WindowAcc) -> list[dict]:
    by_cat: dict[str, list[ClickEvent]] = defaultdict(list)
    for event in acc.purchases:
        by_cat[event.category].append(event)
    rows = []
    for category, events in sorted(by_cat.items()):
        rows.append(
            {
                "window_start": _iso(acc.window.start),
                "window_end": _iso(acc.window.end),
                "category": category,
                "purchase_count": len(events),
                "units": sum(item.quantity for item in events),
                "gmv_usd": round(sum(item.price_usd * item.quantity for item in events), 2),
            }
        )
    return rows


def _page_row(acc: WindowAcc) -> list[dict]:
    by_page: dict[str, list[ClickEvent]] = defaultdict(list)
    for event in acc.views:
        by_page[event.page].append(event)
    rows = []
    for page, events in sorted(by_page.items()):
        rows.append(
            {
                "window_start": _iso(acc.window.start),
                "window_end": _iso(acc.window.end),
                "page": page,
                "views": len(events),
                "unique_users": len({item.user_id for item in events}),
            }
        )
    return rows


def _iot_row(acc: WindowAcc) -> list[dict]:
    by_device: dict[tuple[str, str], list[IotEvent]] = defaultdict(list)
    for event in acc.iot:
        by_device[(event.device_id, event.site)].append(event)
    rows = []
    for (device_id, site), events in sorted(by_device.items()):
        temps = [item.temperature_c for item in events]
        batteries = [item.battery_pct for item in events]
        rows.append(
            {
                "window_start": _iso(acc.window.start),
                "window_end": _iso(acc.window.end),
                "device_id": device_id,
                "site": site,
                "samples": len(events),
                "avg_temperature_c": round(sum(temps) / len(temps), 2),
                "max_temperature_c": max(temps),
                "min_battery_pct": min(batteries),
            }
        )
    return rows


def _flush(accs: Iterable[WindowAcc], result: PipelineResult) -> None:
    for acc in accs:
        result.category_sales.extend(_sales_row(acc))
        result.page_views.extend(_page_row(acc))
        result.device_metrics.extend(_iot_row(acc))


def run_event_time_pipeline(
    events: Iterable[ParsedEvent],
    *,
    window_seconds: int,
    watermark_delay_seconds: int,
) -> PipelineResult:
    """Process events in arrival order. Event time drives windows; late data is dropped."""
    result = PipelineResult(
        accepted=[],
        dropped=[],
        late=[],
        category_sales=[],
        page_views=[],
        device_metrics=[],
    )
    open_windows: dict[tuple[str, datetime], WindowAcc] = {}
    max_event_time: datetime | None = None
    delay = timedelta(seconds=int(watermark_delay_seconds))

    for event in events:
        window = assign_window(event.ts, window_seconds)
        max_event_time = event.ts if max_event_time is None else max(max_event_time, event.ts)
        watermark = max_event_time - delay
        _flush(_close_windows(open_windows, watermark), result)
        if window.end <= watermark:
            result.late.append(event)
            continue
        acc_key = (event.stream, window.start)
        acc = open_windows.get(acc_key)
        if acc is None:
            acc = WindowAcc(window=window)
            open_windows[acc_key] = acc
        if isinstance(event, ClickEvent):
            if event.event_type == "purchase":
                acc.purchases.append(event)
            if event.event_type == "page_view":
                acc.views.append(event)
        elif isinstance(event, IotEvent):
            acc.iot.append(event)
        result.accepted.append(event)

    _flush(list(open_windows.values()), result)
    open_windows.clear()
    result.category_sales.sort(key=lambda row: (row["window_start"], row["category"]))
    result.page_views.sort(key=lambda row: (row["window_start"], row["page"]))
    result.device_metrics.sort(key=lambda row: (row["window_start"], row["device_id"]))
    for row in result.category_sales:
        assert list(row) == list(CATEGORY_SALES_FIELDS)
    for row in result.page_views:
        assert list(row) == list(PAGE_VIEW_FIELDS)
    for row in result.device_metrics:
        assert list(row) == list(DEVICE_METRIC_FIELDS)
    return result
