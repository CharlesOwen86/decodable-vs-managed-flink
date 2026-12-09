from __future__ import annotations

from datetime import datetime, timezone

from compare.parse import parse_event
from compare.windows import assign_window, hop_windows, run_event_time_pipeline


def test_assign_window_tumbles_on_minute() -> None:
    ts = datetime(2026, 3, 2, 12, 1, 40, tzinfo=timezone.utc)
    window = assign_window(ts, 60)
    assert window.start == datetime(2026, 3, 2, 12, 1, tzinfo=timezone.utc)
    assert window.end == datetime(2026, 3, 2, 12, 2, tzinfo=timezone.utc)


def test_hop_covers_two_windows() -> None:
    ts = datetime(2026, 3, 2, 12, 0, 20, tzinfo=timezone.utc)
    windows = hop_windows(ts, 60, 30)
    assert len(windows) == 2
    starts = [item.start for item in windows]
    assert datetime(2026, 3, 2, 11, 59, 30, tzinfo=timezone.utc) in starts
    assert datetime(2026, 3, 2, 12, 0, tzinfo=timezone.utc) in starts


def test_late_event_dropped_after_watermark() -> None:
    first = parse_event(
        {
            "event_id": "a",
            "stream": "clickstream",
            "user_id": "u",
            "session_id": "s",
            "event_type": "purchase",
            "page": "/c",
            "category": "shoes",
            "product_id": "1",
            "price_usd": 10,
            "quantity": 1,
            "country": "US",
            "device": "web",
            "ts": "2026-03-02T12:02:00Z",
        }
    )
    late = parse_event(
        {
            "event_id": "b",
            "stream": "clickstream",
            "user_id": "u",
            "session_id": "s",
            "event_type": "purchase",
            "page": "/c",
            "category": "shoes",
            "product_id": "1",
            "price_usd": 99,
            "quantity": 1,
            "country": "US",
            "device": "web",
            "ts": "2026-03-02T12:00:05Z",
        }
    )
    result = run_event_time_pipeline([first, late], window_seconds=60, watermark_delay_seconds=30)
    assert [event.event_id for event in result.late] == ["b"]
    assert result.category_sales[0]["gmv_usd"] == 10.0


def test_category_gmv_and_page_views() -> None:
    events = [
        parse_event(
            {
                "event_id": f"p{i}",
                "stream": "clickstream",
                "user_id": "u",
                "session_id": "s",
                "event_type": "purchase",
                "page": "/checkout",
                "category": "shoes",
                "product_id": "1",
                "price_usd": 10,
                "quantity": 2,
                "country": "US",
                "device": "web",
                "ts": "2026-03-02T12:00:10Z",
            }
        )
        for i in range(2)
    ]
    events.append(
        parse_event(
            {
                "event_id": "v1",
                "stream": "clickstream",
                "user_id": "u2",
                "session_id": "s",
                "event_type": "page_view",
                "page": "/home",
                "category": "shoes",
                "product_id": "1",
                "price_usd": 0,
                "quantity": 1,
                "country": "US",
                "device": "web",
                "ts": "2026-03-02T12:00:20Z",
            }
        )
    )
    result = run_event_time_pipeline(events, window_seconds=60, watermark_delay_seconds=30)
    sales = result.category_sales[0]
    assert sales["units"] == 4
    assert sales["gmv_usd"] == 40.0
    assert result.page_views[0]["views"] == 1
