"""Event schema shared with amazon-managed-flink (same JSON field names)."""

from __future__ import annotations

CLICKSTREAM_STREAM = "clickstream"
IOT_STREAM = "iot"

EVENT_TYPES = ("page_view", "add_to_cart", "purchase")

CLICKSTREAM_FIELDS = (
    "event_id",
    "stream",
    "user_id",
    "session_id",
    "event_type",
    "page",
    "category",
    "product_id",
    "price_usd",
    "quantity",
    "country",
    "device",
    "ts",
)

IOT_FIELDS = (
    "event_id",
    "stream",
    "device_id",
    "site",
    "temperature_c",
    "humidity_pct",
    "battery_pct",
    "status",
    "ts",
)

CATEGORY_SALES_FIELDS = (
    "window_start",
    "window_end",
    "category",
    "purchase_count",
    "units",
    "gmv_usd",
)

PAGE_VIEW_FIELDS = (
    "window_start",
    "window_end",
    "page",
    "views",
    "unique_users",
)

DEVICE_METRIC_FIELDS = (
    "window_start",
    "window_end",
    "device_id",
    "site",
    "samples",
    "avg_temperature_c",
    "max_temperature_c",
    "min_battery_pct",
)

DEFAULT_WINDOW_SECONDS = 60
DEFAULT_HOP_SLIDE_SECONDS = 30
DEFAULT_WATERMARK_DELAY_SECONDS = 30
BOT_USER_PREFIX = "bot-"
MIN_PRICE = 0.0
MAX_IOT_TEMP_C = 85.0
MIN_IOT_TEMP_C = -40.0
