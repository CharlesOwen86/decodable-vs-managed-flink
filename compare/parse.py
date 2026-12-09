"""Validate clickstream / IoT JSON the same way the MSF map step would."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from compare.schema import (
    BOT_USER_PREFIX,
    CLICKSTREAM_STREAM,
    EVENT_TYPES,
    IOT_STREAM,
    MAX_IOT_TEMP_C,
    MIN_IOT_TEMP_C,
    MIN_PRICE,
)


class ParseError(ValueError):
    """Event cannot enter either processing path."""


@dataclass(frozen=True)
class ClickEvent:
    event_id: str
    user_id: str
    session_id: str
    event_type: str
    page: str
    category: str
    product_id: str
    price_usd: float
    quantity: int
    country: str
    device: str
    ts: datetime
    stream: str = CLICKSTREAM_STREAM


@dataclass(frozen=True)
class IotEvent:
    event_id: str
    device_id: str
    site: str
    temperature_c: float
    humidity_pct: float
    battery_pct: float
    status: str
    ts: datetime
    stream: str = IOT_STREAM


ParsedEvent = ClickEvent | IotEvent


def parse_ts(value: Any) -> datetime:
    if isinstance(value, datetime):
        ts = value
    elif isinstance(value, int | float):
        ts = datetime.fromtimestamp(float(value), tz=timezone.utc)
    elif isinstance(value, str):
        ts = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise ParseError("ts is required")
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return ts.astimezone(timezone.utc)


def iso_z(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _require_str(payload: dict[str, Any], key: str) -> str:
    value = payload.get(key)
    text = "" if value is None else str(value).strip()
    if not text or text.lower() in {"nan", "none", "<na>"}:
        raise ParseError(f"missing {key}")
    return text


def _as_float(payload: dict[str, Any], key: str, default: float = 0.0) -> float:
    value = payload.get(key, default)
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise ParseError(f"invalid {key}") from exc


def _as_int(payload: dict[str, Any], key: str, default: int = 1) -> int:
    value = payload.get(key, default)
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ParseError(f"invalid {key}") from exc


def parse_clickstream(payload: dict[str, Any]) -> ClickEvent:
    user_id = _require_str(payload, "user_id")
    if user_id.lower().startswith(BOT_USER_PREFIX):
        raise ParseError("bot traffic")
    event_type = _require_str(payload, "event_type")
    if event_type not in EVENT_TYPES:
        raise ParseError(f"unknown event_type {event_type}")
    price = _as_float(payload, "price_usd", 0.0)
    if price < MIN_PRICE:
        raise ParseError("negative price")
    quantity = _as_int(payload, "quantity", 1)
    if quantity <= 0:
        raise ParseError("non-positive quantity")
    return ClickEvent(
        event_id=_require_str(payload, "event_id"),
        user_id=user_id,
        session_id=_require_str(payload, "session_id"),
        event_type=event_type,
        page=_require_str(payload, "page"),
        category=_require_str(payload, "category"),
        product_id=str(payload.get("product_id") or "").strip(),
        price_usd=price,
        quantity=quantity,
        country=str(payload.get("country") or "US").strip(),
        device=str(payload.get("device") or "web").strip(),
        ts=parse_ts(payload.get("ts")),
    )


def parse_iot(payload: dict[str, Any]) -> IotEvent:
    temp = _as_float(payload, "temperature_c")
    if temp < MIN_IOT_TEMP_C or temp > MAX_IOT_TEMP_C:
        raise ParseError("temperature out of range")
    battery = _as_float(payload, "battery_pct")
    if battery < 0 or battery > 100:
        raise ParseError("battery out of range")
    humidity = _as_float(payload, "humidity_pct", 0.0)
    if humidity < 0 or humidity > 100:
        raise ParseError("humidity out of range")
    return IotEvent(
        event_id=_require_str(payload, "event_id"),
        device_id=_require_str(payload, "device_id"),
        site=_require_str(payload, "site"),
        temperature_c=temp,
        humidity_pct=humidity,
        battery_pct=battery,
        status=str(payload.get("status") or "ok").strip(),
        ts=parse_ts(payload.get("ts")),
    )


def parse_event(payload: dict[str, Any]) -> ParsedEvent:
    stream = str(payload.get("stream") or CLICKSTREAM_STREAM).strip().lower()
    if stream == IOT_STREAM:
        return parse_iot(payload)
    if stream == CLICKSTREAM_STREAM:
        return parse_clickstream(payload)
    raise ParseError(f"unknown stream {stream}")
