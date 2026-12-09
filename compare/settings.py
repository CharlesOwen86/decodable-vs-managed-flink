"""Environment-driven settings. No secrets are stored in this module."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from compare.schema import (
    DEFAULT_HOP_SLIDE_SECONDS,
    DEFAULT_WATERMARK_DELAY_SECONDS,
    DEFAULT_WINDOW_SECONDS,
)

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

_DOTENV_LOADED = False
REPO_ROOT = Path(__file__).resolve().parents[1]


def _ensure_dotenv() -> None:
    global _DOTENV_LOADED
    if _DOTENV_LOADED or load_dotenv is None:
        return
    env_path = REPO_ROOT / ".env"
    if env_path.exists():
        load_dotenv(env_path)
    _DOTENV_LOADED = True


def _env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def _env_int(name: str, default: int) -> int:
    raw = _env(name)
    if not raw:
        return default
    return int(raw)


@dataclass(frozen=True)
class Settings:
    aws_region: str
    s3_bucket: str
    kinesis_stream: str
    events_dir: str
    output_dir: str
    window_seconds: int
    hop_slide_seconds: int
    watermark_delay_seconds: int
    sql_engine: str


def load_settings() -> Settings:
    _ensure_dotenv()
    return Settings(
        aws_region=_env("AWS_REGION", _env("AWS_DEFAULT_REGION", "us-east-1")),
        s3_bucket=_env("S3_BUCKET"),
        kinesis_stream=_env("KINESIS_STREAM", "clickstream"),
        events_dir=_env("EVENTS_DIR", str(REPO_ROOT / "data" / "events")),
        output_dir=_env("OUTPUT_DIR", str(REPO_ROOT / "data")),
        window_seconds=_env_int("WINDOW_SECONDS", DEFAULT_WINDOW_SECONDS),
        hop_slide_seconds=_env_int("HOP_SLIDE_SECONDS", DEFAULT_HOP_SLIDE_SECONDS),
        watermark_delay_seconds=_env_int("WATERMARK_DELAY_SECONDS", DEFAULT_WATERMARK_DELAY_SECONDS),
        sql_engine=_env("SQL_ENGINE", "sqlite").lower(),
    )
