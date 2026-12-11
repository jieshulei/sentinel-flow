"""Shared time, identity and retry rules for the event and delivery ledgers."""

import hashlib
import json
from datetime import UTC, datetime, timedelta

BACKOFF_SECONDS = (5, 15, 60, 300, 900, 1800)


def utc(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("Timestamps must have an explicit UTC offset")
    return value.astimezone(UTC)


def stamp(value: datetime) -> str:
    return utc(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def digest(value: object) -> str:
    raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def backoff_for_attempt(attempt_no: int) -> timedelta:
    index = max(0, min(attempt_no - 1, len(BACKOFF_SECONDS) - 1))
    return timedelta(seconds=BACKOFF_SECONDS[index])
