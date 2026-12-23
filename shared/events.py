"""Common log event schema used across ingester, processor, and API."""

from __future__ import annotations

import json
import math
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass
class LogEvent:
    id: str
    timestamp: datetime
    service: str
    severity: str
    message: str
    source: str
    raw: dict[str, Any]


class InvalidEvent(ValueError):
    """A permanent record/schema error that should not retry a whole batch."""


def delivery_metadata(fields):
    if not isinstance(fields, dict):
        raise InvalidEvent("stream entry is missing")
    values = []
    for name, maximum in [("retry_count", 100000), ("retry_after", 4102444800)]:
        value = fields.get(name, "0")
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,10}", value) or int(value) > maximum:
            raise InvalidEvent(f"invalid {name}")
        values.append(int(value))
    return tuple(values)


def parse_timestamp(ts: Any) -> datetime:
    if isinstance(ts, datetime):
        parsed = ts
    elif isinstance(ts, (int, float)) and not isinstance(ts, bool):
        if not math.isfinite(ts):
            raise ValueError("timestamp must be finite")
        try:
            parsed = datetime.fromtimestamp(ts, tz=timezone.utc)
        except (ValueError, OverflowError, OSError) as exc:
            raise ValueError("timestamp is outside the supported range") from exc
    elif isinstance(ts, str) and ts.strip():
        parsed = datetime.fromisoformat(ts.strip().replace("Z", "+00:00"))
    else:
        raise ValueError("timestamp must be an ISO datetime or Unix seconds")
    return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def event_uuid(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("event id must be a UUID or hexadecimal digest")
    if re.fullmatch(r"[0-9a-fA-F]{64}", value):
        return str(uuid.UUID(value[:32]))
    if re.fullmatch(r"[0-9a-fA-F]{32}|[0-9a-fA-F-]{36}", value):
        return str(uuid.UUID(value))
    raise ValueError("event id must be a UUID or 64-character hexadecimal digest")


def validate_log_event(event: LogEvent) -> LogEvent:
    event_uuid(event.id)
    for label, value, maximum in [("message", event.message, 65536),
                                   ("service", event.service, 256), ("source", event.source, 64)]:
        if not isinstance(value, str) or not value.strip() or len(value) > maximum:
            raise ValueError(f"{label} must contain 1–{maximum} characters")
    if event.severity not in {"DEBUG", "INFO", "WARN", "ERROR"}:
        raise ValueError("unsupported severity")
    if not isinstance(event.raw, dict):
        raise ValueError("raw must be a JSON object")
    json.dumps(event.raw, allow_nan=False)
    event.timestamp = parse_timestamp(event.timestamp)
    return event


def event_to_redis_fields(event: LogEvent) -> dict[str, str]:
    event = validate_log_event(event)
    return {
        "id": event.id,
        "timestamp": event.timestamp.isoformat(),
        "service": event.service,
        "severity": event.severity,
        "message": event.message,
        "source": event.source,
        "raw": json.dumps(event.raw),
    }


def redis_fields_to_event(fields: dict[str, str]) -> dict[str, Any]:
    try:
        event = validate_log_event(LogEvent(id=fields["id"], timestamp=parse_timestamp(fields["timestamp"]),
            service=fields["service"], severity=fields["severity"], message=fields["message"],
            source=fields.get("source", "unknown"), raw=json.loads(fields.get("raw", "{}"))))
    except (KeyError, ValueError, TypeError, OverflowError, OSError) as exc:
        raise InvalidEvent(str(exc)) from exc
    return {key: getattr(event, key) for key in ("id", "timestamp", "service", "severity", "message", "source", "raw")}
