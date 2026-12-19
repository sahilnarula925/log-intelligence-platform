"""HTTP webhook ingest — push any JSON log line into the pipeline."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from datetime import datetime, timezone
from typing import Any
from collections.abc import Awaitable, Callable

from aiohttp import web

from shared.events import LogEvent, parse_timestamp, validate_log_event
from shared.streams import StreamFull

logger = logging.getLogger(__name__)


def normalize_webhook_payload(raw: dict[str, Any]) -> LogEvent:
    if not isinstance(raw.get("message"), str):
        raise ValueError("message must be a string")
    message = raw["message"].strip()
    if not message:
        raise ValueError("message is required")

    ts = raw.get("timestamp", datetime.now(timezone.utc))
    service = raw.get("service", "webhook")
    if not isinstance(service, str):
        raise ValueError("service must be a string")
    service = service.strip()
    severity = raw.get("severity", "INFO")
    if not isinstance(severity, str):
        raise ValueError("severity must be a string")
    severity = severity.upper()
    if severity not in {"INFO", "WARN", "ERROR", "DEBUG"}:
        raise ValueError("unsupported severity")

    timestamp = parse_timestamp(ts)
    event_id = hashlib.sha256(
        json.dumps(["webhook", service, severity, message, timestamp.isoformat()]).encode()
    ).hexdigest()
    formatted = f"[{severity}] {service}: {message}"

    return validate_log_event(LogEvent(
        id=event_id,
        timestamp=timestamp,
        service=service,
        severity=severity,
        message=formatted,
        source="webhook",
        raw=raw,
    ))


class WebhookSource:
    """Acknowledge HTTP requests only after the supplied durable writer returns."""

    name = "webhook"

    def __init__(self, host: str, port: int,
                 write_event: Callable[[LogEvent], Awaitable[None]],
                 max_inflight: int = 100, write_timeout: float = 10.0) -> None:
        self.host = host
        self.port = port
        self.write_event = write_event
        self.max_inflight = max_inflight
        self.write_timeout = write_timeout
        self._inflight = 0
        self._runner: web.AppRunner | None = None

    async def _handle_ingest(self, request: web.Request) -> web.Response:
        try:
            payload = await request.json()
        except json.JSONDecodeError:
            return web.json_response({"error": "invalid JSON"}, status=400)

        if not isinstance(payload, dict):
            return web.json_response({"error": "body must be a JSON object"}, status=400)

        try:
            event = normalize_webhook_payload(payload)
        except (ValueError, TypeError, OverflowError, OSError) as exc:
            return web.json_response({"error": str(exc)}, status=400)

        if self._inflight >= self.max_inflight:
            return web.json_response({"error": "too many ingestion requests"},
                                     status=429, headers={"Retry-After": "1"})
        self._inflight += 1
        try:
            await asyncio.wait_for(self.write_event(event), self.write_timeout)
        except StreamFull as exc:
            return web.json_response({"error": str(exc)}, status=429,
                                     headers={"Retry-After": "1"})
        except Exception:
            logger.exception("[webhook] durable write failed")
            return web.json_response({"error": "ingestion unavailable; retry later"},
                                     status=503, headers={"Retry-After": "1"})
        finally:
            self._inflight -= 1
        return web.json_response({"status": "accepted", "id": event.id}, status=202)

    async def _handle_health(self, _request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "source": "webhook"})

    async def start_server(self) -> None:
        app = web.Application()
        app.router.add_post("/ingest", self._handle_ingest)
        app.router.add_get("/health", self._handle_health)
        self._runner = web.AppRunner(app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()
        logger.info("[webhook] listening on http://%s:%d/ingest", self.host, self.port)

    async def stop_server(self) -> None:
        if self._runner:
            await self._runner.cleanup()

    async def run(self) -> None:
        await self.start_server()
        try:
            await asyncio.Event().wait()
        finally:
            await self.stop_server()
