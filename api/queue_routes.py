"""Inspect retry/DLQ history and idempotently replay selected DLQ entries."""

import json
from datetime import datetime, timezone
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Query
from pydantic import AfterValidator, BaseModel, Field

from shared.events import event_uuid, redis_fields_to_event
from shared.streams import replay_dlq

def validate_stream_id(value):
    if any(int(part) > 2**64 - 1 for part in value.split("-")):
        raise ValueError("stream ID components must fit unsigned 64-bit integers")
    return value


StreamID = Annotated[str, Field(pattern=r"^[0-9]{1,20}-[0-9]{1,20}$"),
                     AfterValidator(validate_stream_id)]


class ReplayRequest(BaseModel):
    ids: list[StreamID] = Field(min_length=1, max_length=50)


def id_tuple(value):
    return tuple(map(int, value.split("-")))


def create_queue_router(state, settings):
    router = APIRouter()

    @router.get("/queues/{queue}")
    async def list_queue(queue: Literal["retry", "dlq"],
                         cursor: StreamID | None = Query(default=None),
                         limit: int = Query(default=25, ge=1, le=100)):
        key = settings.retry_stream_key if queue == "retry" else settings.dlq_stream_key
        entries = await state.redis.xrevrange(key, max=f"({cursor}" if cursor else "+", count=limit + 1)
        has_more = len(entries) > limit
        entries = entries[:limit]
        group = None
        if queue == "retry" and await state.redis.exists(key):
            groups = await state.redis.xinfo_groups(key)
            group = next((g for g in groups if g["name"] == settings.retry_consumer_group), None)
        markers = await state.redis.hmget(settings.dlq_replay_key, [mid for mid, _ in entries]) if entries and queue == "dlq" else []
        items = []
        for index, (mid, fields) in enumerate(entries):
            status = "queued"
            replay_id = markers[index] if markers else None
            if queue == "dlq":
                status = "replayed" if replay_id else "failed"
            elif group and id_tuple(mid) <= id_tuple(group["last-delivered-id"]):
                pending = await state.redis.xpending_range(key, settings.retry_consumer_group, mid, mid, 1)
                status = "pending" if pending else "completed"
            try:
                raw = json.loads(fields.get("raw", "null"))
            except (ValueError, TypeError):
                raw = fields.get("raw")
            items.append({"id": mid, "status": status, "replay_stream_id": replay_id,
                          "fields": fields, "raw": raw})
        return {"items": items, "total_entries": await state.redis.xlen(key),
                "pending": group["pending"] if group else 0,
                "undelivered": group.get("lag") if group else (await state.redis.xlen(key) if queue == "retry" else 0),
                "next_cursor": entries[-1][0] if entries and has_more else None}

    @router.post("/queues/dlq/replay")
    async def replay(req: ReplayRequest):
        results = []
        for mid in dict.fromkeys(req.ids):
            entries = await state.redis.xrange(settings.dlq_stream_key, min=mid, max=mid, count=1)
            if not entries:
                results.append({"id": mid, "status": "not_found"})
                continue
            fields = entries[0][1]
            try:
                event = redis_fields_to_event(fields)
                event_uuid(event["id"])
                if not event["message"] or not isinstance(event["raw"], dict):
                    raise ValueError("event must have a message and an object raw payload")
            except (KeyError, ValueError, TypeError, OverflowError, OSError) as exc:
                results.append({"id": mid, "status": "invalid", "error": str(exc)})
                continue
            clean = {key: fields[key] for key in ("id", "timestamp", "service", "severity", "message")}
            clean.update(source=fields.get("source", "unknown"), raw=fields.get("raw", "{}"),
                         retry_count="0", replay_of=mid,
                         replayed_at=datetime.now(timezone.utc).isoformat())
            status, stream_id = await replay_dlq(state.redis, settings.dlq_stream_key,
                settings.redis_stream_key, settings.dlq_replay_key, mid, clean, settings.stream_max_len)
            results.append({"id": mid, "status": {0: "not_found", 1: "replayed", 2: "already_replayed", 3: "full"}[status],
                            "stream_id": stream_id or None})
        return {"results": results}

    return router
