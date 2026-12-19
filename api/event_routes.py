"""Event payload inspection and nearest same-service log context."""

import asyncio
from datetime import timedelta, timezone
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query
from qdrant_client.models import (
    DatetimeRange, Direction, FieldCondition, Filter, HasIdCondition,
    MatchValue, OrderBy, PayloadSchemaType, IsEmptyCondition, PayloadField,
)

from shared.events import parse_timestamp
from shared.partitions import partition_keys_for_window


def event_record(point, collection):
    payload = point.payload or {}
    return {"id": str(point.id), "collection": collection, **{
        key: payload.get(key) for key in
        ("event_id", "message", "timestamp", "service", "source", "severity", "template_hash", "raw")
    }}


def create_event_router(state, settings):
    router = APIRouter()
    indexed = set()

    @router.get("/events/{event_id}")
    async def event_details(
        event_id: UUID, collection: str = Query(min_length=1, max_length=128),
        context_limit: int = Query(default=10, ge=1, le=50),
        window_seconds: int = Query(default=300, ge=1, le=3600),
    ):
        available = {c.name for c in (await state.qdrant.get_collections()).collections
                     if c.name == settings.qdrant_collection_prefix or
                     c.name.startswith(settings.qdrant_collection_prefix + "_")}
        if collection not in available:
            raise HTTPException(404, "Event collection not found")
        points = await state.qdrant.retrieve(collection_name=collection, ids=[str(event_id)],
                                             with_payload=True, with_vectors=False)
        if not points:
            raise HTTPException(404, "Event not found")
        point = points[0]
        record = event_record(point, collection)
        try:
            timestamp = parse_timestamp(record["timestamp"]).astimezone(timezone.utc)
        except ValueError as exc:
            raise HTTPException(422, "Stored event has an invalid timestamp") from exc
        start, end = timestamp - timedelta(seconds=window_seconds), timestamp + timedelta(seconds=window_seconds)
        names = {f"{settings.qdrant_collection_prefix}_{key}" for key in
                 partition_keys_for_window(window_seconds * 2 / 3600,
                                           settings.partition_granularity, now=end)}
        names.update([settings.qdrant_collection_prefix, collection])
        names = sorted(names & available)
        source_filter = (FieldCondition(key="source", match=MatchValue(value=record["source"]))
                         if record["source"] else Filter(should=[
                             FieldCondition(key="source", match=MatchValue(value="unknown")),
                             IsEmptyCondition(is_empty=PayloadField(key="source")),
                         ]))

        async def neighbors(name, before):
            bounds = DatetimeRange(gte=start, lte=timestamp) if before else DatetimeRange(gt=timestamp, lte=end)
            found, _ = await state.qdrant.scroll(
                collection_name=name, scroll_filter=Filter(must=[
                    FieldCondition(key="service", match=MatchValue(value=record["service"])),
                    source_filter,
                    FieldCondition(key="timestamp", range=bounds),
                ], must_not=[HasIdCondition(has_id=[str(event_id)])]),
                order_by=OrderBy(key="timestamp", direction=Direction.DESC if before else Direction.ASC),
                limit=context_limit, with_payload=True, with_vectors=False,
            )
            return [event_record(p, name) for p in found]

        # Create each partition's timestamp index once before parallel reads.
        for name in names:
            if name not in indexed:
                await state.qdrant.create_payload_index(collection_name=name, field_name="timestamp",
                    field_schema=PayloadSchemaType.DATETIME, wait=True)
                indexed.add(name)
        batches = await asyncio.gather(*(neighbors(name, side) for side in (True, False) for name in names))
        count = len(names)

        def nearest(groups, before):
            unique = {r["id"]: r for batch in groups for r in batch}
            rows = sorted(unique.values(), key=lambda r: (parse_timestamp(r["timestamp"]), r["id"]))
            return rows[-context_limit:] if before else rows[:context_limit]

        return {"event": record, "before": nearest(batches[:count], True),
                "after": nearest(batches[count:], False), "window_seconds": window_seconds}

    return router
