"""Stream processor — deduplication, embedding, and time-partitioned Qdrant indexing."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import time
import uuid
from functools import partial
from datetime import datetime, timezone
from typing import Any

import redis.asyncio as aioredis
from fastembed import SparseTextEmbedding
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import (
    Distance,
    PointStruct,
    SparseIndexParams,
    SparseVector,
    SparseVectorParams,
    VectorParams,
)
from sentence_transformers import SentenceTransformer

from shared.events import InvalidEvent, delivery_metadata, event_uuid, redis_fields_to_event
from shared.embeddings import dense_cache_key
from shared.partitions import collection_name
from shared.templates import extract_template
from shared.streams import move_pending
from shared.metrics import acknowledge_processed
from shared.retention import Retainer
from qdrant_client.http.exceptions import UnexpectedResponse
from shared.settings import ConnectionSettings

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [processor] %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def template_hash(template: str) -> str:
    return hashlib.md5(template.encode()).hexdigest()


def event_id_to_uuid(event_id: str) -> str:
    return event_uuid(event_id)


class Settings(ConnectionSettings):
    consumer_name: str = Field(default_factory=lambda: f"processor-{uuid.uuid4().hex[:12]}")
    batch_size: int = Field(default=50, gt=0, le=1000)
    embed_batch_size: int = Field(default=32, ge=1, le=256)
    max_retries: int = Field(default=5, ge=0, le=20)
    pending_idle_ms: int = Field(default=300_000, gt=0)
    dedup_set_key: str = "seen:templates"
    vector_cache_key: str = "cache:vectors"
    retention_enabled: bool = True
    retention_interval_seconds: int = Field(default=300, ge=10)
    log_retention_hours: int = Field(default=720, ge=1)
    raw_history_hours: int = Field(default=24, ge=1)
    retry_history_hours: int = Field(default=168, ge=1)
    dlq_history_hours: int = Field(default=720, ge=1)
    stats_retention_hours: int = Field(default=2, ge=1)
    vector_cache_ttl_seconds: int = Field(default=86400, ge=60)


class Processor:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.redis: aioredis.Redis | None = None
        self.qdrant: AsyncQdrantClient | None = None
        self.dense_model: SentenceTransformer | None = None
        self.sparse_model: SparseTextEmbedding | None = None
        self.total_processed = 0
        self.dedup_hits = 0
        self._known_collections: set[str] = set()
        self._claim_cursors: dict[str, str] = {}
        self._pending_cursors: dict[str, str] = {}

    async def connect(self) -> None:
        self.redis = aioredis.from_url(
            self.settings.redis_url, decode_responses=True,
            socket_connect_timeout=self.settings.redis_connect_timeout_seconds,
            socket_timeout=self.settings.redis_socket_timeout_seconds,
        )
        await self.redis.ping()

        self.qdrant = AsyncQdrantClient(url=self.settings.qdrant_url, timeout=self.settings.qdrant_timeout_seconds)

        loop = asyncio.get_event_loop()
        self.dense_model = await loop.run_in_executor(
            None, SentenceTransformer, self.settings.embedding_model
        )
        self.sparse_model = await loop.run_in_executor(
            None,
            partial(SparseTextEmbedding, model_name=self.settings.sparse_model),
        )
        logger.info("Models loaded")

        await self.ensure_consumer_groups()

    async def ensure_consumer_group(self, stream_key: str, group: str) -> None:
        assert self.redis is not None
        try:
            await self.redis.xgroup_create(stream_key, group, id="0", mkstream=True)
            logger.info("Created consumer group '%s' on '%s'", group, stream_key)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def ensure_consumer_groups(self) -> None:
        await self.ensure_consumer_group(
            self.settings.redis_stream_key, self.settings.consumer_group
        )
        await self.ensure_consumer_group(
            self.settings.retry_stream_key, self.settings.retry_consumer_group
        )

    async def ensure_collection(self, name: str) -> None:
        assert self.qdrant is not None
        if name in self._known_collections:
            return

        collections = await self.qdrant.get_collections()
        existing = {c.name for c in collections.collections}
        if name not in existing:
            await self.qdrant.create_collection(
                collection_name=name,
                vectors_config={
                    "dense": VectorParams(size=384, distance=Distance.COSINE),
                },
                sparse_vectors_config={
                    "sparse": SparseVectorParams(
                        index=SparseIndexParams(on_disk=False)
                    ),
                },
            )
            logger.info("Created Qdrant collection '%s'", name)

        self._known_collections.add(name)

    async def get_cached_vector(self, cache_key: str) -> list[float] | None:
        assert self.redis is not None
        key = f"{self.settings.vector_cache_key}:v2:{cache_key}"
        cached = await self.redis.get(key)
        if cached:
            try:
                vector = json.loads(cached)
                dimension = self.dense_model.get_sentence_embedding_dimension() if self.dense_model else None
                if not isinstance(vector, list) or not vector or not all(isinstance(v, (int, float)) and math.isfinite(v) for v in vector):
                    raise ValueError("invalid cached vector")
                if dimension is not None and len(vector) != dimension:
                    raise ValueError("cached vector dimension mismatch")
                return vector
            except (ValueError, TypeError):
                await self.redis.delete(key)
                logger.warning("Discarded corrupt embedding cache entry")
        return None

    async def cache_vector(self, cache_key: str, vector: list[float]) -> None:
        assert self.redis is not None
        await self.redis.set(f"{self.settings.vector_cache_key}:v2:{cache_key}",
                             json.dumps(vector), ex=self.settings.vector_cache_ttl_seconds)

    def embed_dense_batch(self, texts: list[str]) -> list[list[float]]:
        assert self.dense_model is not None
        vectors = self.dense_model.encode(
            texts, batch_size=self.settings.embed_batch_size
        )
        return [v.tolist() for v in vectors]

    def embed_sparse(self, text: str) -> SparseVector:
        assert self.sparse_model is not None
        result = list(self.sparse_model.embed([text]))[0]
        return SparseVector(
            indices=result.indices.tolist(),
            values=result.values.tolist(),
        )

    async def enqueue_retry(
        self,
        stream_key: str,
        group: str,
        messages: list[tuple[str, dict[str, str]]],
        failure_reason: str | None = None,
    ) -> None:
        assert self.redis is not None

        for msg_id, fields in messages:
            fields = dict(fields)
            fields.setdefault("original_msg_id", msg_id)
            if failure_reason:
                fields["last_error"] = failure_reason[:2000]
                fields["failed_at"] = datetime.now(timezone.utc).isoformat()
            retry_count = int(fields.get("retry_count", "0")) + 1
            if retry_count > self.settings.max_retries:
                dlq_fields = dict(fields)
                dlq_fields["retry_count"] = str(retry_count)
                dlq_fields["failed_from"] = stream_key
                moved = await move_pending(
                    self.redis, stream_key, self.settings.dlq_stream_key, group,
                    msg_id, self.settings.consumer_name, dlq_fields,
                )
                if moved:
                    await self.redis.hincrby(f"{self.settings.metrics_prefix}:dlq_total", "count", 1)
                    logger.warning(
                        "Moved message to DLQ after %d attempts (id=%s)",
                        retry_count,
                        fields.get("id", "?"),
                    )
            else:
                retry_fields = dict(fields)
                retry_fields["retry_count"] = str(retry_count)
                retry_fields["retry_after"] = str(
                    int(time.time()) + min(2 ** retry_count, 60)
                )
                moved = await move_pending(
                    self.redis, stream_key, self.settings.retry_stream_key, group,
                    msg_id, self.settings.consumer_name, retry_fields,
                )
                if moved:
                    await self.redis.hincrby(f"{self.settings.metrics_prefix}:retry_total", "count", 1)

    async def process_batch(self, messages: list[tuple[str, dict[str, str]]], events=None) -> dict:
        assert self.redis is not None and self.qdrant is not None

        events = events if events is not None else [redis_fields_to_event(fields) for _, fields in messages]
        templates = [
            extract_template(e["message"], e.get("source", "unknown")) for e in events
        ]
        tmpl_hashes = [template_hash(t) for t in templates]

        # Templates group events, but only identical full messages may share
        # dense vectors. The versioned/model-specific keys also bypass vectors
        # written by the old template-based cache.
        cache_keys = [
            dense_cache_key(e["message"], self.settings.embedding_model)
            for e in events
        ]
        needs_embed: list[tuple[int, str, str]] = []
        dense_vectors: list[list[float] | None] = [None] * len(events)
        cache_hits: set[int] = set()

        for i, (event, cache_key) in enumerate(zip(events, cache_keys)):
            cached = await self.get_cached_vector(cache_key)
            if cached is not None:
                dense_vectors[i] = cached
                cache_hits.add(i)
            else:
                needs_embed.append((i, event["message"], cache_key))

        if needs_embed:
            unique: dict[str, tuple[str, list[int]]] = {}
            for idx, message, cache_key in needs_embed:
                if cache_key not in unique:
                    unique[cache_key] = (message, [])
                unique[cache_key][1].append(idx)

            texts = [v[0] for v in unique.values()]
            loop = asyncio.get_event_loop()
            t0 = time.perf_counter()
            embedded = await loop.run_in_executor(
                None, self.embed_dense_batch, texts
            )
            embed_ms = (time.perf_counter() - t0) * 1000
            await self.redis.hset(
                f"{self.settings.metrics_prefix}:embed_latency",
                f"{int(time.time())}:{uuid.uuid4().hex}",
                f"{embed_ms:.2f}",
            )

            for (cache_key, (_, indices)), vec in zip(unique.items(), embedded):
                await self.cache_vector(cache_key, vec)
                for idx in indices:
                    dense_vectors[idx] = vec

        points_by_collection: dict[str, list[PointStruct]] = {}
        for event, tmpl, th, dense in zip(events, templates, tmpl_hashes, dense_vectors):
            if dense is None:
                continue

            ts: datetime = event["timestamp"]
            coll = collection_name(
                self.settings.qdrant_collection_prefix,
                ts,
                self.settings.partition_granularity,
            )
            await self.ensure_collection(coll)

            sparse = self.embed_sparse(event["message"])
            point = PointStruct(
                id=event_id_to_uuid(event["id"]),
                vector={"dense": dense, "sparse": sparse},
                payload={
                    "timestamp": ts.isoformat(),
                    "partition": collection_name(
                        self.settings.qdrant_collection_prefix,
                        ts,
                        self.settings.partition_granularity,
                    ).removeprefix(f"{self.settings.qdrant_collection_prefix}_"),
                    "service": event["service"],
                    "severity": event["severity"],
                    "message": event["message"],
                    "source": event.get("source", "unknown"),
                    "template_hash": th,
                    "event_id": event["id"],
                    "raw": event["raw"],
                },
            )
            points_by_collection.setdefault(coll, []).append(point)

        for coll, points in points_by_collection.items():
            try:
                await self.qdrant.upsert(collection_name=coll, points=points, wait=True)
            except UnexpectedResponse as exc:
                if exc.status_code != 404:
                    raise
                self._known_collections.discard(coll)
                await self.ensure_collection(coll)
                await self.qdrant.upsert(collection_name=coll, points=points, wait=True)

        return {mid: {"cache_hit": i in cache_hits,
                       "run_id": event["raw"].get("_benchmark_run")}
                for i, ((mid, _), event) in enumerate(zip(messages, events))}

    async def read_batch(
        self,
        stream_key: str,
        group: str,
        *,
        retry_mode: bool = False,
    ) -> list[tuple[str, dict[str, str]]]:
        assert self.redis is not None
        messages: dict[str, dict[str, str]] = {}
        # Deferred retries stay pending until due; scan our pending history in
        # bounded pages rather than acknowledging/reinserting future messages.
        if retry_mode:
            pending = await self.redis.xreadgroup(
                groupname=group, consumername=self.settings.consumer_name,
                streams={stream_key: self._pending_cursors.get(stream_key, "0")},
                count=self.settings.batch_size,
            )
            entries = [entry for _, batch in pending for entry in batch]
            self._pending_cursors[stream_key] = entries[-1][0] if entries else "0"
            messages.update(entries)

        cursor, recovered, *_ = await self.redis.xautoclaim(
            stream_key, group, self.settings.consumer_name,
            min_idle_time=self.settings.pending_idle_ms,
            start_id=self._claim_cursors.get(stream_key, "0-0"),
            count=self.settings.batch_size,
        )
        self._claim_cursors[stream_key] = cursor
        messages.update(recovered)
        result = await self.redis.xreadgroup(
            groupname=group,
            consumername=self.settings.consumer_name,
            streams={stream_key: ">"},
            count=self.settings.batch_size,
            block=None if retry_mode or messages else 1000,
        )
        for _, entries in result:
            messages.update(entries)
        now = int(time.time())
        ready = []
        for msg_id, fields in messages.items():
            try:
                due = delivery_metadata(fields)[1]
            except InvalidEvent:
                due = 0  # Let handle_batch quarantine malformed delivery metadata.
            if not retry_mode or due <= now:
                ready.append((msg_id, fields))
        return ready

    async def quarantine(self, stream_key, group, message, reason):
        msg_id, original = message
        fields = dict(original or {})
        fields.update(last_error=reason[:2000], failed_at=datetime.now(timezone.utc).isoformat(),
                      failed_from=stream_key, invalid_event="1")
        fields.setdefault("original_msg_id", msg_id)
        moved = await move_pending(self.redis, stream_key, self.settings.dlq_stream_key,
                                   group, msg_id, self.settings.consumer_name, fields)
        if moved:
            await self.redis.hincrby(f"{self.settings.metrics_prefix}:dlq_total", "count", 1)
            logger.warning("Quarantined invalid event %s: %s", msg_id, reason)

    async def handle_batch(
        self,
        stream_key: str,
        group: str,
        messages: list[tuple[str, dict[str, str]]],
    ) -> None:
        assert self.redis is not None
        valid, events = [], []
        for message in messages:
            try:
                delivery_metadata(message[1])
                event = redis_fields_to_event(message[1])
            except InvalidEvent as exc:
                await self.quarantine(stream_key, group, message, f"InvalidEvent: {exc}")
                continue
            valid.append(message)
            events.append(event)
        if valid:
            await self.process_valid_batch(stream_key, group, valid, events)

    async def process_valid_batch(self, stream_key, group, messages, events):
        try:
            completed = await self.process_batch(messages, events=events)
        except Exception as exc:
            record_error = (isinstance(exc, (ValueError, TypeError)) or
                            isinstance(exc, UnexpectedResponse) and exc.status_code in {400, 413, 422})
            if record_error:
                if len(messages) > 1:
                    midpoint = len(messages) // 2
                    await self.process_valid_batch(stream_key, group, messages[:midpoint], events[:midpoint])
                    await self.process_valid_batch(stream_key, group, messages[midpoint:], events[midpoint:])
                else:
                    await self.quarantine(stream_key, group, messages[0], f"{type(exc).__name__}: {exc}")
                return
            logger.exception(
                "Batch processing failed (%d messages), enqueueing retry",
                len(messages),
            )
            await self.enqueue_retry(stream_key, group, messages,
                                     failure_reason=f"{type(exc).__name__}: {exc}")
            await asyncio.sleep(1)
            return
        # Index writes succeeded. A Redis acknowledgment outage leaves work
        # pending for recovery, rather than manufacturing another retry copy.
        for msg_id, _ in messages:
            info = completed.get(msg_id, {}) if isinstance(completed, dict) else {}
            acked = await acknowledge_processed(self.redis, stream_key, group,
                self.settings.consumer_name, msg_id, info.get("cache_hit", False),
                info.get("run_id"), self.settings.metrics_prefix)
            if acked:
                self.total_processed += 1
                self.dedup_hits += int(info.get("cache_hit", False))

    async def consume_once(self) -> None:
        # Process both queues on each turn so retries cannot starve new logs.
        for stream, group, retry_mode in [
            (self.settings.retry_stream_key, self.settings.retry_consumer_group, True),
            (self.settings.redis_stream_key, self.settings.consumer_group, False),
        ]:
            batch = await self.read_batch(stream, group, retry_mode=retry_mode)
            if batch:
                await self.handle_batch(stream, group, batch)

    async def maintenance_loop(self) -> None:
        retainer = Retainer(self.redis, self.qdrant, self.settings)
        while True:
            try:
                result = await retainer.sweep()
                self._known_collections.difference_update(result.get("partitions", []))
                logger.info("Retention sweep: %s", result)
            except Exception:
                logger.exception("Retention sweep failed; will retry")
            await asyncio.sleep(self.settings.retention_interval_seconds)

    async def run(self) -> None:
        await self.connect()
        logger.info("Processor started, waiting for events...")

        maintenance = asyncio.create_task(self.maintenance_loop()) if self.settings.retention_enabled else None
        try:
            await self.consume_forever()
        finally:
            if maintenance:
                maintenance.cancel()
                await asyncio.gather(maintenance, return_exceptions=True)

    async def consume_forever(self) -> None:
        while True:
            try:
                await self.consume_once()
            except aioredis.RedisError:
                logger.exception("Redis unavailable; pending work will be recovered")
                await asyncio.sleep(1)
                continue

            if self.total_processed and self.total_processed % 500 == 0:
                ratio = (
                    self.dedup_hits / self.total_processed * 100
                    if self.total_processed
                    else 0
                )
                logger.info(
                    "processed=%d dedup=%.1f%%",
                    self.total_processed,
                    ratio,
                )


async def main() -> None:
    settings = Settings()
    processor = Processor(settings)
    try:
        await processor.run()
    finally:
        if processor.redis:
            await processor.redis.aclose()
        if processor.qdrant:
            await processor.qdrant.close()


if __name__ == "__main__":
    asyncio.run(main())
