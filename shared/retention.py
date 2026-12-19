"""Bounded retention with pending-safe stream cleanup and replay-marker parity."""

from datetime import datetime, timedelta, timezone
import json
import re
import time
import uuid

from shared.streams import SAFE_ADMISSION

TRIM_ACKNOWLEDGED = SAFE_ADMISSION + """
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local groups = redis.call('XINFO', 'GROUPS', KEYS[1])
if #groups == 0 then return 0 end
local boundary = ARGV[1]
for _, group in ipairs(groups) do
    local name, delivered
    for i = 1, #group, 2 do
        if group[i] == 'name' then name = group[i + 1] end
        if group[i] == 'last-delivered-id' then delivered = group[i + 1] end
    end
    local pending = redis.call('XPENDING', KEYS[1], name, '-', '+', 1)
    local safe = delivered
    if #pending > 0 and less(pending[1][1], safe) then safe = pending[1][1] end
    if less(safe, boundary) then boundary = safe end
end
return redis.call('XTRIM', KEYS[1], 'MINID', boundary)
"""

PRUNE_DLQ = """
if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
local entries = redis.call('XRANGE', KEYS[1], '-', '(' .. ARGV[1], 'COUNT', 256)
for _, entry in ipairs(entries) do
    redis.call('XDEL', KEYS[1], entry[1])
    redis.call('HDEL', KEYS[2], entry[1])
end
return #entries
"""

PRUNE_ORPHAN_MARKERS = """
for i = 1, #ARGV do
    if #redis.call('XRANGE', KEYS[1], ARGV[i], ARGV[i], 'COUNT', 1) == 0 then
        redis.call('HDEL', KEYS[2], ARGV[i])
    end
end
return 1
"""

RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""


def expired_partitions(names, prefix, retention_hours, now):
    """Select only whole expired UTC buckets with strictly recognized names."""
    cutoff = now.astimezone(timezone.utc) - timedelta(hours=retention_hours)
    expired = []
    for name in names:
        match = re.fullmatch(re.escape(prefix) + r"_(\d{8}|\d{10})", name)
        if not match:
            continue
        value = match.group(1)
        fmt, duration = ("%Y%m%d", timedelta(days=1)) if len(value) == 8 else ("%Y%m%d%H", timedelta(hours=1))
        try:
            start = datetime.strptime(value, fmt).replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        if start + duration <= cutoff:
            expired.append(name)
    return expired


class Retainer:
    def __init__(self, redis, qdrant, settings):
        self.redis, self.qdrant, self.settings = redis, qdrant, settings
        self.cursors = {}

    async def prune_hash(self, key, cutoff, *, divisor=1):
        cursor, entries = await self.redis.hscan(key, cursor=self.cursors.get(key, 0), count=256)
        self.cursors[key] = cursor
        stale = []
        for field in entries:
            try:
                stamp = int(field.split(":", 1)[0]) * divisor
            except ValueError:
                continue
            if stamp < cutoff:
                stale.append(field)
        if stale:
            await self.redis.hdel(key, *stale)
        return len(stale)

    async def sweep(self, *, dry_run=False, now=None):
        now = now or datetime.now(timezone.utc)
        s = self.settings
        names = [c.name for c in (await self.qdrant.get_collections()).collections]
        expired = expired_partitions(names, s.qdrant_collection_prefix, s.log_retention_hours, now)
        if dry_run:
            return {"dry_run": True, "partitions": expired, "redis_cleanup": "not executed"}
        lock_key = f"{s.metrics_prefix}:retention:lock"
        token = uuid.uuid4().hex
        if not await self.redis.set(lock_key, token, nx=True, ex=600):
            return {"locked": True, "partitions": []}
        result = {"partitions": [], "trimmed_stream_entries": 0, "expired_dlq_entries": 0}
        try:
            for name in expired:
                # Another sweeper can only race if its lease outlives 10 minutes.
                if await self.qdrant.collection_exists(name):
                    await self.qdrant.delete_collection(name)
                result["partitions"].append(name)
            if s.qdrant_collection_prefix in names:
                from qdrant_client.models import DatetimeRange, FieldCondition, Filter, FilterSelector
                await self.qdrant.delete(collection_name=s.qdrant_collection_prefix,
                    points_selector=FilterSelector(filter=Filter(must=[FieldCondition(key="timestamp",
                        range=DatetimeRange(lt=now - timedelta(hours=s.log_retention_hours)))])), wait=True)
            for stream, hours in [(s.redis_stream_key, s.raw_history_hours),
                                  (s.retry_stream_key, s.retry_history_hours)]:
                cutoff = str(int((now.timestamp() - hours * 3600) * 1000)) + "-0"
                result["trimmed_stream_entries"] += await self.redis.eval(TRIM_ACKNOWLEDGED, 1, stream, cutoff)
            dlq_cutoff = str(int((now.timestamp() - s.dlq_history_hours * 3600) * 1000)) + "-0"
            result["expired_dlq_entries"] = await self.redis.eval(PRUNE_DLQ, 2,
                s.dlq_stream_key, s.dlq_replay_key, dlq_cutoff)
            cursor, markers = await self.redis.hscan(s.dlq_replay_key,
                cursor=self.cursors.get(s.dlq_replay_key, 0), count=256)
            self.cursors[s.dlq_replay_key] = cursor
            if markers:
                await self.redis.eval(PRUNE_ORPHAN_MARKERS, 2,
                    s.dlq_stream_key, s.dlq_replay_key, *markers)
            cutoff = now.timestamp() - s.stats_retention_hours * 3600
            await self.prune_hash(f"{s.metrics_prefix}:ingestion", cutoff, divisor=60)
            await self.prune_hash(f"{s.metrics_prefix}:embed_latency", cutoff)
            # Retire the old unbounded hashes/sets during rolling cache migration.
            for key in [s.vector_cache_key, s.dedup_set_key, f"{s.metrics_prefix}:dedup_hits"]:
                await self.redis.expire(key, s.vector_cache_ttl_seconds, nx=True)
            await self.redis.set(f"{s.metrics_prefix}:retention:last_run", json.dumps(result), ex=86400)
            return result
        finally:
            await self.redis.eval(RELEASE_LOCK, 1, lock_key, token)
