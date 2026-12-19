import os
import time
import unittest
import uuid
import redis.asyncio as aioredis
from shared.retention import PRUNE_DLQ, PRUNE_ORPHAN_MARKERS, TRIM_ACKNOWLEDGED
from processor.main import Processor, Settings


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
class RedisRetentionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = aioredis.from_url(os.environ["REDIS_TEST_URL"], decode_responses=True)
        self.prefix = f"retention-test:{uuid.uuid4().hex}:"

    async def asyncTearDown(self):
        keys = [key async for key in self.redis.scan_iter(match=self.prefix + "*")]
        if keys:
            await self.redis.delete(*keys)
        await self.redis.aclose()

    async def test_old_pending_entries_survive_history_cleanup(self):
        stream = self.prefix + "raw"
        await self.redis.xadd(stream, {"message": "acknowledged"}, id="1-0")
        await self.redis.xadd(stream, {"message": "pending"}, id="2-0")
        await self.redis.xgroup_create(stream, "workers", id="0")
        await self.redis.xreadgroup("workers", "worker", {stream: ">"}, count=2)
        await self.redis.xack(stream, "workers", "1-0")
        await self.redis.eval(TRIM_ACKNOWLEDGED, 1, stream, str(int(time.time() * 1000)) + "-0")
        self.assertEqual([mid for mid, _ in await self.redis.xrange(stream)], ["2-0"])

    async def test_dlq_expiry_removes_only_corresponding_replay_markers(self):
        dlq, markers = self.prefix + "dlq", self.prefix + "markers"
        await self.redis.xadd(dlq, {"message": "old"}, id="1-0")
        recent = await self.redis.xadd(dlq, {"message": "recent"})
        await self.redis.hset(markers, mapping={"1-0": "old-replay", recent: "recent-replay", "999-0": "orphan"})
        await self.redis.eval(PRUNE_DLQ, 2, dlq, markers, "2-0")
        await self.redis.eval(PRUNE_ORPHAN_MARKERS, 2, dlq, markers, recent, "999-0")
        self.assertEqual(await self.redis.hgetall(markers), {recent: "recent-replay"})
        self.assertEqual(await self.redis.xlen(dlq), 1)

    async def test_vectors_have_individual_expiry(self):
        processor = Processor(Settings(vector_cache_key=self.prefix + "cache", vector_cache_ttl_seconds=60))
        processor.redis = self.redis
        await processor.cache_vector("key", [0.5])
        self.assertEqual(await processor.get_cached_vector("key"), [0.5])
        self.assertGreater(await self.redis.ttl(self.prefix + "cache:v2:key"), 0)
