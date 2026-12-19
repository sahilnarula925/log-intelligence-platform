import asyncio
import os
import unittest
import uuid
import redis.asyncio as aioredis
from shared.metrics import acknowledge_processed, stream_backlog


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
class MetricsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = aioredis.from_url(os.environ["REDIS_TEST_URL"], decode_responses=True)
        self.prefix = f"metrics-test:{uuid.uuid4().hex}"
        self.stream = self.prefix + ":raw"
        await self.redis.xgroup_create(self.stream, "workers", id="0", mkstream=True)

    async def asyncTearDown(self):
        keys = [key async for key in self.redis.scan_iter(match=self.prefix + "*")]
        if keys:
            await self.redis.delete(*keys)
        await self.redis.aclose()

    async def test_concurrent_workers_and_repeated_ack_do_not_lose_or_double_count(self):
        ids = [await self.redis.xadd(self.stream, {"message": str(i)}) for i in range(20)]
        await self.redis.xreadgroup("workers", "one", {self.stream: ">"}, count=10)
        await self.redis.xreadgroup("workers", "two", {self.stream: ">"}, count=10)
        run = uuid.uuid4().hex
        await asyncio.gather(*[acknowledge_processed(self.redis, self.stream, "workers",
            "one" if i < 10 else "two", mid, i % 2 == 0, run, self.prefix)
            for i, mid in enumerate(ids)])
        self.assertFalse(await acknowledge_processed(self.redis, self.stream, "workers", "one", ids[0], True, run, self.prefix))
        self.assertEqual(await self.redis.get(self.prefix + ":total_processed"), "20")
        self.assertEqual(await self.redis.get(self.prefix + ":dedup_hits_total"), "10")
        self.assertEqual(await self.redis.hgetall(self.prefix + ":benchmark:" + run), {"processed": "20", "cache_hits": "10"})
        self.assertGreater(await self.redis.ttl(self.prefix + ":benchmark:" + run), 0)
        self.assertEqual(await stream_backlog(self.redis, self.stream, "workers"), {"pending": 0, "undelivered": 0, "backlog": 0})
        self.assertEqual(await self.redis.xlen(self.stream), 20)  # history is not backlog

    async def test_wrong_owner_cannot_increment_metrics(self):
        mid = await self.redis.xadd(self.stream, {"message": "pending"})
        await self.redis.xreadgroup("workers", "owner", {self.stream: ">"})
        self.assertFalse(await acknowledge_processed(self.redis, self.stream, "workers", "other", mid, prefix=self.prefix))
        self.assertIsNone(await self.redis.get(self.prefix + ":total_processed"))
