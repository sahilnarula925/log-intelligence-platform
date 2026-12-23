import hashlib
import os
import unittest
import uuid
from unittest.mock import AsyncMock, patch
import redis.asyncio as aioredis
from processor.main import Processor, Settings


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
class IsolationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = aioredis.from_url(os.environ["REDIS_TEST_URL"], decode_responses=True)
        self.prefix = f"isolation-test:{uuid.uuid4().hex}:"
        self.processor = Processor(Settings(redis_stream_key=self.prefix + "raw", retry_stream_key=self.prefix + "retry",
            dlq_stream_key=self.prefix + "dlq", metrics_prefix=self.prefix + "stats", consumer_name="worker"))
        self.processor.redis = self.redis
        await self.processor.ensure_consumer_groups()

    async def asyncTearDown(self):
        keys = [key async for key in self.redis.scan_iter(match=self.prefix + "*")]
        if keys:
            await self.redis.delete(*keys)
        await self.redis.aclose()

    def fields(self, message):
        return {"id": hashlib.sha256(message.encode()).hexdigest(), "message": message, "service": "test",
                "source": "webhook", "severity": "ERROR", "timestamp": "2026-12-18T12:00:00Z", "raw": "{}"}

    async def submit(self, fields, retry=False):
        s = self.processor.settings
        stream, group = (s.retry_stream_key, s.retry_consumer_group) if retry else (s.redis_stream_key, s.consumer_group)
        for entry in fields:
            await self.redis.xadd(stream, entry)
        return stream, group, await self.processor.read_batch(stream, group, retry_mode=retry)

    async def test_invalid_record_does_not_retry_valid_neighbors(self):
        stream, group, batch = await self.submit([self.fields("one"), {"message": "broken"}, self.fields("two")])
        self.processor.process_batch = AsyncMock(return_value={})
        await self.processor.handle_batch(stream, group, batch)
        processed = self.processor.process_batch.await_args.args[0]
        self.assertEqual([f["message"] for _, f in processed], ["one", "two"])
        self.assertEqual(await self.redis.xlen(self.processor.settings.dlq_stream_key), 1)
        self.assertEqual(await self.redis.xlen(self.processor.settings.retry_stream_key), 0)
        self.assertEqual(await self.redis.get(self.prefix + "stats:total_processed"), "2")

    async def test_record_specific_encoding_failure_is_bisected_and_isolated(self):
        stream, group, batch = await self.submit([self.fields("one"), self.fields("poison"), self.fields("two")])
        async def process(messages, **kwargs):
            if any(f["message"] == "poison" for _, f in messages):
                raise ValueError("record cannot be encoded")
            return {}
        self.processor.process_batch = AsyncMock(side_effect=process)
        await self.processor.handle_batch(stream, group, batch)
        dlq = await self.redis.xrange(self.processor.settings.dlq_stream_key)
        self.assertEqual([fields["message"] for _, fields in dlq], ["poison"])
        self.assertEqual(await self.redis.get(self.prefix + "stats:total_processed"), "2")

    async def test_infrastructure_failure_retries_without_quarantining_records(self):
        stream, group, batch = await self.submit([self.fields("one"), self.fields("two")])
        self.processor.process_batch = AsyncMock(side_effect=RuntimeError("database offline"))
        with patch("processor.main.asyncio.sleep", new_callable=AsyncMock):
            await self.processor.handle_batch(stream, group, batch)
        self.assertEqual(await self.redis.xlen(self.processor.settings.retry_stream_key), 2)
        self.assertEqual(await self.redis.xlen(self.processor.settings.dlq_stream_key), 0)
        self.assertIsNone(await self.redis.get(self.prefix + "stats:total_processed"))

    async def test_malformed_retry_headers_are_quarantined_without_crashing_reader(self):
        stream, group, batch = await self.submit([{**self.fields("bad header"), "retry_count": "NaN", "retry_after": "bad"}], retry=True)
        await self.processor.handle_batch(stream, group, batch)
        self.assertEqual(await self.redis.xlen(self.processor.settings.dlq_stream_key), 1)
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 0)
