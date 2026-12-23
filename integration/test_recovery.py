"""Real Redis regressions; set REDIS_TEST_URL to enable service tests."""

import asyncio
import os
import time
import unittest
import uuid
from unittest.mock import AsyncMock, patch

import redis.asyncio as aioredis

from processor.main import Processor, Settings
from shared.streams import StreamFull, append_bounded, move_pending


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis service")
class StreamRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = aioredis.from_url(os.environ["REDIS_TEST_URL"], decode_responses=True)
        self.prefix = f"test:{uuid.uuid4().hex}:"
        self.settings = Settings(
            redis_stream_key=self.prefix + "raw", retry_stream_key=self.prefix + "retry",
            dlq_stream_key=self.prefix + "dlq", consumer_group="raw-workers",
            retry_consumer_group="retry-workers", consumer_name="replacement", pending_idle_ms=1000,
        )
        self.processor = Processor(self.settings)
        self.processor.redis = self.redis
        await self.processor.ensure_consumer_groups()

    async def asyncTearDown(self):
        keys = [key async for key in self.redis.scan_iter(match=self.prefix + "*")]
        if keys:
            await self.redis.delete(*keys)
        await self.redis.aclose()

    async def read_as_dead_worker(self, stream=None, group=None):
        stream = stream or self.settings.redis_stream_key
        group = group or self.settings.consumer_group
        return await self.redis.xreadgroup(group, "dead-worker", {stream: ">"}, count=10)

    async def test_capacity_never_trims_pending_entries(self):
        stream = self.settings.redis_stream_key
        first = await append_bounded(self.redis, stream, {"message": "first"}, 2)
        second = await append_bounded(self.redis, stream, {"message": "second"}, 2)
        await self.read_as_dead_worker()
        with self.assertRaises(StreamFull):
            await append_bounded(self.redis, stream, {"message": "third"}, 2)
        self.assertEqual([mid for mid, _ in await self.redis.xrange(stream)], [first, second])
        await self.redis.xack(stream, self.settings.consumer_group, first)
        third = await append_bounded(self.redis, stream, {"message": "third"}, 2)
        self.assertEqual([mid for mid, _ in await self.redis.xrange(stream)], [second, third])

    async def test_slowest_group_protects_unread_history(self):
        stream = self.settings.redis_stream_key
        await self.redis.xgroup_create(stream, "slow-reader", id="0")
        for message in ["one", "two"]:
            await append_bounded(self.redis, stream, {"message": message}, 2)
        entries = await self.read_as_dead_worker()
        await self.redis.xack(stream, self.settings.consumer_group, *[mid for mid, _ in entries[0][1]])
        with self.assertRaises(StreamFull):
            await append_bounded(self.redis, stream, {"message": "three"}, 2)

    async def test_concurrent_admission_obeys_capacity_without_a_consumer(self):
        stream = self.prefix + "unclaimed"
        results = await asyncio.gather(*[
            append_bounded(self.redis, stream, {"message": str(i)}, 2) for i in range(20)
        ], return_exceptions=True)
        self.assertEqual(sum(isinstance(r, str) for r in results), 2)
        self.assertEqual(sum(isinstance(r, StreamFull) for r in results), 18)
        self.assertEqual(await self.redis.xlen(stream), 2)

    async def test_replacement_reclaims_and_acknowledges_crashed_workers_log(self):
        stream, group = self.settings.redis_stream_key, self.settings.consumer_group
        fields = {"id": "a" * 64, "timestamp": "2026-12-18T12:00:00Z", "message": "recover me",
                  "service": "test", "source": "webhook", "severity": "INFO", "raw": "{}"}
        mid = await self.redis.xadd(stream, fields)
        await self.read_as_dead_worker()
        await self.redis.xclaim(stream, group, "dead-worker", 0, [mid], idle=2000)
        batch = await self.processor.read_batch(stream, group)
        self.assertEqual(batch, [(mid, fields)])
        self.processor.process_batch = AsyncMock()
        await self.processor.handle_batch(stream, group, batch)
        self.processor.process_batch.assert_awaited_once()
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 0)

    async def test_active_work_is_not_reclaimed(self):
        stream, group = self.settings.redis_stream_key, self.settings.consumer_group
        await self.redis.xadd(stream, {"message": "still processing"})
        await self.read_as_dead_worker()
        self.assertEqual(await self.processor.read_batch(stream, group), [])
        pending = await self.redis.xpending_range(stream, group, "-", "+", 1)
        self.assertEqual(pending[0]["consumer"], "dead-worker")

    async def test_atomic_retry_handoff_cannot_duplicate_or_ack_other_owner(self):
        stream, group = self.settings.redis_stream_key, self.settings.consumer_group
        mid = await self.redis.xadd(stream, {"message": "failed"})
        await self.read_as_dead_worker()
        target = self.settings.retry_stream_key
        self.assertFalse(await move_pending(self.redis, stream, target, group, mid, "wrong-worker", {"message": "failed"}))
        self.assertTrue(await move_pending(self.redis, stream, target, group, mid, "dead-worker", {"message": "failed"}))
        self.assertFalse(await move_pending(self.redis, stream, target, group, mid, "dead-worker", {"message": "failed"}))
        self.assertEqual(await self.redis.xlen(target), 1)
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 0)

    async def test_failed_handoff_leaves_source_pending(self):
        stream, group = self.settings.redis_stream_key, self.settings.consumer_group
        mid = await self.redis.xadd(stream, {"message": "failed"})
        await self.read_as_dead_worker()
        target = self.prefix + "wrong-type"
        await self.redis.set(target, "not a stream")
        with self.assertRaises(aioredis.ResponseError):
            await move_pending(self.redis, stream, target, group, mid, "dead-worker", {"message": "failed"})
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 1)

    async def test_deferred_retry_stays_pending_until_due_without_churn(self):
        stream, group = self.settings.retry_stream_key, self.settings.retry_consumer_group
        due = int(time.time()) + 60
        fields = {"message": "later", "retry_after": str(due)}
        mid = await self.redis.xadd(stream, fields)
        for _ in range(3):
            self.assertEqual(await self.processor.read_batch(stream, group, retry_mode=True), [])
        self.assertEqual(await self.redis.xlen(stream), 1)
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 1)
        with patch("processor.main.time.time", return_value=due + 1):
            batch = await self.processor.read_batch(stream, group, retry_mode=True)
        self.assertEqual(batch, [(mid, fields)])

    async def test_crashed_retry_owner_is_reclaimed_but_future_work_stays_pending(self):
        stream, group = self.settings.retry_stream_key, self.settings.retry_consumer_group
        due = int(time.time()) + 60
        fields = {"message": "later", "retry_after": str(due)}
        mid = await self.redis.xadd(stream, fields)
        await self.read_as_dead_worker(stream, group)
        await self.redis.xclaim(stream, group, "dead-worker", 0, [mid], idle=2000)
        self.assertEqual(await self.processor.read_batch(stream, group, retry_mode=True), [])
        pending = await self.redis.xpending_range(stream, group, "-", "+", 1)
        self.assertEqual(pending[0]["consumer"], self.settings.consumer_name)
        with patch("processor.main.time.time", return_value=due + 1):
            self.assertEqual(await self.processor.read_batch(stream, group, retry_mode=True), [(mid, fields)])

    async def test_retry_exhaustion_routes_to_dlq_atomically(self):
        stream, group = self.settings.redis_stream_key, self.settings.consumer_group
        fields = {"message": "bad event", "retry_count": str(self.settings.max_retries)}
        mid = await self.redis.xadd(stream, fields)
        await self.redis.xreadgroup(group, self.settings.consumer_name, {stream: ">"})
        with self.assertLogs("processor.main", level="WARNING"):
            await self.processor.enqueue_retry(stream, group, [(mid, fields)], failure_reason="RuntimeError: indexing failed")
        dlq = await self.redis.xrange(self.settings.dlq_stream_key)
        self.assertEqual(dlq[0][1]["original_msg_id"], mid)
        self.assertEqual(dlq[0][1]["last_error"], "RuntimeError: indexing failed")
        self.assertIn("failed_at", dlq[0][1])
        self.assertEqual((await self.redis.xpending(stream, group))["pending"], 0)


class QueueFairnessTests(unittest.IsolatedAsyncioTestCase):
    async def test_retry_work_does_not_starve_raw_logs(self):
        processor = Processor(Settings())
        processor.read_batch = AsyncMock(return_value=[("id", {})])
        processor.handle_batch = AsyncMock()
        await processor.consume_once()
        self.assertEqual(processor.handle_batch.await_count, 2)
        self.assertEqual(processor.handle_batch.await_args_list[1].args[0], processor.settings.redis_stream_key)
