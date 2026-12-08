"""Real Redis queue inspection and concurrency-safe replay through HTTP."""

import asyncio
import hashlib
import json
import os
import unittest
import uuid
from unittest.mock import patch

import httpx
import redis.asyncio as aioredis

from api.main import app, state, settings


@unittest.skipUnless(os.getenv("REDIS_TEST_URL"), "requires isolated Redis")
class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = aioredis.from_url(os.environ["REDIS_TEST_URL"], decode_responses=True)
        state.redis = self.redis
        self.original = {k: getattr(settings, k) for k in
            ("redis_stream_key", "retry_stream_key", "dlq_stream_key", "dlq_replay_key", "stream_max_len")}
        self.prefix = f"api-test:{uuid.uuid4().hex}:"
        for key in self.original:
            setattr(settings, key, 2 if key == "stream_max_len" else self.prefix + key)
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
        self.fields = {"id": hashlib.sha256(b"event").hexdigest(), "message": "[ERROR] checkout: timeout",
            "service": "checkout", "source": "webhook", "severity": "ERROR", "timestamp": "2026-12-08T12:00:00Z",
            "raw": json.dumps({"request_id": "req-123"}), "retry_count": "6", "last_error": "RuntimeError: indexing unavailable"}

    async def asyncTearDown(self):
        keys = [key async for key in self.redis.scan_iter(match=self.prefix + "*")]
        if keys:
            await self.redis.delete(*keys)
        for key, value in self.original.items():
            setattr(settings, key, value)
        await self.client.aclose()
        await self.redis.aclose()

    async def test_queue_pagination_preserves_failure_metadata(self):
        ids = [await self.redis.xadd(settings.dlq_stream_key, self.fields) for _ in range(3)]
        first = (await self.client.get("/queues/dlq", params={"limit": 2})).json()
        second = (await self.client.get("/queues/dlq", params={"limit": 2, "cursor": first["next_cursor"]})).json()
        self.assertEqual([r["id"] for r in first["items"] + second["items"]], ids[::-1])
        self.assertEqual(first["items"][0]["fields"]["last_error"], self.fields["last_error"])
        self.assertEqual(first["items"][0]["raw"], {"request_id": "req-123"})
        self.assertIsNone(second["next_cursor"])

    async def test_concurrent_duplicate_replays_enqueue_only_once(self):
        mid = await self.redis.xadd(settings.dlq_stream_key, self.fields)
        replies = await asyncio.gather(*[
            self.client.post("/queues/dlq/replay", json={"ids": [mid]}) for _ in range(6)])
        statuses = [r.json()["results"][0]["status"] for r in replies]
        self.assertEqual(statuses.count("replayed"), 1)
        self.assertEqual(statuses.count("already_replayed"), 5)
        rows = await self.redis.xrange(settings.redis_stream_key)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][1]["retry_count"], "0")
        self.assertEqual(rows[0][1]["id"], self.fields["id"])
        self.assertEqual(rows[0][1]["raw"], self.fields["raw"])
        self.assertEqual(await self.redis.xlen(settings.dlq_stream_key), 1)
        listing = (await self.client.get("/queues/dlq")).json()["items"][0]
        self.assertEqual(listing["status"], "replayed")
        self.assertEqual(listing["replay_stream_id"], rows[0][0])
        await self.redis.xadd(settings.redis_stream_key, self.fields)
        repeat = (await self.client.post("/queues/dlq/replay", json={"ids": [mid]})).json()
        self.assertEqual(repeat["results"][0]["status"], "already_replayed")
        self.assertEqual(await self.redis.xlen(settings.redis_stream_key), 2)

    async def test_full_raw_backlog_leaves_dlq_replayable(self):
        mid = await self.redis.xadd(settings.dlq_stream_key, self.fields)
        for _ in range(2):
            await self.redis.xadd(settings.redis_stream_key, self.fields)
        result = (await self.client.post("/queues/dlq/replay", json={"ids": [mid]})).json()["results"][0]
        self.assertEqual(result["status"], "full")
        self.assertIsNone(await self.redis.hget(settings.dlq_replay_key, mid))
        self.assertEqual(await self.redis.xlen(settings.redis_stream_key), 2)

    async def test_invalid_and_missing_entries_do_not_block_valid_selection(self):
        invalid = await self.redis.xadd(settings.dlq_stream_key, {"message": "missing required fields"})
        valid = await self.redis.xadd(settings.dlq_stream_key, self.fields)
        response = await self.client.post("/queues/dlq/replay", json={"ids": [invalid, "0-0", valid]})
        self.assertEqual([r["status"] for r in response.json()["results"]], ["invalid", "not_found", "replayed"])

    async def test_retry_status_distinguishes_pending_new_and_completed(self):
        await self.redis.xgroup_create(settings.retry_stream_key, settings.retry_consumer_group, id="0", mkstream=True)
        first = await self.redis.xadd(settings.retry_stream_key, self.fields)
        await self.redis.xreadgroup(settings.retry_consumer_group, "worker", {settings.retry_stream_key: ">"})
        pending = (await self.client.get("/queues/retry")).json()
        self.assertEqual(pending["items"][0]["status"], "pending")
        self.assertEqual(pending["pending"], 1)
        await self.redis.xack(settings.retry_stream_key, settings.retry_consumer_group, first)
        second = await self.redis.xadd(settings.retry_stream_key, self.fields)
        result = (await self.client.get("/queues/retry")).json()
        self.assertEqual([(r["id"], r["status"]) for r in result["items"]], [(second, "queued"), (first, "completed")])

    async def test_empty_queues_and_invalid_input(self):
        self.assertEqual((await self.client.get("/queues/dlq")).json()["items"], [])
        self.assertEqual((await self.client.get("/queues/raw")).status_code, 422)
        self.assertEqual((await self.client.get("/queues/dlq", params={"cursor": "invalid"})).status_code, 422)
        self.assertEqual((await self.client.post("/queues/dlq/replay", json={"ids": []})).status_code, 422)
        self.assertEqual((await self.client.post("/queues/dlq/replay", json={"ids": ["invalid"]})).status_code, 422)
        for value in ["18446744073709551616-0", "١٢٣-٠"]:
            self.assertEqual((await self.client.get("/queues/dlq", params={"cursor": value})).status_code, 422)
            self.assertEqual((await self.client.post("/queues/dlq/replay", json={"ids": [value]})).status_code, 422)

    async def test_storage_outage_returns_retryable_http_error(self):
        with patch.object(self.redis, "xrevrange", side_effect=aioredis.ConnectionError("offline")):
            response = await self.client.get("/queues/dlq")
        self.assertEqual(response.status_code, 503)
        self.assertIn("unavailable", response.json()["detail"])
