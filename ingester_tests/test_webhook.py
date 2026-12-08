"""HTTP acceptance must reflect durable writer completion."""

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from aiohttp.test_utils import TestClient, TestServer
from aiohttp import web

from ingester.main import Ingester, Settings
from ingester.sources.webhook import WebhookSource
from shared.streams import StreamFull


class WebhookTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.writer = AsyncMock()
        self.source = WebhookSource("127.0.0.1", 0, self.writer, max_inflight=1)
        app = web.Application()
        app.router.add_post("/ingest", self.source._handle_ingest)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_acceptance_waits_for_writer_and_admission_is_bounded(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def write(event):
            started.set()
            await release.wait()

        self.writer.side_effect = write
        pending = asyncio.ensure_future(self.client.post("/ingest", json={"message": "first"}))
        await started.wait()
        self.assertFalse(pending.done())
        rejected = await self.client.post("/ingest", json={"message": "second"})
        self.assertEqual(rejected.status, 429)
        self.assertEqual(rejected.headers["Retry-After"], "1")
        release.set()
        accepted = await pending
        self.assertEqual(accepted.status, 202)
        self.assertEqual((await accepted.json())["status"], "accepted")
        self.writer.assert_awaited_once()

    async def test_full_stream_is_retryable_and_never_accepted(self):
        self.writer.side_effect = StreamFull("backlog full")
        response = await self.client.post("/ingest", json={"message": "test"})
        self.assertEqual(response.status, 429)
        self.assertNotIn("id", await response.json())

    async def test_failed_writer_returns_unavailable_and_releases_capacity(self):
        self.writer.side_effect = ConnectionError("Redis offline")
        with self.assertLogs("ingester.sources.webhook", level="ERROR"):
            response = await self.client.post("/ingest", json={"message": "test"})
        self.assertEqual(response.status, 503)
        self.writer.side_effect = None
        self.assertEqual((await self.client.post("/ingest", json={"message": "recovered"})).status, 202)

    async def test_slow_writer_times_out_without_acceptance(self):
        self.source.write_timeout = 0.01
        self.writer.side_effect = lambda event: None

        async def hang(event):
            await asyncio.Event().wait()

        self.writer.side_effect = hang
        with self.assertLogs("ingester.sources.webhook", level="ERROR"):
            response = await self.client.post("/ingest", json={"message": "test"})
        self.assertEqual(response.status, 503)
        self.assertEqual(self.source._inflight, 0)

    async def test_invalid_payloads_never_reach_writer(self):
        for payload in [{}, [], {"message": "test", "timestamp": "invalid"}, {"message": "test", "timestamp": 1e100}]:
            response = await self.client.post("/ingest", json=payload)
            self.assertEqual(response.status, 400)
        response = await self.client.post("/ingest", data="{broken")
        self.assertEqual(response.status, 400)
        self.writer.assert_not_awaited()

    async def test_metrics_failure_does_not_negate_successful_append(self):
        ingester = Ingester(Settings())
        ingester.redis = AsyncMock()
        ingester.redis.eval.return_value = "1-0"
        ingester.redis.hincrby.side_effect = ConnectionError("metrics failed")
        from ingester.sources.webhook import normalize_webhook_payload
        with self.assertLogs("ingester.main", level="ERROR"):
            await ingester.write_event(normalize_webhook_payload({"message": "test"}))
        ingester.redis.eval.assert_awaited_once()
        self.assertEqual(ingester.events_written, 1)

    async def test_source_write_failures_retry_the_same_event(self):
        from ingester.sources.webhook import normalize_webhook_payload
        event = normalize_webhook_payload({"message": "retain me"})

        class Source:
            name = "test-source"

            async def stream(self):
                yield event

        ingester = Ingester(Settings())
        ingester.write_event = AsyncMock(side_effect=[StreamFull(), ConnectionError(), None])
        with patch("ingester.main.asyncio.sleep", new_callable=AsyncMock), self.assertLogs("ingester.main", level="ERROR"):
            await ingester.pump_source(Source())
        self.assertEqual(ingester.write_event.await_count, 3)
        self.assertTrue(all(call.args == (event,) for call in ingester.write_event.await_args_list))
