import time
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from benchmark import expected_points, percentile, prepare_events, wait_for_processing


class BenchmarkTests(unittest.IsolatedAsyncioTestCase):
    def test_replays_have_unique_ids_and_do_not_mutate_source(self):
        source = {"id": "original", "message": "timeout", "raw": "{}"}
        first = prepare_events([source], 4, "first", now=datetime(2026, 12, 18, tzinfo=timezone.utc))
        second = prepare_events([source], 4, "second")
        self.assertEqual(len({e["id"] for e in first + second}), 8)
        self.assertEqual(source, {"id": "original", "message": "timeout", "raw": "{}"})
        self.assertEqual(len(expected_points(first, "logs", "hour")), 1)

    async def test_completion_requires_run_points(self):
        qdrant = AsyncMock()
        qdrant.get_collections.return_value = SimpleNamespace(collections=[SimpleNamespace(name="logs_2026121812")])
        qdrant.retrieve.side_effect = [[], [SimpleNamespace(id="run-point")]]
        await wait_for_processing(qdrant, {"logs_2026121812": ["run-point"]}, time.monotonic() + 2)
        self.assertEqual(qdrant.retrieve.await_count, 2)

    async def test_timeout_is_an_error(self):
        with self.assertRaises(TimeoutError):
            await wait_for_processing(AsyncMock(), {"logs_2026121812": ["missing"]}, time.monotonic() - 1)

    def test_percentile_interpolates_and_rejects_empty_samples(self):
        self.assertEqual(percentile([10, 20, 30], 50), 20)
        self.assertEqual(percentile([10, 20], 95), 19.5)
        with self.assertRaises(ValueError):
            percentile([], 95)
