"""Processor regression tests using the processor image's installed libraries.

The models and data services are replaced by deterministic test doubles;
the actual process_batch, cache lookup, and Qdrant point construction run.
"""

import hashlib
import json
import unittest
from unittest.mock import AsyncMock, Mock

from qdrant_client.models import SparseVector

from processor.main import Processor, Settings
from shared.embeddings import dense_cache_key


class ProcessorEmbeddingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.cache = {}
        self.processor = Processor(Settings())
        self.processor.redis = AsyncMock()
        self.processor.qdrant = AsyncMock()
        self.processor.ensure_collection = AsyncMock()

        async def get(key):
            return self.cache.get(key)

        async def set_value(key, value, **kwargs):
            self.cache[key] = value

        self.processor.redis.get.side_effect = get
        self.processor.redis.set.side_effect = set_value
        # Distinct deterministic vectors make unintended sharing observable.
        self.processor.embed_dense_batch = Mock(side_effect=lambda texts: [
            [float(int(hashlib.sha256(text.encode()).hexdigest()[:8], 16))] * 384
            for text in texts
        ])
        self.processor.embed_sparse = Mock(return_value=SparseVector(indices=[1], values=[1.0]))

    def batch(self, messages):
        return [(str(i), {
            "id": hashlib.sha256(f"{i}:{text}".encode()).hexdigest(),
            "timestamp": "2026-12-07T12:00:00+00:00",
            "message": text,
            "source": "webhook",
            "service": "test",
            "severity": "ERROR",
        }) for i, text in enumerate(messages)]

    async def test_full_messages_are_encoded_and_distinct_vectors_indexed(self):
        messages = ["[ERROR] checkout: payment timeout", "[ERROR] auth: invalid password"]
        await self.processor.process_batch(self.batch(messages))
        self.processor.embed_dense_batch.assert_called_once_with(messages)
        points = self.processor.qdrant.upsert.call_args.kwargs["points"]
        self.assertNotEqual(points[0].vector["dense"], points[1].vector["dense"])
        self.assertEqual(points[0].payload["template_hash"], points[1].payload["template_hash"])
        self.assertEqual(points[0].payload["event_id"], self.batch(messages)[0][1]["id"])
        self.assertEqual(points[0].payload["raw"], {})

    async def test_duplicate_messages_in_batch_are_encoded_once(self):
        message = "[ERROR] checkout: payment timeout"
        await self.processor.process_batch(self.batch([message, message]))
        self.processor.embed_dense_batch.assert_called_once_with([message])
        points = self.processor.qdrant.upsert.call_args.kwargs["points"]
        self.assertEqual(len(points), 2)
        self.assertEqual(points[0].vector["dense"], points[1].vector["dense"])

    async def test_warm_content_cache_skips_encoding(self):
        message = "[ERROR] checkout: payment timeout"
        key = dense_cache_key(message, self.processor.settings.embedding_model)
        self.cache[f"{self.processor.settings.vector_cache_key}:v2:{key}"] = json.dumps([0.5] * 384)
        completed = await self.processor.process_batch(self.batch([message]))
        self.processor.embed_dense_batch.assert_not_called()
        self.assertTrue(completed["0"]["cache_hit"])
        self.assertEqual(self.processor.dedup_hits, 0)  # counted only after acknowledgment
        self.assertEqual(self.processor.qdrant.upsert.call_args.kwargs["points"][0].vector["dense"], [0.5] * 384)

    async def test_old_template_cache_is_ignored(self):
        template = "[ERROR] <service>: <message>"
        self.cache[hashlib.md5(template.encode()).hexdigest()] = json.dumps([0.0] * 384)
        message = "[ERROR] checkout: payment timeout"
        await self.processor.process_batch(self.batch([message]))
        self.processor.embed_dense_batch.assert_called_once_with([message])

    async def test_corrupt_cache_does_not_quarantine_a_valid_record(self):
        message = "[ERROR] checkout: payment timeout"
        key = dense_cache_key(message, self.processor.settings.embedding_model)
        self.cache[f"{self.processor.settings.vector_cache_key}:v2:{key}"] = "not JSON"
        await self.processor.process_batch(self.batch([message]))
        self.processor.redis.delete.assert_awaited_once()
        self.processor.embed_dense_batch.assert_called_once_with([message])


if __name__ == "__main__":
    unittest.main()
