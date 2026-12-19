"""Exercise event inspection against Qdrant's actual local query engine."""

import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import httpx
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import Distance, PointStruct, VectorParams, SparseVector, SparseVectorParams, NamedSparseVector

from api.main import app, state, settings
from shared.partitions import collection_name


class EventDetailsTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.qdrant = AsyncQdrantClient(location=":memory:")
        state.qdrant = self.qdrant
        self.client = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")
        self.timestamp = datetime.now(timezone.utc).replace(minute=0, second=1, microsecond=0)
        self.collection = collection_name(settings.qdrant_collection_prefix, self.timestamp)
        self.records = {}

    async def asyncTearDown(self):
        await self.client.aclose()
        await self.qdrant.close()

    async def add(self, delta=0, service="checkout", source="webhook", raw=True):
        timestamp = self.timestamp + timedelta(seconds=delta)
        name = collection_name(settings.qdrant_collection_prefix, timestamp)
        if not await self.qdrant.collection_exists(name):
            await self.qdrant.create_collection(name, vectors_config={"dense": VectorParams(size=1, distance=Distance.COSINE)},
                sparse_vectors_config={"sparse": SparseVectorParams()})
        pid = str(uuid.uuid4())
        payload = {"message": f"event {delta}", "service": service, "source": source,
                   "severity": "ERROR", "timestamp": timestamp.isoformat()}
        if raw:
            payload["raw"] = {"request_id": "req-123", "nested": {"value": "<script>untrusted</script>"}}
        await self.qdrant.upsert(name, points=[PointStruct(id=pid, vector={"dense": [1.0],
            "sparse": SparseVector(indices=[1], values=[1.0])}, payload=payload)])
        self.records[pid] = name
        return pid

    async def details(self, pid, **params):
        return await self.client.get(f"/events/{pid}", params={"collection": self.records[pid], **params})

    async def test_raw_payload_and_nearest_context_cross_hour_boundary(self):
        anchor = await self.add()
        before_far = await self.add(-120)
        before_near = await self.add(-2)
        after_near = await self.add(2)
        await self.add(120)
        await self.add(-1, service="unrelated")
        await self.add(1, source="mastodon")
        await self.add(400)
        response = await self.details(anchor, context_limit=1)
        self.assertEqual(response.status_code, 200, response.text)
        data = response.json()
        self.assertEqual(data["event"]["raw"]["request_id"], "req-123")
        self.assertEqual([p["id"] for p in data["before"]], [before_near])
        self.assertEqual([p["id"] for p in data["after"]], [after_near])
        self.assertNotEqual(self.records[before_far], self.records[anchor])

    async def test_legacy_event_without_raw_payload_remains_readable(self):
        anchor = await self.add(raw=False)
        response = await self.details(anchor)
        self.assertEqual(response.status_code, 200, response.text)
        self.assertIsNone(response.json()["event"]["raw"])
        self.assertEqual(response.json()["before"], [])
        self.assertEqual(response.json()["after"], [])

    async def test_equal_timestamps_do_not_duplicate_anchor(self):
        anchor = await self.add()
        neighbor = await self.add()
        data = (await self.details(anchor)).json()
        self.assertEqual([p["id"] for p in data["before"]], [neighbor])
        self.assertEqual(data["after"], [])

    async def test_legacy_missing_source_matches_other_unknown_source_events(self):
        anchor = await self.add()
        neighbor = await self.add(-2)
        await self.add(1)
        for pid in [anchor, neighbor]:
            await self.qdrant.delete_payload(collection_name=self.records[pid], keys=["source"], points=[pid])
        data = (await self.details(anchor)).json()
        self.assertEqual([p["id"] for p in data["before"]], [neighbor])
        self.assertEqual(data["after"], [])

    async def test_missing_points_and_other_collections_are_not_exposed(self):
        anchor = await self.add()
        self.assertEqual((await self.client.get(f"/events/{uuid.uuid4()}", params={"collection": self.collection})).status_code, 404)
        self.assertEqual((await self.client.get(f"/events/{anchor}", params={"collection": "unrelated"})).status_code, 404)
        self.assertEqual((await self.details(anchor, context_limit=100)).status_code, 422)
        self.assertEqual((await self.details(anchor, window_seconds=100000)).status_code, 422)

    async def test_search_returns_detail_reference_without_raw_payload(self):
        anchor = await self.add()
        state.redis = AsyncMock()
        original_search = self.qdrant.search

        async def search_channel(**kwargs):
            # qdrant-client 1.11's local sparse engine uses np.NINF, removed
            # in NumPy 2. The real server path is covered by the stack smoke test.
            if isinstance(kwargs["query_vector"], NamedSparseVector):
                return []
            return await original_search(**kwargs)

        with patch("api.main.embed_query_dense", return_value=[1.0]), \
             patch("api.main.embed_query_sparse", return_value=SparseVector(indices=[1], values=[1.0])), \
             patch("api.main.collections_for_window", new=AsyncMock(return_value=[self.collection])), \
             patch.object(self.qdrant, "search", side_effect=search_channel):
            response = await self.client.post("/search", json={"query": "event", "time_window_hours": 168})
        self.assertEqual(response.status_code, 200, response.text)
        found = response.json()["results"][0]
        self.assertEqual((found["id"], found["collection"]), (anchor, self.collection))
        self.assertNotIn("raw", found)
