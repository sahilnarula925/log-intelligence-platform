#!/usr/bin/env python3
"""Verify isolated replay completion and HTTP latency without resetting live data."""
from __future__ import annotations
import argparse
import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
import time
import uuid
import httpx
import redis.asyncio as aioredis
from qdrant_client import AsyncQdrantClient
from qdrant_client.models import PointIdsList
from shared.events import parse_timestamp
from shared.partitions import collection_name
from shared.streams import StreamFull, append_bounded


def percentile(data, p):
    if not data:
        raise ValueError('latency samples are required')
    values = sorted(data)
    index = (len(values) - 1) * p / 100
    lower = int(index)
    upper = min(lower + 1, len(values) - 1)
    return values[lower] + (index - lower) * (values[upper] - values[lower])


def prepare_events(samples, count, run_id, *, now=None):
    """Clone content with fresh timestamps and run-specific point identities."""
    now = now or datetime.now(timezone.utc)
    samples = samples or [{'message': '[ERROR] checkout: payment gateway timed out',
        'service': 'checkout', 'source': 'benchmark', 'severity': 'ERROR', 'raw': '{}'}]
    events = []
    for i in range(count):
        original = samples[i % len(samples)]
        try:
            raw = json.loads(original.get('raw', '{}'))
        except (ValueError, TypeError):
            raw = {}
        if not isinstance(raw, dict):
            raw = {}
        events.append({
            'id': hashlib.sha256(f'benchmark:{run_id}:{i}'.encode()).hexdigest(),
            'timestamp': (now + timedelta(microseconds=i)).isoformat(),
            'message': original.get('message') or 'benchmark event',
            'service': original.get('service') or 'benchmark',
            'source': original.get('source') or 'benchmark',
            'severity': original.get('severity', 'INFO'),
            'raw': json.dumps({**raw, '_benchmark_run': run_id}),
        })
    return events


def expected_points(events, prefix, granularity):
    partitions = {}
    for event in events:
        name = collection_name(prefix, parse_timestamp(event['timestamp']), granularity)
        partitions.setdefault(name, []).append(str(uuid.UUID(event['id'][:32])))
    return partitions


async def index_size(qdrant, prefix):
    names = [c.name for c in (await qdrant.get_collections()).collections
        if c.name == prefix or c.name.startswith(prefix + '_')]
    total = 0
    for name in names:
        total += (await qdrant.get_collection(name)).points_count or 0
    return total


async def wait_for_processing(qdrant, expected, deadline):
    """Verify every generated UUID in its partition, without global counters."""
    remaining = {name: set(ids) for name, ids in expected.items()}
    while any(remaining.values()):
        if time.monotonic() >= deadline:
            raise TimeoutError(f'{sum(map(len, remaining.values()))} benchmark events not indexed before deadline')
        existing = {c.name for c in (await qdrant.get_collections()).collections}
        for name, ids in remaining.items():
            if not ids or name not in existing:
                continue
            snapshot = list(ids)
            for offset in range(0, len(snapshot), 128):
                found = await qdrant.retrieve(collection_name=name, ids=snapshot[offset:offset + 128],
                    with_payload=False, with_vectors=False)
                ids.difference_update(str(point.id) for point in found)
        if any(remaining.values()):
            await asyncio.sleep(0.1)


async def run_benchmark(args):
    redis = aioredis.from_url(args.redis_url, decode_responses=True)
    qdrant = AsyncQdrantClient(url=args.qdrant_url)
    expected, completed, run_id = {}, False, uuid.uuid4().hex
    try:
        samples = [fields for _, fields in await redis.xrevrange(args.stream, count=min(args.count, 500))]
        events = prepare_events(samples, args.count, run_id)
        expected = expected_points(events, args.prefix, args.granularity)
        before = await index_size(qdrant, args.prefix)
        start = time.monotonic()
        deadline = start + args.timeout
        for i, fields in enumerate(events):
            await asyncio.sleep(max(0, start + i / args.rate - time.monotonic()))
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError('benchmark admission exceeded deadline')
                try:
                    await append_bounded(redis, args.stream, fields, args.capacity)
                    break
                except StreamFull:
                    await asyncio.sleep(0.02)
        admitted_seconds = time.monotonic() - start
        await wait_for_processing(qdrant, expected, deadline)
        completion_seconds = time.monotonic() - start
        completed = True
        latencies = []
        async with httpx.AsyncClient(timeout=30) as client:
            for i in range(args.queries):
                query_start = time.perf_counter()
                response = await client.post(args.api_url.rstrip('/') + '/search', json={
                    'query': events[i % len(events)]['message'], 'time_window_hours': 2,
                    'severity': ['DEBUG', 'INFO', 'WARN', 'ERROR'], 'limit': 20})
                response.raise_for_status()
                latencies.append((time.perf_counter() - query_start) * 1000)
        run_metrics = await redis.hgetall(f'{args.metrics_prefix}:benchmark:{run_id}')
        return {'run_id': run_id, 'submitted': len(events), 'verified_indexed': len(events),
            'admission_events_per_sec': round(len(events) / max(admitted_seconds, 1e-9), 2),
            'end_to_end_events_per_sec': round(len(events) / max(completion_seconds, 1e-9), 2),
            'completion_seconds': round(completion_seconds, 3),
            'index_size_before': before, 'index_size_after': await index_size(qdrant, args.prefix),
            'partitions': list(expected), 'queries': len(latencies),
            'search_ms': {f'p{p}': round(percentile(latencies, p), 2) for p in (50, 95, 99)},
            'cache_hits': int(run_metrics['cache_hits']) if 'cache_hits' in run_metrics else None,
            'note': 'Search covers the shared index; replay completion verifies only this run\'s UUIDs.'}
    finally:
        if args.cleanup and completed:
            for name, ids in expected.items():
                await qdrant.delete(collection_name=name, points_selector=PointIdsList(points=ids), wait=True)
        await redis.aclose()
        await qdrant.close()


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    for option, variable, default in [
        ('redis-url', 'REDIS_URL', 'redis://localhost:6379/0'),
        ('qdrant-url', 'QDRANT_URL', 'http://localhost:6333'),
        ('api-url', 'API_URL', 'http://localhost:8000'),
        ('stream', 'REDIS_STREAM_KEY', 'logs:raw'),
        ('prefix', 'QDRANT_COLLECTION_PREFIX', 'logs'),
        ('metrics-prefix', 'METRICS_PREFIX', 'stats')]:
        parser.add_argument('--' + option, default=os.getenv(variable, default))
    parser.add_argument('--granularity', choices=['hour', 'day'], default=os.getenv('PARTITION_GRANULARITY', 'hour'))
    parser.add_argument('--count', type=int, default=int(os.getenv('BENCHMARK_SOURCE_COUNT', '500')))
    parser.add_argument('--rate', type=float, default=200)
    parser.add_argument('--timeout', type=float, default=120)
    parser.add_argument('--queries', type=int, default=20)
    parser.add_argument('--capacity', type=int, default=int(os.getenv('STREAM_MAX_LEN', '10000')))
    parser.add_argument('--cleanup', action='store_true', help='delete only this run\'s verified points after measuring')
    args = parser.parse_args()
    if not 1 <= args.count <= 10000 or not 1 <= args.queries <= 1000 or args.capacity < 2:
        parser.error('count must be 1–10000, queries 1–1000, and capacity at least 2')
    if any(not math.isfinite(x) or x <= 0 for x in (args.rate, args.timeout)):
        parser.error('rate and timeout must be positive finite numbers')
    return args


if __name__ == '__main__':
    print(json.dumps(asyncio.run(run_benchmark(arguments())), indent=2))
