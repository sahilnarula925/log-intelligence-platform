"""Run `python -m processor.maintenance --dry-run` before changing retention policies."""
import argparse
import asyncio
import json
import redis.asyncio as aioredis
from qdrant_client import AsyncQdrantClient
from processor.main import Settings
from shared.retention import Retainer


async def main(dry_run):
    settings = Settings()
    redis = aioredis.from_url(settings.redis_url, decode_responses=True)
    qdrant = AsyncQdrantClient(url=settings.qdrant_url)
    try:
        print(json.dumps(await Retainer(redis, qdrant, settings).sweep(dry_run=dry_run), indent=2))
    finally:
        await redis.aclose()
        await qdrant.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    asyncio.run(main(parser.parse_args().dry_run))
