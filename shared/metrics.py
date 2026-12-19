"""Durable completion counters committed atomically with stream acknowledgments."""

import re

ACK_PROCESSED = """
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return 0 end
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('INCRBY', KEYS[2], 1)
redis.call('INCRBY', KEYS[3], ARGV[4])
if ARGV[5] == '1' then
    redis.call('HINCRBY', KEYS[4], 'processed', 1)
    redis.call('HINCRBY', KEYS[4], 'cache_hits', ARGV[4])
    redis.call('EXPIRE', KEYS[4], 86400)
end
return 1
"""


async def acknowledge_processed(redis, stream, group, consumer, message_id,
                                 cache_hit=False, run_id=None, prefix="stats"):
    run_id = run_id if isinstance(run_id, str) and re.fullmatch(r"[0-9a-f]{32}", run_id) else None
    return bool(await redis.eval(ACK_PROCESSED, 4, stream,
        f"{prefix}:total_processed", f"{prefix}:dedup_hits_total",
        f"{prefix}:benchmark:{run_id or 'unused'}", group, message_id, consumer,
        int(cache_hit), "1" if run_id else "0"))


async def stream_backlog(redis, stream, group):
    if not await redis.exists(stream):
        return {"pending": 0, "undelivered": 0, "backlog": 0}
    groups = await redis.xinfo_groups(stream)
    info = next((entry for entry in groups if entry["name"] == group), None)
    if info is None:
        size = await redis.xlen(stream)
        return {"pending": 0, "undelivered": size, "backlog": size}
    lag = info.get("lag")
    return {"pending": info["pending"], "undelivered": lag,
            "backlog": info["pending"] + lag if lag is not None else None}
