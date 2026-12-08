"""Atomic stream admission and ownership-aware retry handoff (Redis 7+)."""

from typing import Any


class StreamFull(Exception):
    """The stream has no safely reclaimable capacity."""


SAFE_ADMISSION = """
local function less(a, b)
    local am, as = string.match(a, '(%d+)%-(%d+)')
    local bm, bs = string.match(b, '(%d+)%-(%d+)')
    return tonumber(am) < tonumber(bm) or
        (tonumber(am) == tonumber(bm) and tonumber(as) < tonumber(bs))
end
local function admit(key, limit)
if redis.call('XLEN', key) >= limit then
    local boundary = nil
    for _, group in ipairs(redis.call('XINFO', 'GROUPS', key)) do
        local name, delivered
        for i = 1, #group, 2 do
            if group[i] == 'name' then name = group[i + 1] end
            if group[i] == 'last-delivered-id' then delivered = group[i + 1] end
        end
        local pending = redis.call('XPENDING', key, name, '-', '+', 1)
        local safe = delivered
        if #pending > 0 and less(pending[1][1], safe) then safe = pending[1][1] end
        if boundary == nil or less(safe, boundary) then boundary = safe end
    end
    -- No groups means nothing has processed the stream yet.
    if boundary then redis.call('XTRIM', key, 'MINID', boundary) end
end
return redis.call('XLEN', key) < limit
end
"""

APPEND_BOUNDED = SAFE_ADMISSION + """
if not admit(KEYS[1], tonumber(ARGV[1])) then return false end
return redis.call('XADD', KEYS[1], '*', unpack(ARGV, 2))
"""

REPLAY_DLQ = SAFE_ADMISSION + """
local previous = redis.call('HGET', KEYS[3], ARGV[1])
if previous then return {2, previous} end
if #redis.call('XRANGE', KEYS[1], ARGV[1], ARGV[1], 'COUNT', 1) == 0 then
    return {0, ''}
end
if not admit(KEYS[2], tonumber(ARGV[2])) then return {3, ''} end
local id = redis.call('XADD', KEYS[2], '*', unpack(ARGV, 3))
redis.call('HSET', KEYS[3], ARGV[1], id)
return {1, id}
"""

MOVE_PENDING = """
local pending = redis.call('XPENDING', KEYS[1], ARGV[1], ARGV[2], ARGV[2], 1)
if #pending == 0 or pending[1][2] ~= ARGV[3] then return false end
local id = redis.call('XADD', KEYS[2], '*', unpack(ARGV, 4))
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
return id
"""


async def append_bounded(redis: Any, stream: str, fields: dict[str, str], limit: int) -> str:
    args = [value for pair in fields.items() for value in pair]
    result = await redis.eval(APPEND_BOUNDED, 1, stream, limit, *args)
    if not result:
        raise StreamFull("ingestion backlog is full; retry later")
    return result


async def move_pending(redis: Any, stream: str, target: str, group: str,
                       message_id: str, consumer: str, fields: dict[str, str]) -> bool:
    args = [value for pair in fields.items() for value in pair]
    return bool(await redis.eval(MOVE_PENDING, 2, stream, target, group,
                                message_id, consumer, *args))


async def replay_dlq(redis: Any, dlq: str, raw: str, markers: str,
                     entry_id: str, fields: dict[str, str], limit: int) -> tuple[int, str]:
    args = [value for pair in fields.items() for value in pair]
    status, stream_id = await redis.eval(REPLAY_DLQ, 3, dlq, raw, markers,
                                        entry_id, limit, *args)
    return int(status), stream_id
