"""Atomic Redis token-bucket rate limiter."""

from typing import Tuple

from redis.asyncio import Redis
from redis.exceptions import RedisError

# KEYS[1] bucket key
# ARGV[1] capacity
# ARGV[2] refill tokens per second
# ARGV[3] now (unix seconds, float)
# ARGV[4] requested tokens
# ARGV[5] ttl seconds
TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])
local ttl = tonumber(ARGV[5])

local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then
  tokens = capacity
end
if ts == nil then
  ts = now
end

local elapsed = now - ts
if elapsed < 0 then
  elapsed = 0
end
tokens = math.min(capacity, tokens + (elapsed * refill))

local allowed = 0
if tokens >= requested then
  tokens = tokens - requested
  allowed = 1
end

redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, ttl)
return {allowed, tokens}
"""


class RateLimiter:
    def __init__(self, redis: Redis):
        self.redis = redis
        self._script = redis.register_script(TOKEN_BUCKET_LUA)

    async def allow(self, team_id: str, rpm: int) -> Tuple[bool, float]:
        capacity = max(1, rpm)
        refill = capacity / 60.0
        now = await self._now()
        result = await self._script(
            keys=[f"relay:bucket:{team_id}"],
            args=[capacity, refill, now, 1, 120],
        )
        allowed = int(result[0]) == 1
        remaining = float(result[1])
        return allowed, remaining

    async def _now(self) -> float:
        seconds, microseconds = await self.redis.time()
        return float(seconds) + float(microseconds) / 1_000_000.0

    async def ping(self) -> bool:
        try:
            return bool(await self.redis.ping())
        except RedisError:
            return False
