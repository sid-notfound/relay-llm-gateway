"""Atomic Redis daily token budget. Live checks never read Kafka or Airflow."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from redis.asyncio import Redis

# KEYS[1] budget key
# ARGV[1] estimate
# ARGV[2] daily budget
# ARGV[3] ttl seconds
RESERVE_LUA = """
local used = tonumber(redis.call('GET', KEYS[1]) or '0')
local estimate = tonumber(ARGV[1])
local budget = tonumber(ARGV[2])
local ttl = tonumber(ARGV[3])
if used + estimate > budget then
  if redis.call('EXISTS', KEYS[1]) == 1 then
    redis.call('EXPIRE', KEYS[1], ttl)
  end
  return {0, used, budget}
end
used = redis.call('INCRBY', KEYS[1], estimate)
redis.call('EXPIRE', KEYS[1], ttl)
return {1, used, budget}
"""

# KEYS[1] budget key
# ARGV[1] delta (actual - reserved, or refund as 0 - reserved)
# ARGV[2] ttl seconds
SETTLE_LUA = """
local delta = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local used = redis.call('INCRBY', KEYS[1], delta)
if used < 0 then
  redis.call('SET', KEYS[1], 0)
  used = 0
end
redis.call('EXPIRE', KEYS[1], ttl)
return used
"""


def utc_budget_day(now: datetime | None = None) -> str:
    current = now or datetime.now(timezone.utc)
    return current.date().isoformat()


def budget_ttl_seconds(now: datetime | None = None) -> int:
    current = now or datetime.now(timezone.utc)
    next_midnight = (current + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    # Keep the key through the UTC day, then one extra hour so late settles still land.
    return max(60, int((next_midnight - current).total_seconds()) + 3600)


def budget_key(team_id: UUID | str, day: str | None = None) -> str:
    return f"relay:budget:{team_id}:{day or utc_budget_day()}"


class BudgetStore:
    def __init__(self, redis: Redis):
        self.redis = redis
        self._reserve = redis.register_script(RESERVE_LUA)
        self._settle = redis.register_script(SETTLE_LUA)

    async def used(self, team_id: UUID | str) -> int:
        value = await self.redis.get(budget_key(team_id))
        return int(value or 0)

    async def reserve(self, team_id: UUID | str, estimate: int, daily_budget: int) -> dict[str, Any]:
        estimate = max(0, int(estimate))
        daily_budget = max(0, int(daily_budget))
        result = await self._reserve(
            keys=[budget_key(team_id)],
            args=[estimate, daily_budget, budget_ttl_seconds()],
        )
        ok = int(result[0]) == 1
        return {
            "ok": ok,
            "reason": None if ok else "budget_exceeded",
            "used": int(result[1]),
            "budget": int(result[2]),
            "reserved": estimate if ok else 0,
        }

    async def settle(self, team_id: UUID | str, reserved: int, actual: int) -> int:
        delta = int(actual) - int(reserved)
        if delta == 0:
            await self.redis.expire(budget_key(team_id), budget_ttl_seconds())
            return await self.used(team_id)
        return int(
            await self._settle(
                keys=[budget_key(team_id)],
                args=[delta, budget_ttl_seconds()],
            )
        )

    async def refund(self, team_id: UUID | str, reserved: int) -> int:
        return await self.settle(team_id, reserved, 0)
