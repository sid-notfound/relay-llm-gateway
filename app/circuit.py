import asyncio
import time
from dataclasses import dataclass, field
from typing import Dict


@dataclass
class CircuitState:
    failures: int = 0
    state: str = "closed"  # closed, open, half_open
    opened_at: float = 0.0
    probe_in_flight: bool = False


class CircuitBreaker:
    """Skip a provider after repeated failures, then probe again after a cooldown."""

    def __init__(self, failure_threshold: int, cooldown_s: float):
        self.failure_threshold = failure_threshold
        self.cooldown_s = cooldown_s
        self._states: Dict[str, CircuitState] = {}
        self._lock = asyncio.Lock()

    def snapshot(self) -> Dict[str, dict]:
        return {
            name: {
                "state": st.state,
                "failures": st.failures,
                "opened_at": st.opened_at,
            }
            for name, st in self._states.items()
        }

    async def allow(self, name: str) -> bool:
        async with self._lock:
            st = self._states.setdefault(name, CircuitState())
            now = time.monotonic()
            if st.state == "open":
                if now - st.opened_at >= self.cooldown_s:
                    st.state = "half_open"
                    st.probe_in_flight = False
                else:
                    return False
            if st.state == "half_open":
                if st.probe_in_flight:
                    return False
                st.probe_in_flight = True
                return True
            return True

    async def record_success(self, name: str) -> None:
        async with self._lock:
            st = self._states.setdefault(name, CircuitState())
            st.failures = 0
            st.state = "closed"
            st.probe_in_flight = False
            st.opened_at = 0.0

    async def record_failure(self, name: str) -> None:
        async with self._lock:
            st = self._states.setdefault(name, CircuitState())
            st.probe_in_flight = False
            st.failures += 1
            if st.state == "half_open" or st.failures >= self.failure_threshold:
                st.state = "open"
                st.opened_at = time.monotonic()

    async def force_open(self, name: str) -> None:
        async with self._lock:
            st = self._states.setdefault(name, CircuitState())
            st.state = "open"
            st.opened_at = time.monotonic()
            st.probe_in_flight = False
            st.failures = max(st.failures, self.failure_threshold)
