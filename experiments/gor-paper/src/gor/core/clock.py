"""Single source of time (spec v1.1 §10.1).

Business code must obtain the current time only through a Clock instance.
This module is the ONLY place allowed to read the system clock (enforced by CLOCK-01).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Protocol


class ClockError(RuntimeError):
    pass


def ensure_utc(ts: datetime) -> datetime:
    if ts.tzinfo is None or ts.utcoffset() is None:
        raise ClockError("naive datetime is not allowed; use timezone-aware UTC")
    return ts.astimezone(timezone.utc)


class Clock(Protocol):
    def now(self) -> datetime: ...


class SystemClock:
    """Live mode: wall-clock UTC."""

    def now(self) -> datetime:
        return datetime.now(timezone.utc)


class Stopwatch:
    """Elapsed-time measurement for operational probes (latency). Never a source of business time."""

    def __init__(self):
        import time as _t
        self._pc = _t.perf_counter
        self._start = self._pc()

    def elapsed_ms(self) -> float:
        return (self._pc() - self._start) * 1000.0


class SimulationClock:
    """Replay mode: time moves only when the replay runner advances it, never backwards."""

    def __init__(self, start: datetime):
        self._now = ensure_utc(start)

    def now(self) -> datetime:
        return self._now

    def advance_to(self, ts: datetime) -> datetime:
        ts = ensure_utc(ts)
        if ts < self._now:
            raise ClockError(f"simulation clock cannot move backwards: {ts.isoformat()} < {self._now.isoformat()}")
        self._now = ts
        return self._now
