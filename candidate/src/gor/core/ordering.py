"""Stable processing order (spec v1.1 §10.3).

Key: (available_at, source_priority, provider, instrument_key, event_kind, payload_sha256).
Arrival order in the database must never influence processing.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from gor.core.clock import ensure_utc


@dataclass(frozen=True)
class OrderedEvent:
    available_at: datetime
    source_priority: int
    provider: str
    instrument_key: str
    event_kind: str
    payload_sha256: str

    def sort_key(self) -> tuple:
        return (
            ensure_utc(self.available_at),
            self.source_priority,
            self.provider,
            self.instrument_key,
            self.event_kind,
            self.payload_sha256,
        )


def stable_order(events: list[OrderedEvent]) -> list[OrderedEvent]:
    """Sort and drop exact duplicates (identical key == identical content by construction)."""
    out: list[OrderedEvent] = []
    seen: set[tuple] = set()
    for ev in sorted(events, key=lambda e: e.sort_key()):
        k = ev.sort_key()
        if k in seen:
            continue
        seen.add(k)
        out.append(ev)
    return out
