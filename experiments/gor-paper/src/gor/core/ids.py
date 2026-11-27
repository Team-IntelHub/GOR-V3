"""Deterministic identifiers (spec v1.1 §10.2).

id = UUIDv5(namespace_for_kind, canonical_json(content_fields))
The same content always yields the same id; random UUIDs are forbidden in business code.
"""
from __future__ import annotations

from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from gor.core.canonical import canonical_json

ROOT_NAMESPACE = uuid5(NAMESPACE_URL, "https://gor.local/spec/v1.1")

KINDS = frozenset({
    "instrument", "raw_event", "snapshot", "kline", "universe_snapshot", "fee_schedule",
    "detector_run", "signal", "signal_transition", "position", "verification", "decision",
    "order", "order_event", "fill", "ledger_transaction", "ledger_entry", "audit", "replay_run",
    "collector_run", "observation", "parse_event",
})


def namespace(kind: str) -> UUID:
    if kind not in KINDS:
        raise ValueError(f"unknown id kind: {kind}")
    return uuid5(ROOT_NAMESPACE, kind)


def deterministic_id(kind: str, content: dict[str, Any]) -> UUID:
    return uuid5(namespace(kind), canonical_json(content))
