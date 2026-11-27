"""Canonical hashes of a run (spec v1.1 §10.5).

input_hash  — market inputs (what the system was allowed to see).
replay_hash — decisions and ledger stream (what the system did).

Excluded columns: technical times that legitimately differ between executions (ingested_at).
JSONB is read as PostgreSQL's normalized jsonb text, so float formatting in payloads cannot
introduce nondeterminism. Rows are sorted by their canonical serialization, so physical
insertion order never affects the hash.
"""
from __future__ import annotations

from sqlalchemy import text
from sqlalchemy.engine import Connection

from gor.core.canonical import canonical_json
from gor.core.hashing import sha256_hex

EXCLUDED_COLUMNS = frozenset({"ingested_at", "linked_at"})

INPUT_TABLES = (
    "instruments", "raw_events", "market_snapshots", "klines",
    "universe_snapshots", "universe_members", "fee_schedules",
)
REPLAY_TABLES = (
    "detector_runs", "signals", "signal_transitions", "verifications", "decisions", "positions",
    "paper_orders", "order_events", "paper_fills", "ledger_entries",
)


def _columns(conn: Connection, table: str) -> list[tuple[str, str]]:
    rows = conn.execute(
        text("""SELECT column_name, data_type FROM information_schema.columns
                WHERE table_schema = 'public' AND table_name = :t ORDER BY column_name"""),
        {"t": table},
    ).all()
    if not rows:
        raise ValueError(f"unknown table: {table}")
    return [(c, t) for c, t in rows if c not in EXCLUDED_COLUMNS]


def table_stream(conn: Connection, table: str) -> list[str]:
    cols = _columns(conn, table)
    select = ", ".join(f'"{c}"::text AS "{c}"' if t == "jsonb" else f'"{c}"' for c, t in cols)
    rows = conn.execute(text(f'SELECT {select} FROM "{table}"')).mappings().all()
    return sorted(canonical_json(dict(r)) for r in rows)


def _hash_tables(conn: Connection, tables: tuple[str, ...]) -> str:
    stream = [{"table": t, "rows": table_stream(conn, t)} for t in tables]
    return sha256_hex(canonical_json(stream).encode("utf-8"))


def run_hashes(conn: Connection) -> dict[str, str]:
    return {
        "input_hash": _hash_tables(conn, INPUT_TABLES),
        "replay_hash": _hash_tables(conn, REPLAY_TABLES),
    }
