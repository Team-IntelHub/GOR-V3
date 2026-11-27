"""Candidate M1-05 read-side selection, not detector replay or operational acceptance.

The caller supplies normalized rows joined to immutable raw provenance. Corrections
are explicit, same-provider/same-instrument/same-kind (and same bar for klines).
Only eligible rows participate in correction validation. Missing predecessors,
forks, cycles, backwards visibility and multiple normalized versions of one event
are rejected, never guessed. No writes, schema changes or inferred corrections.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
import json
from uuid import UUID

from gor.core.canonical import canonical_json, SCALE
from gor.core.ordering import OrderedEvent

CONTRACT = "gor-m1-05-selected-input-v1"
IDS = {"market_snapshots": "snapshot_id", "klines": "kline_id"}
COLUMNS = {
    "market_snapshots": (
        "snapshot_id event_id instrument_id kind available_at source_event_at bid ask "
        "bid_size ask_size last volume_24h depth attributes quality_flags"
    ).split(),
    "klines": (
        "kline_id event_id instrument_id interval open_time close_time open high low "
        "close volume_base volume_quote trades available_at"
    ).split(),
}
RAW_COLUMNS = (
    "event_id provider instrument_id source_event_at received_at available_at "
    "event_kind payload_sha256 supersedes_event_id"
).split()
NUMBERS = {
    "market_snapshots": "bid ask bid_size ask_size last volume_24h".split(),
    "klines": "open high low close volume_base volume_quote".split(),
}
SNAPSHOT_KINDS = {"quote", "orderbook", "trade", "funding", "mark_index", "apy", "tvl"}


class SelectionError(ValueError):
    """Unusable cutoff, provenance or ambiguous effective view."""


@dataclass(frozen=True)
class InputRow:
    table: str
    normalized: Mapping
    raw: Mapping
    instrument_key: str  # canonical venue/type/symbol identity from instruments


@dataclass(frozen=True)
class Selection:
    canonical_input: str

    @property
    def input_sha256(self) -> str:
        return sha256(self.canonical_input.encode("utf-8")).hexdigest()

    @property
    def records(self) -> list[dict]:
        """Fresh canonical JSON view: fixed-scale decimals and UTC times are strings."""
        return json.loads(self.canonical_input)["records"]


def _time(value, name):
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise SelectionError(f"{name}: timezone-aware datetime required")
    return value.astimezone(timezone.utc)


def _uuid(value, name):
    try:
        return UUID(str(value))
    except (ValueError, TypeError, AttributeError) as exc:
        raise SelectionError(f"{name}: UUID required") from exc


def _precision(value):
    if isinstance(value, Decimal):
        if not value.is_finite() or abs(value) >= Decimal("1e18") or value.quantize(SCALE) != value:
            raise SelectionError("Decimal outside exact NUMERIC(30,12) range/scale")
    elif isinstance(value, Mapping):
        for v in value.values():
            _precision(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _precision(v)


def _prepare(row, priorities):
    table = row.table
    if table not in IDS:
        raise SelectionError("unsupported normalized table")
    if set(row.normalized) != set(COLUMNS[table]):
        raise SelectionError("normalized columns must match the actual schema projection")
    try:
        n = dict(row.normalized)
        r = {k: row.raw[k] for k in RAW_COLUMNS}
    except KeyError as exc:
        raise SelectionError("missing raw provenance") from exc
    for k in (IDS[table], "event_id", "instrument_id"):
        n[k] = _uuid(n[k], k)
    for k in ("event_id", "instrument_id"):
        r[k] = _uuid(r[k], k)
    if r["supersedes_event_id"] is not None:
        r["supersedes_event_id"] = _uuid(r["supersedes_event_id"], "supersedes_event_id")
    if n["event_id"] != r["event_id"] or n["instrument_id"] != r["instrument_id"]:
        raise SelectionError("normalized/raw identity mismatch")
    for k in ("available_at", "received_at"):
        r[k] = _time(r[k], "raw." + k)
    n["available_at"] = _time(n["available_at"], "normalized.available_at")
    for record in (n, r):
        if record.get("source_event_at") is not None:
            record["source_event_at"] = _time(record["source_event_at"], "source_event_at")
    if r["available_at"] < r["received_at"]:
        raise SelectionError("raw available_at precedes received_at")
    for k in NUMBERS[table]:
        if n[k] is None and table == "market_snapshots":
            continue
        if not isinstance(n[k], Decimal):
            raise SelectionError("normalized numeric columns require Decimal")
    if table == "klines":
        for k in ("open_time", "close_time"):
            n[k] = _time(n[k], k)
        if n["close_time"] <= n["open_time"] or n["interval"] not in {"1m", "5m"}:
            raise SelectionError("invalid bar identity")
        if n["available_at"] < n["close_time"]:
            raise SelectionError("kline availability precedes closure")
        kind = "kline"
        bar = (n["interval"], n["open_time"], n["close_time"])
    else:
        kind, bar = n["kind"], ()
        if kind not in SNAPSHOT_KINDS:
            raise SelectionError("invalid snapshot kind")
    if r["event_kind"] != kind:
        raise SelectionError("normalized/raw kind mismatch")
    provider = r["provider"]
    if not isinstance(provider, str) or provider not in priorities:
        raise SelectionError("explicit provider priority required")
    priority = priorities[provider]
    if type(priority) is not int or not isinstance(row.instrument_key, str) or not row.instrument_key:
        raise SelectionError("invalid priority or instrument key")
    digest = r["payload_sha256"]
    if not isinstance(digest, str) or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest):
        raise SelectionError("invalid payload SHA-256")
    visible = max(n["available_at"], r["available_at"], r["received_at"])
    order = OrderedEvent(visible, priority, provider, row.instrument_key, kind, digest).sort_key()
    record = {"table": table, "normalized": n, "raw": r,
              "instrument_key": row.instrument_key, "source_priority": priority,
              "effective_available_at": visible}
    _precision(record)
    canonical_json(record)  # also rejects nested floats, naive times and unsupported values
    identity = (table, provider, n["instrument_id"], row.instrument_key, kind, *bar)
    return record, order, identity


def select_inputs(rows: Iterable[InputRow], *, as_of: datetime,
                  source_priorities: Mapping[str, int]) -> Selection:
    """Select an effective immutable-input view at as_of; never a decision hash.

    Exact repeated rows collapse. Distinct records sharing the spec ordering key
    are rejected rather than silently discarded. Future corrections cannot affect
    an earlier selection. Technical ingested_at/linked_at are not projected.
    """
    cutoff = _time(as_of, "as_of")
    try:
        with localcontext() as ctx:
            ctx.prec = 60  # full NUMERIC(30,12), independent of caller's Decimal context
            eligible = {}
            for row in rows:
                record, order, identity = _prepare(row, source_priorities)
                if record["effective_available_at"] > cutoff:
                    continue
                n = record["normalized"]
                if row.table == "klines" and n["close_time"] > cutoff:
                    continue
                eid = n["event_id"]
                if eid in eligible and canonical_json(eligible[eid][0]) != canonical_json(record):
                    raise SelectionError("ambiguous normalized versions for one event")
                eligible[eid] = (record, order, identity)
            children = {}
            for eid, (record, order, identity) in eligible.items():
                parent = record["raw"]["supersedes_event_id"]
                if parent is None:
                    continue
                if parent not in eligible:
                    raise SelectionError("broken correction chain: eligible predecessor missing")
                previous, previous_order, previous_identity = eligible[parent]
                if identity != previous_identity:
                    raise SelectionError("incompatible correction identity")
                if order[0] < previous_order[0]:
                    raise SelectionError("correction visibility precedes predecessor")
                if parent in children and children[parent] != eid:
                    raise SelectionError("ambiguous correction fork")
                children[parent] = eid
            # Iterative traversal: bounded by the number of eligible records.
            done = set()
            for eid in eligible:
                path = set()
                current = eid
                while current is not None and current not in done:
                    if current in path:
                        raise SelectionError("cyclic correction chain")
                    path.add(current)
                    current = eligible[current][0]["raw"]["supersedes_event_id"]
                done.update(path)
            ordered = {}
            for eid, (record, order, _) in eligible.items():
                if eid in children:
                    continue
                if order in ordered:
                    raise SelectionError("ambiguous spec ordering tie")
                ordered[order] = record
            payload = {"contract": CONTRACT, "as_of": cutoff,
                       "records": [ordered[k] for k in sorted(ordered)]}
            return Selection(canonical_json(payload))
    except (TypeError, InvalidOperation) as exc:
        raise SelectionError("non-canonical input") from exc


def read_inputs(conn, *, as_of: datetime, source_priorities: Mapping[str, int]) -> Selection:
    """psycopg3-compatible SELECT-only adapter, using the existing public schema.

    Caller must disable autocommit and own a REPEATABLE READ or SERIALIZABLE transaction so the two table
    reads share a snapshot. Does not begin/commit/rollback, write, or set options.
    Configure psycopg JSON decoding with parse_float=Decimal: default float JSON
    numbers deliberately fail closed. No implicit connection or credentials.
    """
    cutoff = _time(as_of, "as_of")
    if getattr(conn, "autocommit", None) is not False:
        raise SelectionError("autocommit must be False so table reads share one transaction")
    isolation = conn.execute("SHOW transaction_isolation").fetchone()
    isolation = next(iter(isolation.values())) if isinstance(isolation, Mapping) else isolation[0]
    if isolation not in {"repeatable read", "serializable"}:
        raise SelectionError("caller must provide REPEATABLE READ or SERIALIZABLE transaction")
    inputs = []
    for table in IDS:
        # All identifiers below come from fixed module constants, never caller input.
        columns = ", ".join("n." + name for name in COLUMNS[table])
        raw = ", ".join(f"r.{name} AS raw_{name}" for name in RAW_COLUMNS)
        closure = "AND n.close_time <= %(as_of)s" if table == "klines" else ""
        cursor = conn.execute(f"""
            SELECT {columns}, {raw}, i.venue AS instrument_venue,
                   i.symbol AS instrument_symbol, i.instrument_type AS instrument_type
            FROM public.{table} n
            JOIN public.raw_events r ON r.event_id = n.event_id
            JOIN public.instruments i ON i.instrument_id = n.instrument_id
            WHERE n.available_at <= %(as_of)s AND r.available_at <= %(as_of)s
              AND r.received_at <= %(as_of)s {closure}
            """, {"as_of": cutoff})
        names = [d[0] for d in cursor.description]
        for values in cursor.fetchall():
            row = dict(values) if isinstance(values, Mapping) else dict(zip(names, values))
            instrument = canonical_json({k: row["instrument_" + k] for k in ("venue", "symbol", "type")})
            inputs.append(InputRow(table, {k: row[k] for k in COLUMNS[table]},
                                   {k: row["raw_" + k] for k in RAW_COLUMNS}, instrument))
    return select_inputs(inputs, as_of=cutoff, source_priorities=source_priorities)

