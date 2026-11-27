"""Append-only persistence of HTTP observations and market events (M1-02).

Each observation is written in ONE transaction: instrument (idempotent) → http_observation (original
bytes; the DB re-checks SHA-256) → parse event → raw events (deduplicated by economic content) →
observation↔event links. Nothing is ever updated.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from datetime import datetime
from uuid import UUID

from sqlalchemy import text
from sqlalchemy.engine import Connection

from gor.collectors.bybit_spot import COLLECTOR_VERSION, PARSER_VERSION, HttpResult, parse
from gor.core.canonical import canonical_json
from gor.core.clock import Clock
from gor.core.ids import deterministic_id

PROVIDER = "bybit"
MARKET_TYPE = "spot"
RAW_SCHEMA_VERSION = "raw-bybit-v5-1"


@dataclass
class StoredObservation:
    observation_id: UUID
    seq: int
    endpoint: str
    parse_status: str
    reason_codes: list[str]
    new_events: int
    repeat_links: int
    event_ids: list[UUID]


def _adapter(provider):
    if provider == 'bybit':
        from gor.collectors import bybit_spot
        return bybit_spot, 'raw-bybit-v5-1'
    if provider == 'binance':
        from gor.collectors import binance_spot
        return binance_spot, 'raw-binance-rest-1'
    raise ValueError('unsupported provider')


def ensure_instrument(conn: Connection, symbol: str, *, provider=PROVIDER) -> UUID:
    _adapter(provider)
    iid = deterministic_id("instrument", {"venue": provider, "symbol": symbol, "type": MARKET_TYPE})
    conn.execute(text("""INSERT INTO instruments (instrument_id, venue, symbol, instrument_type, base_asset, quote_asset)
                         VALUES (:i, :v, :s, :t, :b, :q) ON CONFLICT DO NOTHING"""),
                 {"i": iid, "v": provider, "s": symbol, "t": MARKET_TYPE, "b": symbol[:-4], "q": symbol[-4:]})
    return iid


def insert_run(conn: Connection, *, run_id: UUID, code_revision: str, schema_revision: str, host: str,
               started_at: datetime, config: dict, provider=PROVIDER) -> None:
    adapter, _ = _adapter(provider)
    conn.execute(text("""INSERT INTO collector_runs (run_id, collector_version, code_revision, schema_revision,
                           source, host, started_at, config)
                         VALUES (:r, :cv, :rev, :sr, :src, :h, :t, CAST(:c AS jsonb))"""),
                 {"r": run_id, "cv": adapter.COLLECTOR_VERSION, "rev": code_revision, "sr": schema_revision,
                  "src": f"{provider}_{MARKET_TYPE}", "h": host, "t": started_at, "c": canonical_json(config)})


def store_observation(conn: Connection, *, run_id: UUID, seq: int, symbol: str, res: HttpResult,
                      clock: Clock, provider=PROVIDER) -> StoredObservation:
    """Caller wraps this in a transaction. `res` must have been received (transport OK)."""
    adapter, raw_schema = _adapter(provider)
    if provider == 'binance':
        adapter._scope(res.endpoint, symbol)
        if not res.ok_transport or res.error is not None or sha256(res.body).hexdigest()!=res.sha256_at_receipt or res.request_url!=adapter.BASE_URL+adapter.ENDPOINTS[res.endpoint]:
            raise ValueError('unusable or misbound Binance observation')
        source = conn.execute(text('SELECT source FROM collector_runs WHERE run_id=:r'), {'r':run_id}).scalar()
        if source != 'binance_spot':
            raise ValueError('collector run/provider mismatch')
    assert res.ok_transport
    iid = ensure_instrument(conn, symbol, provider=provider)
    obs_id = deterministic_id("observation", {"run": run_id, "seq": seq})
    parsed = adapter.parse(res.endpoint, symbol, res.http_status, res.body)
    conn.execute(text("""INSERT INTO http_observations (observation_id, run_id, seq, source, market_type, symbol,
                           endpoint, request_url, http_status, response_headers, requested_at, received_at,
                           latency_ms, source_response_at, raw_payload, payload_sha256, payload_bytes,
                           collector_version)
                         VALUES (:o, :r, :seq, :src, :mt, :sym, :ep, :url, :st, CAST(:h AS jsonb), :rq, :rc,
                                 :lat, :sra, :raw, :sha, :n, :cv)"""),
                 {"o": obs_id, "r": run_id, "seq": seq, "src": provider, "mt": MARKET_TYPE, "sym": symbol,
                  "ep": res.endpoint, "url": res.request_url, "st": res.http_status,
                  "h": canonical_json(res.headers), "rq": res.requested_at, "rc": res.received_at,
                  "lat": res.latency_ms, "sra": parsed.source_response_at, "raw": res.body,
                  "sha": res.sha256_at_receipt, "n": len(res.body), "cv": adapter.COLLECTOR_VERSION})
    parsed_at = clock.now()
    conn.execute(text("""INSERT INTO observation_parse_events (parse_event_id, observation_id, parser_version, status,
                           parsed_at, reason_codes, event_count)
                         VALUES (:p, :o, :pv, :st, :pa, :rc, :n)"""),
                 {"p": deterministic_id("parse_event", {"observation": obs_id, "parser": adapter.PARSER_VERSION}),
                  "o": obs_id, "pv": adapter.PARSER_VERSION, "st": parsed.status, "pa": parsed_at,
                  "rc": parsed.reason_codes, "n": len(parsed.events)})
    new_events = repeats = 0
    event_ids: list[UUID] = []
    for ev in parsed.events:
        eid = deterministic_id("raw_event", {"provider": provider, "kind": ev.event_kind, "instrument": iid,
                                             "content_sha256": ev.content_sha256})
        inserted = conn.execute(text("""
            INSERT INTO raw_events (event_id, provider, instrument_id, source_event_at, received_at, available_at,
                                    event_kind, payload, payload_sha256, schema_version, collector_version,
                                    market_type, symbol, content_sha256, first_observation_id)
            VALUES (:e, :p, :i, :sea, :rc, :av, :k, CAST(:pl AS jsonb), :sha, :sv, :cv, :mt, :sym, :sha, :o)
            ON CONFLICT DO NOTHING RETURNING event_id"""),
            {"e": eid, "p": provider, "i": iid, "sea": ev.source_event_at, "rc": res.received_at,
             "av": parsed_at, "k": ev.event_kind, "pl": ev.content_json, "sha": ev.content_sha256,
             "sv": raw_schema, "cv": adapter.COLLECTOR_VERSION, "mt": MARKET_TYPE, "sym": symbol,
             "o": obs_id}).first()
        if inserted:
            new_events += 1
        else:
            repeats += 1
        conn.execute(text("""INSERT INTO observation_events (observation_id, event_id) VALUES (:o, :e)
                             ON CONFLICT DO NOTHING"""), {"o": obs_id, "e": eid})
        event_ids.append(eid)
    return StoredObservation(obs_id, seq, res.endpoint, parsed.status, parsed.reason_codes, new_events, repeats,
                             event_ids)
