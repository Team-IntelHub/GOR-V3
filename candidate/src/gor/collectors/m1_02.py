"""M1-02 acceptance runner: collect Bybit Spot raw data into PostgreSQL and prove it.

Checks (each PASS / FAIL / BLOCKED; overall PASS only if all seven PASS):
  C1 REAL_HTTP          real Bybit HTTP 200 responses received for every endpoint
  C2 BYTES_PRESERVED    bytes read back from PostgreSQL == bytes received (no normalization)
  C3 HASH_RECOMPUTED    SHA-256 recomputed independently (Python and PostgreSQL) == stored == at receipt
  C4 TIME_SEMANTICS     received_at / source_event_at / source_response_at / available_at / ingested_at rules
  C5 TRACEABILITY       every observation has one parse outcome; every event traces to its observation and run
  C6 APPEND_ONLY        UPDATE / DELETE / TRUNCATE refused (app role: privileges; owner role: triggers),
                        table fingerprints unchanged
  C7 EVIDENCE_PACKAGE   all evidence files written, parseable, hashed

Usage (VPS):
  python -m gor.collectors.m1_02 --app-url ... --owner-url ... --out evidence/M1-02 --polls 5 --interval 2
"""
from __future__ import annotations

import argparse
import hashlib
import json
import socket
import time as _time_for_sleep_only  # sleeping between polls is not business time
from datetime import datetime
from pathlib import Path
from typing import Callable

from sqlalchemy import create_engine, text
from sqlalchemy.exc import DBAPIError, ProgrammingError

from gor.collectors import bybit_spot
from gor.collectors.bybit_spot import COLLECTOR_VERSION, PARSER_VERSION, HttpResult
from gor.core.canonical import canonical_json
from gor.core.clock import Clock, SystemClock
from gor.core.hashing import sha256_hex
from gor.core.ids import deterministic_id
from gor.storage.db import EXPECTED_SCHEMA_REVISION
from gor.storage.raw_ingest import insert_run, store_observation

RUNNER_VERSION = "m1-02-runner-1.0.0"
CHECK_TABLES = ("http_observations", "raw_events", "observation_events", "observation_parse_events")
FILES = ("collector_run.json", "raw_event_manifest.json", "hash_verification.json",
         "append_only_check.json", "execution_log.txt")


def iso(ts: datetime | None) -> str | None:
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if ts else None


def jdump(obj) -> str:
    return json.dumps(obj, indent=2, ensure_ascii=False, default=str) + "\n"


class Log:
    def __init__(self, clock: Clock):
        self.clock, self.lines = clock, []

    def __call__(self, msg: str) -> None:
        self.lines.append(f"{iso(self.clock.now())} {msg}")


# --------------------------------------------------------------------------- collection
def collect(app_engine, *, run_id, symbol, polls, interval_s, clock, log, fetcher, endpoints) -> dict:
    received: dict[int, HttpResult] = {}
    stored = []
    counters = dict(http_attempts=0, http_observations=0, parse_valid=0, parse_invalid=0, parse_no_event=0,
                    new_events=0, repeat_links=0, transport_failures=0, db_write_failures=0)
    errors = []
    seq = 0
    for p in range(polls):
        for ep in endpoints:
            counters["http_attempts"] += 1
            res = fetcher(ep, symbol, clock)
            if not res.ok_transport:
                counters["transport_failures"] += 1
                errors.append({"poll": p, "endpoint": ep, "error": res.error})
                log(f"TRANSPORT_FAIL poll={p} endpoint={ep} {res.error}")
                continue
            try:
                with app_engine.begin() as conn:
                    so = store_observation(conn, run_id=run_id, seq=seq, symbol=symbol, res=res, clock=clock)
            except Exception as e:  # DB write failure is never silent
                counters["db_write_failures"] += 1
                errors.append({"poll": p, "endpoint": ep, "seq": seq, "db_error": f"{type(e).__name__}: {e}"[:500]})
                log(f"DB_WRITE_FAIL seq={seq} endpoint={ep} {type(e).__name__}")
                seq += 1
                continue
            received[seq] = res
            stored.append(so)
            counters["http_observations"] += 1
            counters[{"VALID": "parse_valid", "INVALID": "parse_invalid", "NO_EVENT": "parse_no_event"}[so.parse_status]] += 1
            counters["new_events"] += so.new_events
            counters["repeat_links"] += so.repeat_links
            log(f"OBS seq={seq} endpoint={ep} http={res.http_status} bytes={len(res.body)} "
                f"sha={res.sha256_at_receipt[:16]} parse={so.parse_status} new={so.new_events} repeat={so.repeat_links}")
            seq += 1
        if p < polls - 1:
            _time_for_sleep_only.sleep(interval_s)
    return {"received": received, "stored": stored, "counters": counters, "errors": errors}


# --------------------------------------------------------------------------- checks
def _status(ok: bool) -> str:
    return "PASS" if ok else "FAIL"


def c1_real_http(c, run_id, endpoints) -> dict:
    rows = c.execute(text("""SELECT endpoint, count(*) FILTER (WHERE http_status = 200) AS ok, count(*) AS n
                             FROM http_observations WHERE run_id = :r GROUP BY endpoint"""), {"r": run_id}).all()
    per = {r.endpoint: {"http_200": r.ok, "observations": r.n} for r in rows}
    missing = [e for e in endpoints if per.get(e, {}).get("http_200", 0) == 0]
    return {"check": "C1_REAL_HTTP", "status": _status(not missing), "per_endpoint": per, "missing": missing,
            "source": "https://api.bybit.com (public, read-only)"}


def c2_c3_bytes_and_hash(c, run_id, received) -> tuple[dict, dict, list]:
    rows = c.execute(text("""SELECT seq, observation_id, raw_payload, payload_sha256, payload_bytes,
                                    encode(sha256(raw_payload), 'hex') AS db_sha
                             FROM http_observations WHERE run_id = :r ORDER BY seq"""), {"r": run_id}).all()
    per, bytes_bad, hash_bad = [], [], []
    for r in rows:
        db_bytes = bytes(r.raw_payload)
        orig = received.get(r.seq)
        py_sha = hashlib.sha256(db_bytes).hexdigest()
        same_bytes = orig is not None and db_bytes == orig.body
        sha_ok = py_sha == r.payload_sha256 == r.db_sha == (orig.sha256_at_receipt if orig else None)
        if not same_bytes:
            bytes_bad.append(r.seq)
        if not sha_ok:
            hash_bad.append(r.seq)
        per.append({"seq": r.seq, "observation_id": str(r.observation_id), "bytes": r.payload_bytes,
                    "sha256_at_receipt": orig.sha256_at_receipt if orig else None,
                    "sha256_stored": r.payload_sha256, "sha256_recomputed_python": py_sha,
                    "sha256_recomputed_postgres": r.db_sha, "bytes_identical_to_received": same_bytes,
                    "match": sha_ok})
    # demonstrate that JSONB would NOT have preserved the original bytes
    jsonb_differs = c.execute(text("""SELECT count(*) FROM http_observations
                                      WHERE run_id = :r AND http_status = 200
                                        AND convert_from(raw_payload, 'UTF8')::jsonb::text
                                            <> convert_from(raw_payload, 'UTF8')"""), {"r": run_id}).scalar()
    c2 = {"check": "C2_BYTES_PRESERVED", "status": _status(bool(rows) and not bytes_bad),
          "observations": len(rows), "byte_mismatches": bytes_bad,
          "jsonb_roundtrip_would_differ_count": jsonb_differs,
          "note": "raw_payload is BYTEA; jsonb::text differs from original bytes for the counted observations"}
    c3 = {"check": "C3_HASH_RECOMPUTED", "status": _status(bool(rows) and not hash_bad),
          "observations": len(rows), "hash_mismatches": hash_bad,
          "method": "sha256 over raw_payload read back from PostgreSQL, computed in Python and in PostgreSQL, "
                    "compared to stored value and to the value computed in memory at receipt"}
    return c2, c3, per


def c4_time_semantics(c, run_id) -> dict:
    q = lambda sql: c.execute(text(sql), {"r": run_id}).scalar()  # noqa: E731
    v = {
        "obs_received_before_requested": q("SELECT count(*) FROM http_observations WHERE run_id=:r AND received_at < requested_at"),
        "obs_ingested_before_received": q("SELECT count(*) FROM http_observations WHERE run_id=:r AND ingested_at < received_at"),
        "events_available_before_received": q("""SELECT count(*) FROM raw_events e JOIN http_observations o
              ON o.observation_id = e.first_observation_id WHERE o.run_id=:r AND e.available_at < e.received_at"""),
        "events_received_ne_first_observation": q("""SELECT count(*) FROM raw_events e JOIN http_observations o
              ON o.observation_id = e.first_observation_id WHERE o.run_id=:r AND e.received_at <> o.received_at"""),
        "orderbook_events_missing_source_event_at": q("""SELECT count(*) FROM raw_events e JOIN http_observations o
              ON o.observation_id = e.first_observation_id
              WHERE o.run_id=:r AND e.event_kind='orderbook' AND e.source_event_at IS NULL"""),
        "non_orderbook_events_with_source_event_at": q("""SELECT count(*) FROM raw_events e JOIN http_observations o
              ON o.observation_id = e.first_observation_id
              WHERE o.run_id=:r AND e.event_kind<>'orderbook' AND e.source_event_at IS NOT NULL"""),
        "valid_obs_missing_source_response_at": q("""SELECT count(*) FROM http_observations o JOIN observation_parse_events p
              USING (observation_id) WHERE o.run_id=:r AND p.status='VALID' AND o.source_response_at IS NULL"""),
    }
    lat = c.execute(text("""SELECT min(ingested_at - received_at), max(ingested_at - received_at)
                            FROM http_observations WHERE run_id=:r"""), {"r": run_id}).one()
    sample = c.execute(text("""SELECT o.endpoint, o.requested_at, o.received_at, o.source_response_at, o.ingested_at,
                                      e.source_event_at, e.available_at
                               FROM http_observations o JOIN observation_events l USING (observation_id)
                               JOIN raw_events e USING (event_id)
                               WHERE o.run_id=:r ORDER BY o.seq LIMIT 4"""), {"r": run_id}).mappings().all()
    return {"check": "C4_TIME_SEMANTICS", "status": _status(all(x == 0 for x in v.values())),
            "violations": v, "receipt_to_ingest_min": str(lat[0]), "receipt_to_ingest_max": str(lat[1]),
            "rules": ["received_at fixed by collector at body receipt (before DB)",
                      "ingested_at = database write time (set by the DB), never used as receipt time",
                      "source_event_at only from orderbook result.ts; NULL otherwise",
                      "source_response_at = envelope 'time', never an event time",
                      "available_at = parse completion >= received_at"],
            "sample": [{k: iso(v) if isinstance(v, datetime) else v for k, v in dict(s).items()} for s in sample]}


def c5_traceability(c, run_id) -> dict:
    q = lambda sql: c.execute(text(sql), {"r": run_id}).scalar()  # noqa: E731
    v = {
        "obs_without_parse_event": q("""SELECT count(*) FROM http_observations o WHERE o.run_id=:r AND NOT EXISTS
              (SELECT 1 FROM observation_parse_events p WHERE p.observation_id=o.observation_id)"""),
        "obs_with_multiple_parse_events_same_version": q("""SELECT count(*) FROM (SELECT observation_id
              FROM observation_parse_events p JOIN http_observations o USING (observation_id) WHERE o.run_id=:r
              GROUP BY observation_id, parser_version HAVING count(*) > 1) x"""),
        "valid_obs_link_count_mismatch": q("""SELECT count(*) FROM observation_parse_events p
              JOIN http_observations o USING (observation_id) WHERE o.run_id=:r AND p.status='VALID'
              AND p.event_count <> (SELECT count(*) FROM observation_events l WHERE l.observation_id=p.observation_id)"""),
        "non_valid_obs_with_links": q("""SELECT count(*) FROM observation_parse_events p
              JOIN http_observations o USING (observation_id) WHERE o.run_id=:r AND p.status<>'VALID'
              AND EXISTS (SELECT 1 FROM observation_events l WHERE l.observation_id=p.observation_id)"""),
        "events_without_link_to_first_observation": q("""SELECT count(*) FROM raw_events e
              JOIN http_observations o ON o.observation_id=e.first_observation_id WHERE o.run_id=:r
              AND NOT EXISTS (SELECT 1 FROM observation_events l WHERE l.event_id=e.event_id
                              AND l.observation_id=e.first_observation_id)"""),
    }
    chains = c.execute(text("""SELECT e.event_id, e.event_kind, e.content_sha256, o.observation_id, o.seq,
                                      o.request_url, o.payload_sha256, r.run_id, r.code_revision,
                                      (SELECT count(*) FROM observation_events l WHERE l.event_id=e.event_id) AS observations
                               FROM raw_events e JOIN http_observations o ON o.observation_id=e.first_observation_id
                               JOIN collector_runs r ON r.run_id=o.run_id WHERE r.run_id=:r
                               ORDER BY observations DESC, o.seq LIMIT 5"""), {"r": run_id}).mappings().all()
    return {"check": "C5_TRACEABILITY", "status": _status(all(x == 0 for x in v.values()) and bool(chains)),
            "violations": v, "sample_chains": [{k: str(v) for k, v in dict(ch).items()} for ch in chains]}


def _fingerprint(c, table) -> dict:
    n = c.execute(text(f"SELECT count(*) FROM {table}")).scalar()
    md5 = c.execute(text(f"SELECT md5(coalesce(string_agg(t::text, '|' ORDER BY t::text), '')) FROM {table} t")).scalar()
    return {"rows": n, "md5": md5}


def c6_append_only(app_engine, owner_engine) -> dict:
    with app_engine.connect() as c:
        before = {t: _fingerprint(c, t) for t in CHECK_TABLES}
    attempts = []
    for role, eng in (("gor_app", app_engine), ("gor_owner", owner_engine)):
        for t in CHECK_TABLES:
            for op in ("UPDATE", "DELETE", "TRUNCATE"):
                sql = {"UPDATE": f"UPDATE {t} SET {'seq' if t == 'http_observations' else 'observation_id' if t != 'raw_events' else 'event_kind'} = {'seq' if t == 'http_observations' else 'observation_id' if t != 'raw_events' else 'event_kind'}",
                       "DELETE": f"DELETE FROM {t}", "TRUNCATE": f"TRUNCATE {t} CASCADE"}[op]
                outcome, detail = "ALLOWED", None
                with eng.connect() as c:
                    tx = c.begin()
                    try:
                        c.execute(text(sql))
                    except ProgrammingError as e:
                        outcome, detail = "REFUSED", "permission denied" if "permission denied" in str(e).lower() else str(e.orig)[:120]
                    except DBAPIError as e:
                        outcome, detail = "REFUSED", "APPEND_ONLY trigger" if "APPEND_ONLY" in str(e) else str(e.orig)[:120]
                    finally:
                        tx.rollback()
                attempts.append({"role": role, "table": t, "operation": op, "outcome": outcome, "detail": detail})
    with app_engine.connect() as c:
        after = {t: _fingerprint(c, t) for t in CHECK_TABLES}
    allowed = [a for a in attempts if a["outcome"] != "REFUSED"]
    unchanged = before == after
    return {"check": "C6_APPEND_ONLY", "status": _status(not allowed and unchanged),
            "attempts": attempts, "allowed": allowed, "fingerprints_before": before,
            "fingerprints_after": after, "fingerprints_unchanged": unchanged}


# --------------------------------------------------------------------------- runner
def run(*, app_url: str, owner_url: str, out_dir: Path, polls: int, interval_s: float, symbol: str,
        code_revision: str, fetcher: Callable = bybit_spot.fetch, clock: Clock | None = None,
        endpoints: tuple[str, ...] = tuple(bybit_spot.ENDPOINTS)) -> dict:
    clock = clock or SystemClock()
    log = Log(clock)
    out_dir.mkdir(parents=True, exist_ok=True)
    started = clock.now()
    host = socket.gethostname()
    log(f"START runner={RUNNER_VERSION} collector={COLLECTOR_VERSION} parser={PARSER_VERSION} "
        f"revision={code_revision} host={host}")
    app_engine, owner_engine = create_engine(app_url), create_engine(owner_url)
    try:
        with app_engine.connect() as c:
            schema_rev = c.execute(text("SELECT version_num FROM alembic_version")).scalar()
    except Exception as e:
        log(f"BLOCKED database unreachable: {type(e).__name__}")
        report = {"report_type": "M1-02_raw_ingestion", "status": "BLOCKED", "reason": "DATABASE_UNREACHABLE",
                  "code_revision": code_revision, "checked_at": iso(clock.now())}
        (out_dir / "ingestion_report.json").write_text(jdump(report))
        (out_dir / "execution_log.txt").write_text("\n".join(log.lines) + "\n")
        return report
    run_id = deterministic_id("collector_run", {"host": host, "started_at": started, "revision": code_revision})
    config = {"symbol": symbol, "polls": polls, "interval_s": str(interval_s), "endpoints": list(endpoints),
              "parser_version": PARSER_VERSION, "runner_version": RUNNER_VERSION}
    with app_engine.begin() as c:
        insert_run(c, run_id=run_id, code_revision=code_revision, schema_revision=schema_rev, host=host,
                   started_at=started, config=config)
    log(f"RUN run_id={run_id} schema={schema_rev}")

    col = collect(app_engine, run_id=run_id, symbol=symbol, polls=polls, interval_s=interval_s, clock=clock,
                  log=log, fetcher=fetcher, endpoints=endpoints)
    k = col["counters"]
    tech = ("BLOCKED" if k["http_observations"] == 0 and k["transport_failures"] > 0
            else "PASS" if k["db_write_failures"] == 0 and k["transport_failures"] == 0 else "FAIL")
    finished = clock.now()
    with app_engine.begin() as c:
        c.execute(text("""INSERT INTO collector_run_results (run_id, finished_at, http_attempts, http_observations,
                            parse_valid, parse_invalid, parse_no_event, new_events, repeat_links, transport_failures,
                            db_write_failures, technical_status, details)
                          VALUES (:r, :f, :a, :o, :pv, :pi, :pn, :ne, :rl, :tf, :dw, :ts, CAST(:d AS jsonb))"""),
                  {"r": run_id, "f": finished, "a": k["http_attempts"], "o": k["http_observations"],
                   "pv": k["parse_valid"], "pi": k["parse_invalid"], "pn": k["parse_no_event"],
                   "ne": k["new_events"], "rl": k["repeat_links"], "tf": k["transport_failures"],
                   "dw": k["db_write_failures"], "ts": tech, "d": canonical_json({"errors": col["errors"]})})
    log(f"COLLECTED {canonical_json(k)} technical_status={tech}")

    # ---- independent verification (reads back through the application role)
    with app_engine.connect() as c:
        c1 = c1_real_http(c, run_id, endpoints)
        c2, c3, hash_rows = c2_c3_bytes_and_hash(c, run_id, col["received"])
        c4 = c4_time_semantics(c, run_id)
        c5 = c5_traceability(c, run_id)
        manifest_rows = c.execute(text("""
            SELECT o.seq, o.observation_id, o.endpoint, o.request_url, o.http_status, o.requested_at, o.received_at,
                   o.source_response_at, o.ingested_at, o.payload_bytes, o.payload_sha256,
                   p.status AS parse_status, p.reason_codes, p.event_count,
                   coalesce(array_agg(l.event_id ORDER BY l.event_id) FILTER (WHERE l.event_id IS NOT NULL), '{}') AS event_ids
            FROM http_observations o JOIN observation_parse_events p USING (observation_id)
            LEFT JOIN observation_events l USING (observation_id)
            WHERE o.run_id=:r GROUP BY o.observation_id, p.parse_event_id ORDER BY o.seq"""), {"r": run_id}).mappings().all()
        event_rows = c.execute(text("""
            SELECT e.event_id, e.event_kind, e.symbol, e.market_type, e.source_event_at, e.received_at, e.available_at,
                   e.content_sha256, e.first_observation_id,
                   (SELECT count(*) FROM observation_events l WHERE l.event_id=e.event_id) AS observed_times
            FROM raw_events e JOIN http_observations o ON o.observation_id=e.first_observation_id
            WHERE o.run_id=:r ORDER BY e.event_kind, e.received_at, e.event_id"""), {"r": run_id}).mappings().all()
    c6 = c6_append_only(app_engine, owner_engine)
    log(f"CHECKS C1={c1['status']} C2={c2['status']} C3={c3['status']} C4={c4['status']} "
        f"C5={c5['status']} C6={c6['status']}")

    def ser(row):
        return {k: (iso(v) if isinstance(v, datetime) else [str(x) for x in v] if isinstance(v, list)
                    else str(v) if hasattr(v, "hex") and not isinstance(v, (bytes, str)) else v)
                for k, v in dict(row).items()}

    files = {
        "collector_run.json": {"run_id": str(run_id), "collector_version": COLLECTOR_VERSION,
                               "parser_version": PARSER_VERSION, "runner_version": RUNNER_VERSION,
                               "code_revision": code_revision, "schema_revision": schema_rev, "host": host,
                               "started_at": iso(started), "finished_at": iso(finished), "config": config,
                               "counters": k, "technical_status": tech, "errors": col["errors"]},
        "raw_event_manifest.json": {"run_id": str(run_id), "observations": [ser(r) for r in manifest_rows],
                                    "events": [ser(r) for r in event_rows]},
        "hash_verification.json": {"run_id": str(run_id), "C2": c2, "C3": c3, "per_observation": hash_rows},
        "append_only_check.json": {"run_id": str(run_id), **c6},
    }
    for name, obj in files.items():
        (out_dir / name).write_text(jdump(obj), encoding="utf-8")
    log("EVIDENCE files written")
    (out_dir / "execution_log.txt").write_text("\n".join(log.lines) + "\n", encoding="utf-8")

    # C7: evidence package integrity (all files present, JSON parseable, hashed)
    file_hashes, problems = {}, []
    for name in FILES:
        p = out_dir / name
        if not p.exists():
            problems.append(f"MISSING {name}")
            continue
        data = p.read_bytes()
        file_hashes[name] = sha256_hex(data)
        if name.endswith(".json"):
            try:
                json.loads(data)
            except Exception:
                problems.append(f"UNPARSEABLE {name}")
    c7 = {"check": "C7_EVIDENCE_PACKAGE", "status": _status(not problems), "problems": problems,
          "file_sha256": file_hashes}

    checks = [c1, c2, c3, c4, c5, c6, c7]
    statuses = [x["status"] for x in checks]
    overall = ("PASS" if all(s == "PASS" for s in statuses) and tech == "PASS"
               else "BLOCKED" if tech == "BLOCKED" else "FAIL")
    report = {
        "report_type": "M1-02_raw_ingestion", "schema_version": "1.0", "runner_version": RUNNER_VERSION,
        "code_revision": code_revision, "schema_revision": schema_rev,
        "schema_revision_expected": EXPECTED_SCHEMA_REVISION, "run_id": str(run_id),
        "checked_at": iso(clock.now()), "host": host, "source": {"provider": "bybit", "market_type": "spot",
                                                                 "symbol": symbol, "endpoints": list(endpoints)},
        "counters": {"http_attempts": k["http_attempts"], "http_observations": k["http_observations"],
                     "new_economic_events": k["new_events"], "duplicate_links": k["repeat_links"],
                     "parse_valid": k["parse_valid"], "invalid_responses": k["parse_invalid"],
                     "no_event_responses": k["parse_no_event"], "transport_failures": k["transport_failures"],
                     "db_write_failures": k["db_write_failures"]},
        "collector_technical_status": tech,
        "checks": {x["check"]: x["status"] for x in checks},
        "status": overall,
        "status_rule": "PASS only if all seven checks PASS and the collector technical status is PASS; "
                       "BLOCKED if nothing could be received or the database was unreachable; otherwise FAIL",
        "evidence_files": file_hashes,
    }
    report["report_sha256"] = sha256_hex(canonical_json(json.loads(json.dumps(report), parse_float=str)).encode())
    (out_dir / "ingestion_report.json").write_text(jdump(report), encoding="utf-8")
    app_engine.dispose()
    owner_engine.dispose()
    return report


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="M1-02 raw ingestion acceptance runner")
    ap.add_argument("--app-url", required=True)
    ap.add_argument("--owner-url", required=True)
    ap.add_argument("--out", default="evidence/M1-02")
    ap.add_argument("--polls", type=int, default=5)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--symbol", default="BTCUSDT")
    ap.add_argument("--revision", required=True)
    a = ap.parse_args(argv)
    rep = run(app_url=a.app_url, owner_url=a.owner_url, out_dir=Path(a.out), polls=a.polls,
              interval_s=a.interval, symbol=a.symbol, code_revision=a.revision)
    print(json.dumps({k: rep.get(k) for k in ("status", "checks", "counters", "run_id", "report_sha256")}, indent=2))
    return 0 if rep["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
