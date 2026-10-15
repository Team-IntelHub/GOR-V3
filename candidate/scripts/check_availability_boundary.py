"""Characterize schema0003 availability; NOT a passing M1-05 acceptance suite.

Only the fresh private task05 cluster created by run_availability_pg.py is allowed.
Synthetic quote/kline data; no networking; explicit event barriers, no sleeps.
Known-broken historical stability is reported as FAIL, never xfail/pass.
"""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import psycopg
from psycopg import IsolationLevel

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / 'src'), str(ROOT)]
from tests.test_correction_writer import CorrectionTests, insert_record
from tests.m1_05_fixtures import CUT, PRIORITIES
from gor.core.ids import deterministic_id
from gor.storage.historical import read_inputs

BASE = Path('/var/lib/wkb-remote/gor-m105-availability-20261011-work')
BIN = Path('/var/lib/wkb-remote/pg16/root/usr/lib/postgresql/16/bin')
TABLES = ('raw_events', 'market_snapshots', 'klines', 'http_observations',
          'raw_correction_assertions', 'observation_events', 'observation_parse_events')


def main():
    if ROOT.parent != BASE or os.getuid() == 0:
        raise RuntimeError('wrong isolated directory/account')
    data = Path(os.environ['GOR_AVAILABILITY_DATA'])
    attempt = data.name.removeprefix('data-')
    if not attempt.isdigit() or data != BASE / ('data-' + attempt):
        raise RuntimeError('only own task05 data directory allowed')
    dsn = os.environ['GOR_AVAILABILITY_DSN']
    out = ROOT / 'evidence/M1-05-availability-20261011' / ('attempt-' + attempt)
    checks = []

    def check(name, ok, **details):
        checks.append(dict(check=name, result='PASS' if ok else 'FAIL', **details))
        if not ok and not name.startswith('historical_cutoff_stability_'):
            raise AssertionError(name)

    def connect(read=False):
        c = psycopg.connect(dsn, connect_timeout=5)
        if read:
            c.isolation_level = IsolationLevel.REPEATABLE_READ
            c.read_only = True
        return c

    def selected(cutoff, conn=None):
        if conn is not None:
            return read_inputs(conn, as_of=cutoff, source_priorities=PRIORITIES)
        with connect(read=True) as c:
            return read_inputs(c, as_of=cutoff, source_priorities=PRIORITIES)

    def counts():
        with connect(read=True) as c:
            return {t: c.execute('SELECT count(*) FROM ' + t).fetchone()[0] for t in TABLES}

    def clock():
        with connect(read=True) as c:
            return c.execute('SELECT clock_timestamp()').fetchone()[0]

    fixture = CorrectionTests()
    fixture.run = uuid4()
    fixture.iid = deterministic_id('instrument', {'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
    with connect() as c:
        identity = c.execute("SELECT current_database(),current_setting('data_directory'),current_setting('listen_addresses'),current_setting('fsync'),current_setting('synchronous_commit'),current_setting('full_page_writes')").fetchone()
        assert identity == ('gor_m105_availability_test', str(data), '', 'on', 'on', 'on'), identity
        assert c.execute('SELECT version_num FROM alembic_version').fetchone()[0] == '0003_explicit_corrections'
        fixture.conn = c
        c.execute("INSERT INTO instruments(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES (%s,'bybit','BTCUSDT','spot','BTC','USDT')", (fixture.iid,))
        insert_record(c, 'collector_runs', dict(run_id=fixture.run,collector_version='test',code_revision='task05',schema_revision='0003_explicit_corrections',source='synthetic',host='availability-test',started_at=CUT,config={}))
        roots = {kind:fixture.root(kind) for kind in ('quote', 'kline')}

    tips = {}
    for index, kind in enumerate(roots):
        with connect() as writer:
            result = fixture.correction(roots[kind], kind=kind, key='delayed-' + kind, seq=index + 1, conn=writer)
            # Capture a real database clock cutoff while the write is still open.
            cutoff = clock()
            with connect(read=True) as observer:
                before = selected(cutoff, observer)
                check('uncommitted_invisible_' + kind,
                      str(result.event_id) not in {r['normalized']['event_id'] for r in before.records})
                commit_requested_at = clock()
                writer.commit()
                commit_ack_observed_at = clock()
                stable = selected(cutoff, observer)
                check('same_mvcc_snapshot_stable_' + kind,
                      before.canonical_input == stable.canonical_input,
                      input_sha256=before.input_sha256)
            later = selected(cutoff)
            # This is the regression under investigation, not an expected-pass.
            check('historical_cutoff_stability_' + kind,
                  before.canonical_input == later.canonical_input,
                  cutoff=cutoff.isoformat(),
                  commit_requested_at=commit_requested_at.isoformat(),
                  commit_ack_observed_at=commit_ack_observed_at.isoformat(),
                  before_sha256=before.input_sha256, after_sha256=later.input_sha256,
                  before_event_ids=[r['normalized']['event_id'] for r in before.records],
                  after_event_ids=[r['normalized']['event_id'] for r in later.records],
                  correction_event_id=str(result.event_id))
            assert cutoff <= commit_requested_at <= commit_ack_observed_at
            tips[kind] = result.event_id

    cutoff = clock()
    before = selected(cutoff)
    before_counts = counts()
    with connect() as writer:
        fixture.correction(tips['quote'], 13, minute=2, key='rollback', seq=10, conn=writer)
        check('rollback_pending_invisible', counts() == before_counts)
        writer.rollback()
    check('rollback_all_tables_and_hash_unchanged',
          counts() == before_counts and selected(cutoff).canonical_input == before.canonical_input,
          counts=before_counts, input_sha256=before.input_sha256)

    # A confirmed committed correction plus an in-flight successor at crash time.
    with connect() as writer:
        durable = fixture.correction(tips['quote'], 14, minute=3, key='durable', seq=20, conn=writer)
    durable_cutoff = clock()
    durable_view = selected(durable_cutoff)
    durable_counts = counts()
    inflight = connect()
    try:
        unfinished = fixture.correction(durable.event_id, 15, minute=4, key='inflight', seq=21, conn=inflight)
        assert counts() == durable_counts
        # Only pg_ctl for this exact owned disposable data directory, no service restart.
        for name, args in (
            ('crash-immediate', ['-m', 'immediate', '-w', '-t', '30', 'stop']),
            ('crash-restart', ['-l', str(BASE / ('postgres-' + attempt + '.log')), '-w', '-t', '30', 'start']),
        ):
            result = subprocess.run([str(BIN/'pg_ctl'), '-D', str(data), *args], capture_output=True, text=True, timeout=40)
            (out / (name + '.log')).write_text(result.stdout + result.stderr)
            assert result.returncode == 0, (name, result.stdout, result.stderr)
    finally:
        inflight.close()
    with connect(read=True) as c:
        assert c.execute("SELECT current_setting('data_directory'),current_setting('listen_addresses')").fetchone() == (str(data), '')
        recovery_done = not c.execute('SELECT pg_is_in_recovery()').fetchone()[0]
        check('crash_committed_event_and_hash_survive', recovery_done and
              selected(durable_cutoff, c).canonical_input == durable_view.canonical_input,
              input_sha256=durable_view.input_sha256, event_id=str(durable.event_id))
        check('crash_uncommitted_event_absent', c.execute('SELECT count(*) FROM raw_events WHERE event_id=%s', (unfinished.event_id,)).fetchone()[0] == 0)
    check('crash_all_table_counts_preserved', counts() == durable_counts, counts=durable_counts)
    with connect() as writer:
        repeated = fixture.correction(tips['quote'], 14, minute=3, key='durable', seq=20, conn=writer)
    check('post_crash_exact_retry_once', not repeated.created and repeated.event_id == durable.event_id and counts() == durable_counts)
    with connect() as writer:
        retried = fixture.correction(durable.event_id, 15, minute=4, key='inflight', seq=21, conn=writer)
    with connect() as writer:
        repeated = fixture.correction(durable.event_id, 15, minute=4, key='inflight', seq=21, conn=writer)
    check('post_crash_uncommitted_retry_once', retried.created and not repeated.created and retried.event_id == repeated.event_id == unfinished.event_id)

    report = dict(task='GOR-CODEX-20261011-05', execution='COMPLETED',
                  acceptance='FAIL' if any(c['result']=='FAIL' for c in checks) else 'PASS',
                  checks=checks, totals={s:sum(c['result']==s for c in checks) for s in ('PASS','FAIL')},
                  skipped=0, fixture_scope='synthetic Bybit spot BTCUSDT quote and closed1m kline',
                  retained_counts=counts(), identity=list(identity),
                  limits=['DB process crash, not power loss or disk loss',
                          'clock_timestamp is diagnostic instrumentation only, no business clock change',
                          'No decision/ledger replay or publication protocol implemented'])
    (out/'availability-results.json').write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps(report, indent=2), flush=True)
    return 1 if report['acceptance']=='FAIL' else 0


if __name__ == '__main__':
    raise SystemExit(main())
