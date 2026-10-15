"""Independent committed-fixture checks against a dedicated disposable database."""
import json
import os
import sys
from pathlib import Path
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4
import psycopg
from psycopg import IsolationLevel

ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'src'),str(ROOT)]
from tests.test_correction_writer import CorrectionTests, insert_record
from tests.m1_05_fixtures import CUT, PRIORITIES
from gor.core.ids import deterministic_id
from gor.storage.corrections import CorrectionError
from gor.storage.historical import read_inputs


def main():
    dsn=os.environ['GOR_CORRECTION_ACCEPTANCE_DSN']
    if os.environ.get('GOR_CORRECTION_FIXTURES')!='isolated-only':raise RuntimeError('fixture opt-in required')
    checks=[]
    fixture=CorrectionTests()
    fixture.conn=psycopg.connect(dsn)
    with fixture.conn as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_m105_corrections_acceptance'
        fixture.run=uuid4()
        fixture.iid=deterministic_id('instrument',{'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
        c.execute("INSERT INTO instruments(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES (%s,'bybit','BTCUSDT','spot','BTC','USDT')",(fixture.iid,))
        insert_record(c,'collector_runs',dict(run_id=fixture.run,collector_version='test',code_revision='candidate',schema_revision='0003_explicit_corrections',source='synthetic',host='acceptance',started_at=CUT,config={}))
        roots={k:fixture.root(k) for k in ('quote','kline')}

    def selected(minute):
        with psycopg.connect(dsn) as conn:
            conn.isolation_level=IsolationLevel.REPEATABLE_READ
            return read_inputs(conn,as_of=CUT+timedelta(minutes=minute),source_priorities=PRIORITIES)

    before=selected(0)
    assert len(before.records)==2
    latest={}
    for kind in roots:
        with psycopg.connect(dsn) as c:
            second=fixture.correction(roots[kind],kind=kind,key=kind+'-1',seq=10 if kind=='quote' else 20,conn=c)
        with psycopg.connect(dsn) as c:
            third=fixture.correction(second.event_id,10,kind,2,kind+'-2',11 if kind=='quote' else 21,conn=c)
        latest[kind]=third.event_id
    after=selected(0)
    assert before.canonical_input==after.canonical_input
    checks.append({'check':'old_cutoff_after_both_committed_chains','result':'PASS','sha256':before.input_sha256})
    for minute,value in ((0,'10.000000000000'),(1,'12.000000000000'),(2,'10.000000000000')):
        view=selected(minute)
        assert len(view.records)==2
        assert all(r['normalized']['bid' if r['table']=='market_snapshots' else 'close']==value for r in view.records)
        checks.append({'check':'committed_quote_and_kline_asof_'+str(minute),'result':'PASS','sha256':view.input_sha256})
    assert {r['normalized']['event_id'] for r in selected(2).records}=={str(v) for v in latest.values()}

    def race(parent,same):
        barrier=Barrier(2)
        def worker(index):
            try:
                with psycopg.connect(dsn) as conn:
                    conn.execute("SET LOCAL lock_timeout='5s'")
                    barrier.wait(timeout=5)
                    result=fixture.correction(parent,13,minute=3 if not same else 4,key=('retry' if same else 'fork-'+str(index)),seq=(40 if same else 30+index),conn=conn)
                return {'status':'OK','event_id':str(result.event_id),'created':result.created}
            except CorrectionError as exc:
                return {'status':'REJECTED','error':str(exc)}
        with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(worker,(0,1)))
        if same:
            assert all(r['status']=='OK' for r in results),results
            assert sorted(r['created'] for r in results)==[False,True],results
            assert len({r['event_id'] for r in results})==1
        else:
            assert sorted(r['status'] for r in results)==['OK','REJECTED'],results
            assert next(r for r in results if r['status']=='REJECTED')['error']=='predecessor already corrected',results
        checks.append({'check':'concurrent_identical_retry' if same else 'concurrent_fork','result':'PASS','outcomes':results})
        return next(r['event_id'] for r in results if r['status']=='OK')
    winner=race(latest['quote'],False)
    last=race(winner,True)
    with psycopg.connect(dsn) as c:
        fixture.correction(last,14,minute=5,key='caller-rollback',seq=50,conn=c)
        assert c.info.transaction_status==psycopg.pq.TransactionStatus.INTRANS
        assert c.execute('SELECT count(*) FROM raw_events').fetchone()[0]==9
        with psycopg.connect(dsn) as observer:
            assert observer.execute('SELECT count(*) FROM raw_events').fetchone()[0]==8
        c.rollback()
    checks.append({'check':'successful_idle_connection_write_requires_caller_commit','result':'PASS'})
    with psycopg.connect(dsn) as c:
        counts={t:c.execute('SELECT count(*) FROM '+t).fetchone()[0] for t in ('raw_events','http_observations','raw_correction_assertions','observation_events')}
        assert counts=={'raw_events':8,'http_observations':6,'raw_correction_assertions':6,'observation_events':6},counts
        # Raw and provenance remain immutable even through direct SQL.
        for statement in ("UPDATE raw_events SET provider=provider", "DELETE FROM raw_correction_assertions", "TRUNCATE raw_correction_assertions"):
            try:
                with c.transaction():c.execute(statement)
            except psycopg.Error:pass
            else:raise AssertionError('append-only guard missing')
    checks.append({'check':'committed_counts_and_append_only_guards','result':'PASS','rows_retained_in_stopped_isolated_cluster':counts})
    print(json.dumps({'status':'PASS','checks':checks},indent=2))


if __name__=='__main__':main()
