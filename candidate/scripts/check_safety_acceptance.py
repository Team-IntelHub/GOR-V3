"""Actual PostgreSQL integration of rejection-only frozen-input consumption."""
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from hashlib import sha256
import json
import os
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import psycopg
from psycopg import IsolationLevel
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.replay.safety import SafetyError
from gor.storage.safety_run import (runtime_context,replay_safety_run,publish_safety_run,
    readback_safety_run,SafetyConflict,SafetyPublicationUnknown)
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestError,ManifestConflict,ManifestNotFound
from tests.test_correction_writer import CorrectionTests,insert_record
from tests.m1_05_fixtures import CUT,PRIORITIES

ROOT=Path(__file__).resolve().parents[1]
BASE=Path('/var/lib/wkb-remote/gor-m105-safety-20261011-work')


def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    evidence=Path(os.environ['GOR_SAFETY_EVIDENCE'])
    dsn=os.environ['GOR_SAFETY_DSN'];checks=[]
    def check(name,condition,**detail):
        checks.append(dict(check=name,result='PASS' if condition else 'FAIL',**detail))
        (evidence/'checks-progress.json').write_text(json.dumps(checks,indent=2)+'\n')
        assert condition,name
    def raises(error,fn):
        try:fn()
        except error:return True
        return False
    def conn(read=False):
        c=psycopg.connect(dsn,connect_timeout=5)
        c.execute("SET lock_timeout='5s';SET statement_timeout='10s'");c.commit()
        if read:c.isolation_level=IsolationLevel.REPEATABLE_READ;c.read_only=True
        return c
    def replay(key='original',digest=None):
        with conn(True) as c:return replay_safety_run(c,root=ROOT,publication_key=key,expected_manifest_sha256=digest or draft.manifest_sha256)
    def publish(key='original',digest=None):
        with conn(True) as r,conn() as w:return publish_safety_run(r,w,root=ROOT,publication_key=key,expected_manifest_sha256=digest or draft.manifest_sha256)
    def capture():
        with conn(True) as c:return capture_inputs(c,as_of=cutoff,source_priorities=PRIORITIES,context=context)
    def store(key,d):
        with conn() as c:return publish_manifest(c,publication_key=key,draft=d)
    def counts():
        with conn(True) as c:return c.execute('SELECT (SELECT count(*) FROM decisions),(SELECT count(*) FROM ledger_entries),(SELECT count(*) FROM paper_orders),(SELECT count(*) FROM paper_fills)').fetchone()
    f=CorrectionTests();f.run=uuid4();f.iid=deterministic_id('instrument',{'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
    with conn() as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_safety_test'
        f.conn=c
        c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(f.iid,))
        insert_record(c,'collector_runs',dict(run_id=f.run,collector_version='test',code_revision='task07',schema_revision='0004_input_manifests',source='synthetic',host='safety-test',started_at=CUT,config={}))
        roots={k:f.root(k) for k in ('quote','kline')}
    pending=conn()
    try:
        correction=f.correction(roots['quote'],kind='quote',key='late-safety-quote',seq=1,conn=pending)
        with conn(True) as c:cutoff=c.execute('SELECT clock_timestamp()').fetchone()[0]
        request=dict(contract='gor-safety-request-v1',run_key='task07-offline',origin='synthetic-test-request',
                     at=(cutoff+timedelta(seconds=1)).isoformat(),initial_cash_usd='1000.000000000000',
                     candidates=[dict(instrument_id=str(f.iid),eligibility='EXECUTABLE_CANDIDATE')])
        config=ROOT/'config/safety_replay.json';config.write_text(canonical_json(request))
        context=runtime_context(ROOT);(evidence/'runtime-context.json').write_text(json.dumps(context,indent=2)+'\n')
        draft=capture();store('original',draft)
        before=replay();pending.commit()
    finally:pending.close()
    check('nonempty_rejection_and_opening_ledger',len(json.loads(before)['decisions'])==1 and len(json.loads(before)['ledger_entries'])==2)
    check('delayed_quote_commit_preserves_exact_output',replay()==before)
    after=capture();store('new-quote',after)
    check('new_quote_capture_changes_replay',replay('new-quote',after.manifest_sha256)!=before)
    with conn() as c:
        f.correction(roots['kline'],kind='kline',key='late-safety-kline',seq=2,conn=c)
        # Persist a historical decision cutoff chosen after the correction write.
        newer_cutoff=c.execute('SELECT clock_timestamp()').fetchone()[0]
    check('delayed_kline_commit_preserves_exact_output',replay()==before)
    check('missing_manifest_blocks_publication',raises(ManifestNotFound,lambda:publish('missing')) and counts()==(0,0,0,0))
    check('wrong_hash_blocks_publication',raises(ManifestConflict,lambda:publish(digest='0'*64)) and counts()==(0,0,0,0))
    original_config=config.read_bytes()
    config.write_text(canonical_json({**request,'initial_cash_usd':'999.000000000000'}))
    try:check('changed_config_blocks_replay',raises(ManifestConflict,replay))
    finally:config.write_bytes(original_config)
    with conn() as w,conn(True) as r:
        w.execute('SELECT 1')
        check('caller_transaction_not_committed',raises(ManifestError,lambda:publish_safety_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=draft.manifest_sha256)))
        w.rollback()
    with conn(True) as r:
        check('same_reader_writer_rejected',raises(SafetyError,lambda:publish_safety_run(r,r,root=ROOT,publication_key='original',expected_manifest_sha256=draft.manifest_sha256)))
    with conn(True) as r,conn(True) as w:
        check('readonly_writer_rejected',raises(SafetyError,lambda:publish_safety_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=draft.manifest_sha256)))
    with conn() as c:
        c.execute("CREATE FUNCTION task07_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected failure'; END $$")
        c.execute('CREATE TRIGGER task07_fail BEFORE INSERT ON decisions FOR EACH ROW EXECUTE FUNCTION task07_fail()')
    check('mid_write_failure_rolls_back_all_output',raises(psycopg.Error,publish) and counts()==(0,0,0,0))
    with conn(True) as c:check('no_orphan_signal_after_failure',c.execute('SELECT count(*) FROM signals').fetchone()[0]==0)
    with conn() as c:c.execute('DROP TRIGGER task07_fail ON decisions');c.execute('DROP FUNCTION task07_fail()')
    # Clone only this disposable test database before the first output write.
    # Seed a committed standalone audit to reproduce the reviewer's missed table.
    audit_dsn=dsn.replace('dbname=gor_safety_test','dbname=gor_safety_audit_test')
    with psycopg.connect(dsn.replace('dbname=gor_safety_test','dbname=postgres'),autocommit=True) as c:
        c.execute('CREATE DATABASE gor_safety_audit_test TEMPLATE gor_safety_test')
    with psycopg.connect(audit_dsn) as c:
        c.execute("INSERT INTO opportunity_audits(audit_id,instrument_id,audit_at,window_start,window_end,detected,audit_config_hash,methodology_version,evidence) VALUES(%s,%s,%s,%s,%s,false,%s,'test','{}')",
                  (uuid4(),f.iid,cutoff,cutoff-timedelta(seconds=1),cutoff,'0'*64))
    with conn(True) as r,psycopg.connect(audit_dsn) as w:
        check('committed_standalone_audit_blocks_publication',raises(SafetyConflict,lambda:publish_safety_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=draft.manifest_sha256)))
        check('occupied_audit_probe_no_partial_writes',w.execute('SELECT (SELECT count(*) FROM decisions),(SELECT count(*) FROM ledger_entries),(SELECT count(*) FROM opportunity_audits)').fetchone()==(0,0,1))
    from gor.replay.safety import TABLES,canonical_stream
    from decimal import localcontext
    with conn(True) as c:
        large=c.execute('SELECT 10000000000000000.000000000000::numeric(30,12)').fetchone()[0]
    decimal_rows={t:[] for t in TABLES};decimal_rows['ledger_entries']=[{'amount':large}]
    with localcontext() as precision:
        precision.prec=18
        check('database_decimal_ignores_ambient_precision',json.loads(canonical_stream(decimal_rows))['ledger_entries'][0]['amount']=='10000000000000000.000000000000')
    barrier=Barrier(2)
    def concurrent(_):barrier.wait(timeout=5);return publish()
    with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(concurrent,(0,1)))
    receipt=receipts[0]
    check('concurrent_publish_exactly_one_created',sorted(x.created for x in receipts)==[False,True] and counts()==(1,2,0,0))
    with conn(True) as c:
        actual=readback_safety_run(c,expected_replay_sha256=receipt.replay_sha256)
    check('committed_readback_byte_identical',actual==before)
    (evidence/'canonical-output.json').write_text(actual)
    check('retry_does_not_redeposit',not publish().created and counts()==(1,2,0,0))
    check('different_input_ref_cannot_replace_run',raises(SafetyConflict,lambda:publish('new-quote',after.manifest_sha256)) and counts()==(1,2,0,0))
    with conn(True) as c:
        check('expected_output_hash_required',raises(SafetyConflict,lambda:readback_safety_run(c,expected_replay_sha256='0'*64)))
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,n):return getattr(self.c,n)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('test lost acknowledgement AFTER retry commit')
    with conn(True) as r,conn() as w:
        check('lost_ack_no_success_receipt',raises(SafetyPublicationUnknown,lambda:publish_safety_run(r,LostAck(w),root=ROOT,publication_key='original',expected_manifest_sha256=draft.manifest_sha256)))
    with conn(True) as c:check('fresh_probe_after_unknown_commit',readback_safety_run(c,expected_replay_sha256=receipt.replay_sha256)==before)
    with conn() as c:
        check('decision_append_only',raises(psycopg.Error,lambda:c.execute("UPDATE decisions SET action='ENTER'")))
        c.rollback()
    with conn() as c:
        c.execute("INSERT INTO ledger_entries VALUES(%s,%s,%s,'cash:USD','USD',1,'unbalanced-test')",(uuid4(),uuid4(),cutoff))
        check('unbalanced_ledger_rejected_at_commit',raises(psycopg.Error,c.commit))
        c.rollback()
    with conn(True) as c:
        balances=c.execute('SELECT transaction_id,currency,sum(amount) FROM ledger_entries GROUP BY transaction_id,currency').fetchall()
        check('stored_ledger_balanced',len(balances)==1 and all(r[2]==0 for r in balances))
        check('no_trade_output',counts()==(1,2,0,0) and c.execute('SELECT count(*) FROM positions').fetchone()[0]==0)
    check('final_replay_still_matches',replay()==before)
    result=dict(status='PASS',total=len(checks),skipped=0,checks=checks,replay_sha256=receipt.replay_sha256,
        counts=dict(decisions=1,ledger_entries=2,orders=0,fills=0),
        limitations=['Synthetic caller request, not detected opportunity','Rejection-only, full verifier unimplemented',
        'Opening virtual capital ledger, not trade/fill/PnL accounting','One isolated run per database',
        'Offline pinned business time, not original live decision','No full M1-05/M1-06/M1-07 acceptance'])
    (evidence/'safety-results.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))


if __name__=='__main__':main()
