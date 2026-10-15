"""Committed/concurrent/crash tests of the real immutable-input API and schema."""
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import sys
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import psycopg
from psycopg import IsolationLevel

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT/'src'), str(ROOT)]
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.storage.input_manifest import (InputDraft, capture_inputs, publish_manifest,
    load_manifest, validate_draft, ManifestError, ManifestNotFound, ManifestConflict, PublicationUnknown)
from tests.test_correction_writer import CorrectionTests, insert_record
from tests.m1_05_fixtures import CUT, PRIORITIES

BASE = Path('/var/lib/wkb-remote/gor-m105-manifest-20261011-work')
BIN = Path('/var/lib/wkb-remote/pg16/root/usr/lib/postgresql/16/bin')


def main():
    assert ROOT.parent == BASE and os.getuid() != 0
    data = Path(os.environ['GOR_MANIFEST_DATA']);attempt=data.name.removeprefix('data-')
    assert attempt.isdigit() and data == BASE/('data-'+attempt)
    evidence=ROOT/'evidence/M1-05-manifest-20261011'/('attempt-'+attempt)
    dsn=os.environ['GOR_MANIFEST_DSN']
    checks=[]
    def check(name,condition,**detail):
        checks.append(dict(check=name,result='PASS' if condition else 'FAIL',**detail))
        (evidence/'checks-progress.json').write_text(json.dumps(checks,indent=2)+'\n')
        assert condition,name
    def conn(read=False):
        c=psycopg.connect(dsn,connect_timeout=5)
        if read:c.isolation_level=IsolationLevel.REPEATABLE_READ;c.read_only=True
        return c
    def capture(cutoff):
        with conn(True) as c:return capture_inputs(c,as_of=cutoff,source_priorities=PRIORITIES,context=context)
    def publish(key,draft):
        with conn() as c:return publish_manifest(c,publication_key=key,draft=draft)
    def load(key,draft,ctx=None):
        with conn(True) as c:return load_manifest(c,publication_key=key,expected_manifest_sha256=draft.manifest_sha256,expected_context=context if ctx is None else ctx)
    def count():
        with conn(True) as c:return c.execute('SELECT count(*) FROM input_manifests').fetchone()[0]
    def clock():
        with conn(True) as c:return c.execute('SELECT clock_timestamp()').fetchone()[0]
    def raises(error,fn):
        try:fn()
        except error:return True
        return False
    def stage(c,key,draft):
        _,selection=validate_draft(draft)
        c.execute('INSERT INTO input_manifests(publication_key,manifest_sha256,input_sha256,canonical_manifest) VALUES(%s,%s,%s,%s)',(key,draft.manifest_sha256,selection.input_sha256,draft.canonical_manifest))

    source_hashes={str(p.relative_to(ROOT)):hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'src').rglob('*.py'))}
    deps={name:importlib.metadata.version(name) for name in ('psycopg','alembic','SQLAlchemy')}
    context=dict(code_identity='source-export-sha256:'+hashlib.sha256(canonical_json(source_hashes).encode()).hexdigest(),
        dependency_identity='installed-subset-sha256:'+hashlib.sha256(canonical_json(deps).encode()).hexdigest(),
        config_hashes={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in sorted((ROOT/'config').glob('*.yaml'))},
        schema_revision='0004_input_manifests',seed=0,fee_schedule_ids=[])
    (evidence/'fixture-context.json').write_text(json.dumps(dict(context=context,installed_subset=deps,source_hashes=source_hashes),indent=2)+'\n')
    fixture=CorrectionTests();fixture.run=uuid4()
    fixture.iid=deterministic_id('instrument',{'venue':'bybit','symbol':'BTCUSDT','type':'spot'})
    with conn() as c:
        assert c.execute("SELECT current_database(),current_setting('data_directory'),current_setting('listen_addresses')").fetchone()==('gor_m105_manifest_test',str(data),'')
        fixture.conn=c
        c.execute("INSERT INTO instruments(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT')",(fixture.iid,))
        insert_record(c,'collector_runs',dict(run_id=fixture.run,collector_version='test',code_revision='task06',schema_revision='0004_input_manifests',source='synthetic',host='manifest-test',started_at=CUT,config={}))
        roots={kind:fixture.root(kind) for kind in ('quote','kline')}

    for i,kind in enumerate(roots):
        with conn() as writer:
            correction=fixture.correction(roots[kind],kind=kind,key='late-'+kind,seq=i+1,conn=writer)
            cutoff=clock();before=capture(cutoff)
            receipt=publish('before-'+kind,before)
            check('durable_readback_before_commit_'+kind,load(receipt.publication_key,before).selection.canonical_input==validate_draft(before)[1].canonical_input)
            check('capture_excludes_uncommitted_'+kind,str(correction.event_id) not in {r['normalized']['event_id'] for r in validate_draft(before)[1].records})
            writer.commit()
        after=capture(cutoff)
        check('pinned_history_stable_after_delayed_commit_'+kind,load('before-'+kind,before).selection.canonical_input==validate_draft(before)[1].canonical_input and before.manifest_sha256!=after.manifest_sha256,
              before_sha=before.manifest_sha256,after_sha=after.manifest_sha256,cutoff=cutoff.isoformat())
        publish('after-'+kind,after)
        check('new_capture_sees_committed_correction_'+kind,str(correction.event_id) in {r['normalized']['event_id'] for r in load('after-'+kind,after).selection.records})
    draft=after
    original=load('after-kline',draft).selection.canonical_input
    with conn() as c:
        check('instrument_identity_already_immutable',raises(psycopg.Error,lambda:c.execute("UPDATE instruments SET symbol='BTCUSDT_fixture_changed' WHERE instrument_id=%s",(fixture.iid,))))
        c.rollback()
    with conn() as c:c.execute("UPDATE instruments SET metadata='{\"fixture_revision\":1}'::jsonb WHERE instrument_id=%s",(fixture.iid,))
    check('pinned_input_survives_instrument_metadata_change',load('after-kline',draft).selection.canonical_input==original)
    with conn() as c:c.execute("UPDATE instruments SET metadata='{}'::jsonb WHERE instrument_id=%s",(fixture.iid,))

    with conn() as c:
        check('capture_rejects_writable_reader',raises(ManifestError,lambda:capture_inputs(c,as_of=CUT,source_priorities=PRIORITIES,context=context)))
    with conn(True) as c:
        c.execute('SELECT 1')
        check('capture_rejects_existing_snapshot',raises(ManifestError,lambda:capture_inputs(c,as_of=CUT,source_priorities=PRIORITIES,context=context)))
    with conn(True) as c:
        c.isolation_level=IsolationLevel.READ_COMMITTED
        check('capture_rejects_read_committed',raises(ManifestError,lambda:capture_inputs(c,as_of=CUT,source_priorities=PRIORITIES,context=context)))
    with conn() as c:
        c.execute('SELECT 1')
        check('publish_refuses_caller_transaction',raises(ManifestError,lambda:publish_manifest(c,publication_key='owned-tx',draft=draft)))
    with conn() as c:
        c.execute('SET synchronous_commit=off');c.commit()
        check('publish_rejects_async_commit',raises(ManifestError,lambda:publish_manifest(c,publication_key='async',draft=draft)))
    check('missing_reference_no_fallback',raises(ManifestNotFound,lambda:load('missing',draft)))
    check('context_mismatch_no_fallback',raises(ManifestConflict,lambda:load('after-kline',draft,{**context,'seed':1})))
    with conn(True) as c:
        check('expected_hash_mismatch',raises(ManifestConflict,lambda:load_manifest(c,publication_key='after-kline',expected_manifest_sha256='0'*64,expected_context=context)))
    with conn(True) as c:
        c.execute('SELECT 1')
        check('load_rejects_stale_snapshot',raises(ManifestError,lambda:load_manifest(c,publication_key='after-kline',expected_manifest_sha256=draft.manifest_sha256,expected_context=context)))
    envelope=json.loads(draft.canonical_manifest);inner=json.loads(envelope['canonical_input'])
    inner['records'][0]['effective_available_at']='2099-01-01T00:00:00.000000Z'
    envelope['canonical_input']=canonical_json(inner)
    check('tampered_record_rejected',raises(ManifestError,lambda:publish('tampered',InputDraft(canonical_json(envelope)))))
    for name,sql in [('update','UPDATE input_manifests SET manifest_sha256=manifest_sha256'),('delete','DELETE FROM input_manifests'),('truncate','TRUNCATE input_manifests')]:
        with conn() as c:
            check('db_append_only_'+name,raises(psycopg.Error,lambda:c.execute(sql)))
            c.rollback()
    with conn() as c:
        check('db_rejects_wrong_hash',raises(psycopg.Error,lambda:c.execute('INSERT INTO input_manifests VALUES(%s,%s,%s,%s)',('bad-hash','0'*64,'0'*64,draft.canonical_manifest))))
        c.rollback()

    # Same key, same bytes serializes via unique constraint; changed context conflicts.
    barrier=Barrier(2);before_count=count()
    def retry(_):
        with conn() as c:
            c.execute("SET lock_timeout='5s'");c.commit();barrier.wait(timeout=5)
            return publish_manifest(c,publication_key='concurrent',draft=draft)
    with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(retry,(0,1)))
    check('concurrent_same_identity_once',sorted(r.created for r in results)==[False,True] and count()==before_count+1)
    changed=json.loads(draft.canonical_manifest);changed['context']['seed']=1
    check('same_key_changed_context_conflicts',raises(ManifestConflict,lambda:publish('concurrent',InputDraft(canonical_json(changed)))))

    with conn() as writer:
        stage(writer,'rollback',draft)
        check('uncommitted_manifest_unresolvable',raises(ManifestNotFound,lambda:load('rollback',draft)))
        writer.rollback()
    check('rolled_back_manifest_absent',raises(ManifestNotFound,lambda:load('rollback',draft)))

    # Actual SQL commit with its acknowledgement hidden by a test adapter. This
    # is explicit fault injection, not a claim of a physical network outage.
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,n):return getattr(self.c,n)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('injected acknowledgement loss AFTER actual commit')
    with conn() as writer:
        check('lost_ack_returns_unknown_no_receipt',raises(PublicationUnknown,lambda:publish_manifest(LostAck(writer),publication_key='lost-ack',draft=draft)))
    check('lost_ack_fresh_probe_resolves_exact_bytes',load('lost-ack',draft).selection.canonical_input==original)
    check('lost_ack_retry_not_duplicate',not publish('lost-ack',draft).created)

    durable=publish('crash-durable',draft)
    pending=conn()
    try:
        stage(pending,'crash-pending',draft)
        for name,args in [('crash-immediate',['-m','immediate','-w','-t','30','stop']),('crash-restart',['-l',str(BASE/('postgres-'+attempt+'.log')),'-w','-t','30','start'])]:
            r=subprocess.run([str(BIN/'pg_ctl'),'-D',str(data),*args],capture_output=True,text=True,timeout=40)
            (evidence/(name+'.log')).write_text(r.stdout+r.stderr);assert r.returncode==0
    finally:pending.close()
    check('committed_manifest_survives_crash',load('crash-durable',draft).selection.canonical_input==original)
    check('uncommitted_manifest_absent_after_crash',raises(ManifestNotFound,lambda:load('crash-pending',draft)))
    check('committed_manifest_retry_after_crash_once',not publish('crash-durable',draft).created)
    check('uncommitted_manifest_retry_after_crash_once',publish('crash-pending',draft).created and not publish('crash-pending',draft).created)
    with conn(True) as c:
        check('recovery_complete_private_socket',c.execute("SELECT pg_is_in_recovery(),current_setting('listen_addresses'),current_setting('data_directory')").fetchone()==(False,'',str(data)))
    result=dict(status='PASS',checks=checks,total=len(checks),skipped=0,retained_manifests=count(),
        limitations=['Synthetic Bybit quote/closed1m kline fixtures','Fault-injected commit acknowledgement loss, not physical network failure',
                     'DB process crash, not host power loss','Input snapshots only; no detector/decision/ledger pipeline or live deployment',
                     'Code export/config hashes and installed dependency subset, not verified Git HEAD/full lock provenance'])
    (evidence/'manifest-results.json').write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2),flush=True)


if __name__=='__main__':main()
