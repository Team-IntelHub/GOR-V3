"""Actual isolated PostgreSQL acceptance; fictional data/account overlay only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import asdict
from hashlib import sha256
import json,os
from pathlib import Path
from threading import Barrier
import psycopg
from psycopg import IsolationLevel,sql
import yaml
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestError,ManifestConflict,ManifestNotFound
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from gor.verification.persistence import TABLES,VerifiedRunError
from gor.storage.verified_run import publish_verified_run,replay_verified_run,readback_verified_run,VerifiedRunConflict,VerifiedPublicationUnknown
from tests.verifier_fixtures import book,evidence
from tests.m1_05_fixtures import CUT,IID,PRIORITIES
from tests.test_correction_writer import insert_record

ROOT=Path(__file__).resolve().parents[1]
BASE=Path('/var/lib/wkb-remote/gor-m105-publisher-20261011-work')


def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PUBLISHER_EVIDENCE']);dsn=os.environ['GOR_PUBLISHER_DSN'];checks=[]
    def check(name,ok):
        checks.append(dict(check=name,result='PASS' if ok else 'FAIL'));(ev/'checks-progress.json').write_text(json.dumps(checks,indent=2));assert ok,name
    def raises(error,fn):
        try:fn()
        except error:return True
        return False
    def conn(read=False,target=dsn):
        c=psycopg.connect(target,connect_timeout=5);c.execute("SET lock_timeout='5s';SET statement_timeout='10s'");c.commit()
        if read:c.isolation_level=IsolationLevel.REPEATABLE_READ;c.read_only=True
        return c
    def clone(name,template='gor_publisher_test'):
        with psycopg.connect(dsn.replace('dbname=gor_publisher_test','dbname=postgres'),autocommit=True) as c:
            c.execute(sql.SQL('CREATE DATABASE {} TEMPLATE {}').format(sql.Identifier(name),sql.Identifier(template)))
        return dsn.replace('dbname=gor_publisher_test','dbname='+name)
    def seed(target,changed=False):
        row=book()
        if changed:row.normalized['last']=123
        payload={'fixture':'publisher-test','book':row.normalized['depth']};h=sha256(canonical_json(payload).encode()).hexdigest()
        raw={**row.raw,'payload':payload,'payload_sha256':h,'content_sha256':h,'schema_version':'synthetic-task09','collector_version':'test-only','market_type':'spot','symbol':'BTCUSDT'}
        with conn(target=target) as c:
            c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(IID,))
            insert_record(c,'raw_events',raw);insert_record(c,'market_snapshots',dict(row.normalized))
    def capture(key,target=dsn):
        with conn(True,target) as c:d=capture_inputs(c,as_of=CUT,source_priorities=PRIORITIES,context=verification_context(ROOT))
        with conn(target=target) as c:publish_manifest(c,publication_key=key,draft=d)
        return d
    def replay(key='original',digest=None,target=dsn):
        with conn(True,target) as c:return replay_verified_run(c,root=ROOT,publication_key=key,expected_manifest_sha256=digest or original.manifest_sha256)
    def publish(key='original',digest=None,target=dsn):
        with conn(True,target) as r,conn(target=target) as w:return publish_verified_run(r,w,root=ROOT,publication_key=key,expected_manifest_sha256=digest or original.manifest_sha256)
    def counts(target=dsn):
        with conn(True,target) as c:return {t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    def empty(target=dsn):return not any(counts(target).values())
    empty_template=clone('publisher_empty')
    seed(dsn);config=ROOT/'config/verification_inputs.json';base=evidence();raw=canonical_json(base);config.write_text(raw)
    original=capture('original');expected=replay();digest=sha256(expected.encode()).hexdigest()
    (ev/'expected-stream.json').write_text(expected);(ev/'pinned-input-manifest.json').write_text(original.canonical_manifest)
    (ev/'runtime-context.json').write_text(json.dumps(verification_context(ROOT),indent=2))
    blank=clone('publisher_blank');negative=clone('publisher_negative');precision=clone('publisher_precision');lost=clone('publisher_lost');killed=clone('publisher_killed');fee_partial=clone('publisher_fee_partial')
    check('expected_pass_stream',json.loads(expected)['verifications'][0]['status']=='PASS')
    check('missing_manifest_blocks_all_writes',raises(ManifestNotFound,lambda:publish('missing')) and empty())
    check('wrong_manifest_hash_blocks_all_writes',raises(ManifestConflict,lambda:publish(digest='0'*64)) and empty())
    with conn() as w,conn(True) as r:
        w.execute('SELECT 1');check('active_caller_transaction_rejected',raises(ManifestError,lambda:publish_verified_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)));w.rollback()
    with conn(True) as r:
        check('same_connection_rejected',raises(VerifiedRunError,lambda:publish_verified_run(r,r,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    with conn(True) as r,conn(True) as w:
        check('readonly_writer_rejected',raises(VerifiedRunError,lambda:publish_verified_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    with conn(True) as r,conn() as w:
        w.execute('SET synchronous_commit=off');w.commit()
        check('asynchronous_writer_rejected',raises(VerifiedRunError,lambda:publish_verified_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    changed=deepcopy(base);changed['fees']['taker_bps']='11';config.write_text(canonical_json(changed))
    check('changed_evidence_blocks_old_manifest',raises(ManifestConflict,publish) and empty());config.write_text(raw)
    with conn() as c:
        c.execute("CREATE FUNCTION task09_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected midwrite'; END $$")
        c.execute('CREATE TRIGGER task09_fail BEFORE INSERT ON verifications FOR EACH ROW EXECUTE FUNCTION task09_fail()')
    check('mid_write_error_rolls_back_fee_signal_and_transitions',raises(psycopg.Error,publish) and empty())
    with conn() as c:c.execute('DROP TRIGGER task09_fail ON verifications');c.execute('DROP FUNCTION task09_fail()')
    # A distinct DB can carry the same manifest with different FK source rows.
    mismatch=clone('publisher_mismatch','publisher_empty');seed(mismatch,True)
    with conn(target=mismatch) as c:publish_manifest(c,publication_key='original',draft=original)
    with conn(True) as r,conn(target=mismatch) as w:
        check('copied_manifest_with_mismatched_quote_refused',raises(VerifiedRunConflict,lambda:publish_verified_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    check('mismatched_quote_has_no_partial_output',empty(mismatch))
    with conn(True) as r,conn(target=empty_template) as w:
        check('writer_without_manifest_refused',raises(VerifiedRunConflict,lambda:publish_verified_run(r,w,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    fee=json.loads(expected)['fee_schedules'][0]
    with conn(target=fee_partial) as c:insert_record(c,'fee_schedules',fee)
    check('partial_matching_fee_without_run_refused',raises(VerifiedRunConflict,lambda:publish(target=fee_partial)) and counts(fee_partial)['verifications']==0)
    # NUMERIC(10,4) may round a valid calculator decimal. Never silently publish it.
    changed=deepcopy(base);changed['fees']['taker_bps']='10.00001';config.write_text(canonical_json(changed));d=capture('precision',precision)
    check('fee_precision_coercion_rolls_back',raises(VerifiedRunConflict,lambda:publish('precision',d.manifest_sha256,precision)) and empty(precision));config.write_text(raw)
    changed=deepcopy(base);changed['fees']=None;config.write_text(canonical_json(changed));d=capture('negative',negative)
    nr=publish('negative',d.manifest_sha256,negative)
    check('unverifiable_is_persisted_explicitly',nr.status=='UNVERIFIABLE' and counts(negative)['verifications']==1 and counts(negative)['fee_schedules']==0)
    config.write_text(raw)
    # Interrupt a real backend after the first INSERT; no fake transaction result.
    class KillCursor:
        def __init__(self,cur,owner):self.cur=cur;self.owner=owner
        def __getattr__(self,k):return getattr(self.cur,k)
        def __enter__(self):self.cur.__enter__();return self
        def __exit__(self,*args):return self.cur.__exit__(*args)
        def execute(self,query,params=None):
            result=self.cur.execute(query,params)
            text=query.as_string(self.cur) if isinstance(query,sql.Composable) else str(query)
            if text.startswith('INSERT INTO public.') and not self.owner.did_kill:
                self.owner.did_kill=True
                with psycopg.connect(killed,autocommit=True) as killer:
                    assert killer.execute('SELECT pg_terminate_backend(%s)',(self.owner.c.info.backend_pid,)).fetchone()[0]
            return result
    class KillWriter:
        def __init__(self,c):self.c=c;self.did_kill=False
        def __getattr__(self,k):return getattr(self.c,k)
        def cursor(self,*a,**kw):return KillCursor(self.c.cursor(*a,**kw),self)
    r=conn(True,killed);w=conn(target=killed)
    try:check('terminated_writer_returns_unknown_not_success',raises(VerifiedPublicationUnknown,lambda:publish_verified_run(r,KillWriter(w),root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    finally:r.close();w.close()
    check('terminated_transaction_left_no_output',empty(killed))
    check('retry_after_terminated_transaction_succeeds',publish(target=killed).created)
    barrier=Barrier(2)
    def concurrent(_):barrier.wait(timeout=5);return publish()
    with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(concurrent,(0,1)))
    check('concurrent_publication_creates_exactly_once',sorted(r.created for r in receipts)==[False,True])
    with conn(True) as c:actual=readback_verified_run(c,expected_stream_sha256=digest)
    check('committed_readback_byte_exact',actual==expected)
    check('retry_returns_existing_exact_result',not publish().created and publish().stream_sha256==digest)
    final=counts();check('one_verification_three_transitions_no_capital_moves',final=={t:({'fee_schedules':1,'detector_runs':1,'signals':1,'signal_transitions':3,'verifications':1}.get(t,0)) for t in TABLES})
    newer=capture('different-key');check('different_run_cannot_replace_output',raises(VerifiedRunConflict,lambda:publish('different-key',newer.manifest_sha256)))
    with conn(True) as c:check('wrong_output_digest_refused',raises(VerifiedRunConflict,lambda:readback_verified_run(c,expected_stream_sha256='0'*64)))
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,k):return getattr(self.c,k)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('injected lost ACK after FIRST publication commit')
    with conn(True,lost) as r,conn(target=lost) as w:
        check('lost_first_commit_ack_returns_unknown',raises(VerifiedPublicationUnknown,lambda:publish_verified_run(r,LostAck(w),root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    with conn(True,lost) as c:check('fresh_probe_resolves_actual_commit',readback_verified_run(c,expected_stream_sha256=digest)==expected)
    check('retry_after_lost_ack_does_not_duplicate',not publish(target=lost).created and counts(lost)==final)
    with conn() as c:
        check('verification_is_append_only',raises(psycopg.Error,lambda:c.execute("UPDATE verifications SET status='FAIL'")));c.rollback()
    original_risk=(ev/'project-risk-before.yaml').read_bytes();risk=ROOT/'config/risk.yaml';overlay=risk.read_bytes();risk.write_bytes(original_risk)
    try:check('original_unknown_kyc_blocks_publication',raises(VerificationIntegrityError,lambda:publish(target=blank)) and empty(blank))
    finally:risk.write_bytes(overlay)
    (ev/'canonical-output.json').write_text(actual)
    result=dict(status='PASS',total=len(checks),skipped=0,checks=checks,counts=final,stream_sha256=digest,receipts=[asdict(r) for r in receipts],limitations=['Synthetic test KYC overlay only','One isolated output run per database; no allocator/trades','Backend terminated, not host/power-loss test','Lost ACK injected after actual first commit'])
    (ev/'publisher-results.json').write_text(json.dumps(result,indent=2));print(json.dumps(result))


if __name__=='__main__':
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PUBLISHER_EVIDENCE']);risk=ROOT/'config/risk.yaml';original=risk.read_bytes();(ev/'project-risk-before.yaml').write_bytes(original)
    obj=yaml.safe_load(original);obj['kyc_level']={'bybit':'synthetic-verified'}
    overlay=('# SYNTHETIC TEST OVERLAY; not account evidence.\n'+yaml.safe_dump(obj,sort_keys=True)).encode();(ev/'test-risk.yaml').write_bytes(overlay)
    try:risk.write_bytes(overlay);main()
    finally:risk.write_bytes(original);assert risk.read_bytes()==original
