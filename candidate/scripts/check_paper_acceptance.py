"""Disposable PostgreSQL single paper-entry acceptance; synthetic data only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json,os
from pathlib import Path
from threading import Barrier
from uuid import uuid4
import psycopg
from psycopg import IsolationLevel,sql
import yaml
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestError,ManifestConflict,ManifestNotFound
from gor.storage.verified_run import publish_verified_run,replay_verified_run,readback_verified_run
from gor.storage.paper_run import publish_paper_run,replay_paper_run,readback_paper_run,PaperConflict,PaperPublicationUnknown
from gor.paper.entry import PaperError
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from gor.verification.persistence import TABLES
from tests.verifier_fixtures import book,evidence
from tests.test_paper_entry import later,balances
from tests.m1_05_fixtures import CUT,IID,PRIORITIES
from tests.test_correction_writer import insert_record

ROOT=Path(__file__).resolve().parents[1];BASE=Path('/var/lib/wkb-remote/gor-m105-paper-20261012-work')


def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PAPER_EVIDENCE']);dsn=os.environ['GOR_PAPER_DSN'];checks=[]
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
    def clone(name):
        with psycopg.connect(dsn.replace('dbname=gor_paper_test','dbname=postgres'),autocommit=True) as c:
            c.execute(sql.SQL('CREATE DATABASE {} TEMPLATE gor_paper_test').format(sql.Identifier(name)))
        return dsn.replace('dbname=gor_paper_test','dbname='+name)
    def insert(row,target=dsn):
        payload=dict(fixture='task10-synthetic',book=row.normalized['depth']);h=sha256(canonical_json(payload).encode()).hexdigest()
        raw={**row.raw,'payload':payload,'payload_sha256':h,'content_sha256':h,'schema_version':'synthetic-task10','collector_version':'test-only','market_type':'spot','symbol':'BTCUSDT'}
        with conn(target=target) as c:insert_record(c,'raw_events',raw);insert_record(c,'market_snapshots',dict(row.normalized))
    def capture(key,cutoff,target=dsn):
        with conn(True,target) as c:d=capture_inputs(c,as_of=cutoff,source_priorities=PRIORITIES,context=verification_context(ROOT))
        with conn(target=target) as c:publish_manifest(c,publication_key=key,draft=d)
        return d
    def verify(target=dsn):
        with conn(True,target) as r,conn(target=target) as w:return publish_verified_run(r,w,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    def params(exec_draft=None,key='execution'):
        return dict(root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256,execution_key=key,expected_execution_sha256=(exec_draft or execution).manifest_sha256,expected_verified_sha256=base_hash)
    def publish(target=dsn,**overrides):
        with conn(True,target) as r,conn(target=target) as w:return publish_paper_run(r,w,**{**params(),**overrides})
    def replay(target=dsn,**overrides):
        with conn(True,target) as r:return replay_paper_run(r,**{**params(),**overrides})
    def read(target,digest):
        with conn(True,target) as r:return readback_paper_run(r,expected_stream_sha256=digest)
    def counts(target=dsn):
        with conn(True,target) as c:return {t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    with conn() as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_paper_test'
        c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(IID,))
    insert(book());(ROOT/'config/verification_inputs.json').write_text(canonical_json(evidence()))
    original=capture('verified',CUT)
    with conn(True) as r:base=replay_verified_run(r,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    base_hash=sha256(base.encode()).hexdigest()
    nofill=clone('paper_nofill');partial=clone('paper_partial')
    insert(later());execution=capture('execution',CUT+timedelta(seconds=60));blank=clone('paper_unverified')
    verify();lost=clone('paper_lost');killed=clone('paper_killed')
    expected=replay();digest=sha256(expected.encode()).hexdigest()
    (ev/'verified-base.json').write_text(base);(ev/'expected-paper.json').write_text(expected)
    (ev/'verification-manifest.json').write_text(original.canonical_manifest);(ev/'execution-manifest.json').write_text(execution.canonical_manifest)
    (ev/'runtime-context.json').write_text(json.dumps(verification_context(ROOT),indent=2))
    check('requires_actual_persisted_verification',raises(PaperConflict,lambda:publish(blank)) and counts(blank)['paper_orders']==0)
    check('wrong_verified_digest_refused',raises(PaperConflict,lambda:publish(expected_verified_sha256='0'*64)) and read(dsn,base_hash)==base)
    check('missing_execution_manifest_refused',raises(ManifestNotFound,lambda:publish(execution_key='missing')))
    check('wrong_execution_digest_refused',raises(ManifestConflict,lambda:publish(expected_execution_sha256='0'*64)))
    with conn() as w,conn(True) as r:
        w.execute('SELECT 1');check('active_transaction_refused',raises(ManifestError,lambda:publish_paper_run(r,w,**params())));w.rollback()
    with conn(True) as r:check('same_connection_refused',raises(PaperError,lambda:publish_paper_run(r,r,**params())))
    with conn(True) as r,conn(True) as w:check('readonly_writer_refused',raises(PaperError,lambda:publish_paper_run(r,w,**params())))
    with conn() as c:
        c.execute("CREATE FUNCTION task10_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected paper ledger failure'; END $$")
        c.execute('CREATE TRIGGER task10_fail BEFORE INSERT ON ledger_entries FOR EACH ROW EXECUTE FUNCTION task10_fail()')
    check('ledger_failure_rolls_back_order_fill_and_allocation',raises(psycopg.Error,publish) and read(dsn,base_hash)==base)
    with conn() as c:c.execute('DROP TRIGGER task10_fail ON ledger_entries');c.execute('DROP FUNCTION task10_fail()')
    class KillCursor:
        def __init__(self,c,owner):self.c=c;self.owner=owner
        def __getattr__(self,k):return getattr(self.c,k)
        def __enter__(self):self.c.__enter__();return self
        def __exit__(self,*args):return self.c.__exit__(*args)
        def execute(self,q,p=None):
            result=self.c.execute(q,p);text=q.as_string(self.c) if isinstance(q,sql.Composable) else str(q)
            if text.startswith('INSERT INTO public.') and not self.owner.killed:
                self.owner.killed=True
                with psycopg.connect(killed,autocommit=True) as killer:assert killer.execute('SELECT pg_terminate_backend(%s)',(self.owner.c.info.backend_pid,)).fetchone()[0]
            return result
    class KillWriter:
        def __init__(self,c):self.c=c;self.killed=False
        def __getattr__(self,k):return getattr(self.c,k)
        def cursor(self,*a,**kw):return KillCursor(self.c.cursor(*a,**kw),self)
    r=conn(True,killed);w=conn(target=killed)
    try:check('terminated_backend_returns_unknown',raises(PaperPublicationUnknown,lambda:publish_paper_run(r,KillWriter(w),**params())))
    finally:r.close();w.close()
    check('terminated_paper_transaction_preserves_verified_base',read(killed,base_hash)==base)
    check('retry_after_backend_termination_succeeds',publish(killed).created)
    barrier=Barrier(2)
    def concurrent(_):barrier.wait(timeout=5);return publish()
    with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(concurrent,(0,1)))
    check('concurrent_paper_entry_created_once',sorted(x.created for x in receipts)==[False,True])
    actual=read(dsn,digest);check('committed_paper_readback_byte_exact',actual==expected)
    check('same_retry_cannot_duplicate_order_fill_or_funding',not publish().created and read(dsn,digest)==actual)
    result=json.loads(actual);b=balances(result)
    check('actual_cash_inventory_and_fee_amounts',b['cash:USD','USD']==Decimal('899.6998') and b['inventory:BTC','BTC']==1 and b['inventory_cost:BTC','USD']==Decimal('100.2') and b['expense:fees','USD']==Decimal('.1002') and b['reserve:USD','USD']==0)
    check('reserve_and_strategy_limits_respected',Decimal(result['decisions'][0]['reserve_after_usd'])>=200 and Decimal(result['decisions'][0]['committed_capital_usd'])<=250)
    with conn(True) as c:
        check('all_ledger_transactions_balance_per_currency',c.execute('SELECT count(*) FROM (SELECT transaction_id,currency FROM ledger_entries GROUP BY transaction_id,currency HAVING sum(amount)<>0) x').fetchone()[0]==0)
        check('fill_after_latency_within_order_life',c.execute("SELECT bool_and(f.filled_at>o.placed_at+make_interval(secs=>o.latency_ms/1000.0) AND f.filled_at<=o.expires_at) FROM paper_fills f JOIN paper_orders o USING(order_id)").fetchone()[0])
    verify(nofill);nd=capture('execution',CUT+timedelta(seconds=60),nofill);nr=publish(nofill,expected_execution_sha256=nd.manifest_sha256);ns=json.loads(read(nofill,nr.stream_sha256))
    check('no_future_quote_means_no_fill_and_cash_restored',not ns['paper_fills'] and balances(ns)['cash:USD','USD']==1000 and 'NO_FILL' in [x['status'] for x in ns['order_events']])
    verify(partial);insert(later('partial',1,size='4'),partial);pd=capture('execution',CUT+timedelta(seconds=60),partial);pr=publish(partial,expected_execution_sha256=pd.manifest_sha256);ps=json.loads(read(partial,pr.stream_sha256))
    check('partial_fill_then_expiry_releases_unused_capital',len(ps['paper_fills'])==1 and ps['paper_fills'][0]['qty']=='0.400000000000' and balances(ps)['reserve:USD','USD']==0 and 'EXPIRED' in [x['status'] for x in ps['order_events']])
    check('future_outcome_does_not_change_decision_or_order',result['decisions']==ns['decisions']==ps['decisions'] and result['paper_orders']==ns['paper_orders']==ps['paper_orders'])
    insert(later('late-commit',2,ask='100.3'));new=capture('new-execution',CUT+timedelta(seconds=60))
    check('late_commit_cannot_change_pinned_paper_replay',replay()==expected)
    check('different_execution_cannot_replace_committed_run',raises(PaperConflict,lambda:publish(execution_key='new-execution',expected_execution_sha256=new.manifest_sha256)))
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,k):return getattr(self.c,k)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('injected lost ACK after first paper commit')
    with conn(True,lost) as r,conn(target=lost) as w:check('lost_ack_after_first_paper_commit_unknown',raises(PaperPublicationUnknown,lambda:publish_paper_run(r,LostAck(w),**params())))
    check('fresh_read_resolves_committed_trade_after_lost_ack',read(lost,digest)==expected and not publish(lost).created)
    with conn() as c:
        c.execute("INSERT INTO ledger_entries VALUES(%s,%s,%s,'cash:USD','USD',1,'injected-unbalanced')",(uuid4(),uuid4(),CUT))
        check('unbalanced_ledger_commit_rejected',raises(psycopg.Error,c.commit));c.rollback()
    risk=ROOT/'config/risk.yaml';overlay=risk.read_bytes();risk.write_bytes((ev/'project-risk-before.yaml').read_bytes())
    try:check('unknown_real_kyc_blocks_paper_even_with_saved_pass',raises(VerificationIntegrityError,publish))
    finally:risk.write_bytes(overlay)
    (ev/'canonical-output.json').write_text(actual)
    report=dict(status='PASS',total=len(checks),skipped=0,checks=checks,counts=counts(),stream_sha256=digest,receipts=[asdict(x) for x in receipts],balances={k[0]+'|'+k[1]:str(v) for k,v in b.items()},limitations=['Synthetic KYC and market fixtures only','Single fresh allcash BUY; no exits/marking/realizedPnL','Backend terminated; no host/powerloss','Lost ACK injected after actual first commit'])
    (ev/'paper-results.json').write_text(json.dumps(report,indent=2));print(json.dumps(report))


if __name__=='__main__':
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PAPER_EVIDENCE']);risk=ROOT/'config/risk.yaml';original=risk.read_bytes();(ev/'project-risk-before.yaml').write_bytes(original)
    obj=yaml.safe_load(original);obj['kyc_level']={'bybit':'synthetic-verified'};overlay=('# SYNTHETIC TEST OVERLAY; not account evidence.\n'+yaml.safe_dump(obj,sort_keys=True)).encode();(ev/'test-risk.yaml').write_bytes(overlay)
    try:risk.write_bytes(overlay);main()
    finally:risk.write_bytes(original);assert risk.read_bytes()==original
