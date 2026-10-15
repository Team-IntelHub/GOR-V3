"""Disposable task11 PG acceptance. Explicit synthetic KYC and prices only."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json,os
from pathlib import Path
from threading import Barrier
import psycopg
from psycopg import IsolationLevel,sql
import yaml
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestError,ManifestConflict,ManifestNotFound
from gor.storage.verified_run import publish_verified_run,replay_verified_run
from gor.storage.paper_run import publish_paper_run,replay_paper_run
from gor.storage.exit_run import publish_exit_run,replay_exit_run,readback_exit_run,ExitConflict,ExitPublicationUnknown
from gor.paper.exit import ExitError,summarize_exit
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from gor.verification.persistence import TABLES
from tests.verifier_fixtures import book,evidence
from tests.test_paper_entry import later,balances
from tests.test_paper_exit import quote,close_evidence
from tests.m1_05_fixtures import CUT,IID,PRIORITIES
from tests.test_correction_writer import insert_record

ROOT=Path(__file__).resolve().parents[1];BASE=Path('/var/lib/wkb-remote/gor-m105-exit-20261012-work')

def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_EXIT_EVIDENCE']);dsn=os.environ['GOR_EXIT_DSN'];checks=[]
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
        with psycopg.connect(dsn.replace('dbname=gor_exit_test','dbname=postgres'),autocommit=True) as c:c.execute(sql.SQL('CREATE DATABASE {} TEMPLATE gor_exit_test').format(sql.Identifier(name)))
        return dsn.replace('dbname=gor_exit_test','dbname='+name)
    def insert(row,target=dsn):
        payload=dict(fixture='task11-synthetic',book=row.normalized['depth']);h=sha256(canonical_json(payload).encode()).hexdigest()
        raw={**row.raw,'payload':payload,'payload_sha256':h,'content_sha256':h,'schema_version':'synthetic-task11','collector_version':'test-only','market_type':'spot','symbol':'BTCUSDT'}
        with conn(target=target) as c:insert_record(c,'raw_events',raw);insert_record(c,'market_snapshots',dict(row.normalized))
    def capture(key,cutoff,target=dsn):
        with conn(True,target) as c:d=capture_inputs(c,as_of=cutoff,source_priorities=PRIORITIES,context=verification_context(ROOT))
        with conn(target=target) as c:publish_manifest(c,publication_key=key,draft=d)
        return d
    def paper_params():return dict(root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256,execution_key='entry-execution',expected_execution_sha256=entry_exec.manifest_sha256,expected_verified_sha256=verified_hash)
    def params():return dict(**paper_params(),expected_paper_sha256=paper_hash,exit_key='exit-decision',expected_exit_sha256=exit_dec.manifest_sha256,exit_execution_key='exit-execution',expected_exit_execution_sha256=exit_exec.manifest_sha256)
    def publish(target=dsn,**kw):
        with conn(True,target) as r,conn(target=target) as w:return publish_exit_run(r,w,**{**params(),**kw})
    def replay(target=dsn,**kw):
        with conn(True,target) as r:return replay_exit_run(r,**{**params(),**kw})
    def read(target,digest):
        with conn(True,target) as r:return readback_exit_run(r,expected_stream_sha256=digest)
    with conn() as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_exit_test'
        c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(IID,))
    # Configs exist before any capture: avoids an input-context identity cycle.
    (ROOT/'config/verification_inputs.json').write_text(canonical_json(evidence()))
    (ROOT/'config/exit_inputs.json').write_text(canonical_json(close_evidence()))
    insert(book());original=capture('verified',CUT)
    with conn(True) as r:verified=replay_verified_run(r,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    verified_hash=sha256(verified.encode()).hexdigest()
    with conn(True) as r,conn() as w:publish_verified_run(r,w,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    insert(later());entry_exec=capture('entry-execution',CUT+timedelta(seconds=60))
    with conn(True) as r:paper=replay_paper_run(r,**paper_params())
    paper_hash=sha256(paper.encode()).hexdigest()
    before_entry=clone('exit_no_entry')
    with conn(True) as r,conn() as w:publish_paper_run(r,w,**paper_params())
    insert(quote());exit_dec=capture('exit-decision',CUT+timedelta(seconds=2))
    nofill=clone('exit_nofill');partial=clone('exit_partial')
    # Different size avoids intentional raw content deduplication of decision book.
    insert(quote('exit-fill',3,bid='102.1'));exit_exec=capture('exit-execution',CUT+timedelta(seconds=62))
    lost=clone('exit_lost');killed=clone('exit_killed')
    expected=replay();digest=sha256(expected.encode()).hexdigest()
    for name,data in [('verified-base.json',verified),('paper-base.json',paper),('expected-exit.json',expected)]: (ev/name).write_text(data)
    for name,draft in [('entry-manifest',original),('entry-execution-manifest',entry_exec),('exit-decision-manifest',exit_dec),('exit-execution-manifest',exit_exec)]: (ev/(name+'.json')).write_text(draft.canonical_manifest)
    (ev/'runtime-context.json').write_text(json.dumps(verification_context(ROOT),indent=2))
    insert(quote(),before_entry);capture('exit-decision',CUT+timedelta(seconds=2),before_entry)
    insert(quote('exit-fill',3,bid='102.1'),before_entry);capture('exit-execution',CUT+timedelta(seconds=62),before_entry)
    check('requires_actual_persisted_entry_not_only_frozen_inputs',raises(ExitConflict,lambda:publish(before_entry)) and read(before_entry,verified_hash)==verified)
    # Missing views cannot be silently substituted with current market reads.
    check('wrong_paper_digest_refused',raises(ExitConflict,lambda:publish(expected_paper_sha256='0'*64)) and read(dsn,paper_hash)==paper)
    check('missing_exit_input_refused',raises(ManifestNotFound,lambda:publish(exit_key='missing')))
    check('wrong_exit_digest_refused',raises(ManifestConflict,lambda:publish(expected_exit_sha256='0'*64)))
    check('wrong_execution_digest_refused',raises(ManifestConflict,lambda:publish(expected_exit_execution_sha256='0'*64)))
    with conn() as w,conn(True) as r:
        w.execute('SELECT 1');check('active_writer_refused',raises(ManifestError,lambda:publish_exit_run(r,w,**params())));w.rollback()
    with conn(True) as r:check('same_connection_refused',raises(ExitError,lambda:publish_exit_run(r,r,**params())))
    with conn(True) as r,conn(True) as w:check('readonly_writer_refused',raises(ExitError,lambda:publish_exit_run(r,w,**params())))
    with conn() as c:
        c.execute("CREATE FUNCTION task11_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected exit ledger failure'; END $$")
        c.execute('CREATE TRIGGER task11_fail BEFORE INSERT ON ledger_entries FOR EACH ROW EXECUTE FUNCTION task11_fail()')
    check('midwrite_failure_preserves_exact_entry',raises(psycopg.Error,publish) and read(dsn,paper_hash)==paper)
    with conn() as c:c.execute('DROP TRIGGER task11_fail ON ledger_entries');c.execute('DROP FUNCTION task11_fail()')
    class KillCursor:
        def __init__(self,c,owner):self.c=c;self.owner=owner
        def __getattr__(self,k):return getattr(self.c,k)
        def __enter__(self):self.c.__enter__();return self
        def __exit__(self,*a):return self.c.__exit__(*a)
        def execute(self,q,p=None):
            result=self.c.execute(q,p);text=q.as_string(self.c) if isinstance(q,sql.Composable) else str(q)
            if text.startswith('INSERT INTO public.') and not self.owner.killed:
                self.owner.killed=True
                with psycopg.connect(killed,autocommit=True) as k:assert k.execute('SELECT pg_terminate_backend(%s)',(self.owner.c.info.backend_pid,)).fetchone()[0]
            return result
    class KillWriter:
        def __init__(self,c):self.c=c;self.killed=False
        def __getattr__(self,k):return getattr(self.c,k)
        def cursor(self,*a,**kw):return KillCursor(self.c.cursor(*a,**kw),self)
    r=conn(True,killed);w=conn(target=killed)
    try:check('backend_termination_returns_unknown',raises(ExitPublicationUnknown,lambda:publish_exit_run(r,KillWriter(w),**params())))
    finally:r.close();w.close()
    check('backend_termination_keeps_entry_unclosed',read(killed,paper_hash)==paper)
    check('retry_after_termination_closes_once',publish(killed).created and read(killed,digest)==expected)
    barrier=Barrier(2)
    def concurrent(_):barrier.wait(timeout=5);return publish()
    with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(concurrent,(0,1)))
    check('two_concurrent_exits_create_once',sorted(x.created for x in receipts)==[False,True])
    actual=read(dsn,digest);check('committed_readback_is_exact',actual==expected)
    check('retry_does_not_resell_or_duplicate_ledger',not publish().created and read(dsn,digest)==actual)
    result=json.loads(actual);summary=summarize_exit(actual);b=balances(result)
    check('full_close_has_zero_inventory_and_cost',b['inventory:BTC','BTC']==b['inventory_cost:BTC','USD']==0)
    check('net_pnl_includes_buy_and_sell_fees',summary['realized_net_pnl_usd']=='1.697700000000' and b['cash:USD','USD']==Decimal('1001.6977'))
    check('entry_rows_remain_unchanged',all(all(row in result[t] for row in json.loads(paper)[t]) for t in TABLES))
    with conn(True) as c:
        check('all_transactions_balance_by_currency',c.execute('SELECT count(*) FROM (SELECT transaction_id,currency FROM ledger_entries GROUP BY transaction_id,currency HAVING sum(amount)<>0) x').fetchone()[0]==0)
        check('sell_fill_strictly_after_latency',c.execute("SELECT bool_and(f.filled_at>o.placed_at+make_interval(secs=>o.latency_ms/1000.0) AND f.filled_at<=o.expires_at) FROM paper_fills f JOIN paper_orders o USING(order_id) WHERE o.side='SELL'").fetchone()[0])
    nd=capture('exit-execution',CUT+timedelta(seconds=62),nofill);nr=publish(nofill,expected_exit_execution_sha256=nd.manifest_sha256);ns=read(nofill,nr.stream_sha256)
    check('nofill_keeps_open_quantity_and_no_realized_pnl',summarize_exit(ns)['remaining_qty']=='1.000000000000' and summarize_exit(ns)['realized_net_pnl_usd']=='0.000000000000')
    insert(quote('partial',3,bid='102.1',size='4'),partial);pd=capture('exit-execution',CUT+timedelta(seconds=62),partial);pr=publish(partial,expected_exit_execution_sha256=pd.manifest_sha256);ps=read(partial,pr.stream_sha256)
    check('partial_close_retains_proportional_cost',summarize_exit(ps)['remaining_qty']=='0.600000000000' and summarize_exit(ps)['remaining_cost_usd']=='60.120000000000' and summarize_exit(ps)['realized_net_pnl_usd']=='0.679080000000')
    check('future_outcome_does_not_change_exit_decision',all(result[t]==json.loads(ns)[t]==json.loads(ps)[t] for t in ('decisions','paper_orders','verifications')))
    insert(quote('late-commit',4,bid='102.3'));changed=capture('changed-execution',CUT+timedelta(seconds=62))
    check('late_commit_cannot_change_pinned_exit',replay()==expected)
    # A different input identity changes fill lineage even when first fill is equal.
    check('changed_execution_cannot_replace_committed_exit',raises(ExitConflict,lambda:publish(exit_execution_key='changed-execution',expected_exit_execution_sha256=changed.manifest_sha256)))
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,k):return getattr(self.c,k)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('injected lost ACK after first exit commit')
    with conn(True,lost) as r,conn(target=lost) as w:check('first_commit_lost_ack_returns_unknown',raises(ExitPublicationUnknown,lambda:publish_exit_run(r,LostAck(w),**params())))
    check('fresh_read_and_retry_resolve_lost_ack',read(lost,digest)==expected and not publish(lost).created)
    risk=ROOT/'config/risk.yaml';overlay=risk.read_bytes();risk.write_bytes((ev/'project-risk-before.yaml').read_bytes())
    try:check('unknown_real_kyc_blocks_exit_publisher',raises(VerificationIntegrityError,publish))
    finally:risk.write_bytes(overlay)
    # Changing a retained close artifact must invalidate context before publication.
    ep=ROOT/'config/exit_inputs.json';raw=ep.read_bytes();ep.write_bytes(raw+b' ')
    try:check('changed_exit_evidence_bytes_refused',raises((ExitError,ManifestConflict),publish))
    finally:ep.write_bytes(raw)
    (ev/'canonical-output.json').write_text(actual)
    with conn(True) as c:counts={t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    report=dict(status='PASS',total=len(checks),skipped=0,checks=checks,counts=counts,stream_sha256=digest,receipts=[asdict(x) for x in receipts],summary=summary,limitations=['Synthetic KYC and market fixtures only','One exit attempt for one settled BUY; partial residual cannot be closed again by this bounded publisher','Backend termination not host powerloss','LostACK injected after actual first commit'])
    (ev/'exit-results.json').write_text(json.dumps(report,indent=2));print(json.dumps(report))

if __name__=='__main__':
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_EXIT_EVIDENCE']);risk=ROOT/'config/risk.yaml';original=risk.read_bytes();(ev/'project-risk-before.yaml').write_bytes(original)
    obj=yaml.safe_load(original);obj['kyc_level']={'bybit':'synthetic-verified'};overlay=('# SYNTHETIC TEST OVERLAY; not account evidence.\n'+yaml.safe_dump(obj,sort_keys=True)).encode();(ev/'test-risk.yaml').write_bytes(overlay)
    try:risk.write_bytes(overlay);main()
    finally:risk.write_bytes(original);assert risk.read_bytes()==original
