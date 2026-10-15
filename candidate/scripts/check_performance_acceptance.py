"""Private PostgreSQL sequential residual publication and retained-mark tests."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import timedelta
from hashlib import sha256
from decimal import Decimal
from pathlib import Path
from threading import Barrier
import json,os
import psycopg
from psycopg import IsolationLevel,sql
import yaml
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestConflict,ManifestNotFound
from gor.storage.verified_run import publish_verified_run,replay_verified_run,VerifiedRunConflict
from gor.storage.paper_run import publish_paper_run,replay_paper_run
from gor.storage.residual_run import publish_strategy_run as publish_residual_run,replay_strategy_run as replay_residual_run,readback_residual_run,strategy_attempt_context,ExitConflict,ExitPublicationUnknown
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from gor.verification.persistence import TABLES
from gor.paper.exit import ExitError,summarize_exit
from gor.paper.portfolio import portfolio_report
from tests.test_strategy_portfolio import signals
from gor.storage.input_manifest import load_manifest
from tests.verifier_fixtures import book,evidence
from tests.test_paper_entry import later
from tests.test_paper_exit import quote
from tests.test_residual_exit import inputs
from tests.m1_05_fixtures import CUT,IID,PRIORITIES
from tests.test_correction_writer import insert_record
ROOT=Path(__file__).resolve().parents[1];BASE=Path('/var/lib/wkb-remote/gor-m105-performance-20261012-work')

def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PERFORMANCE_EVIDENCE']);dsn=os.environ['GOR_PERFORMANCE_DSN'];checks=[]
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
        with psycopg.connect(dsn.replace('dbname=gor_performance_test','dbname=postgres'),autocommit=True) as c:c.execute(sql.SQL('CREATE DATABASE {} TEMPLATE gor_performance_test').format(sql.Identifier(name)))
        return dsn.replace('dbname=gor_performance_test','dbname='+name)
    def insert(row,target=dsn):
        payload=dict(fixture='task14-synthetic',book=row.normalized['depth']);h=sha256(canonical_json(payload).encode()).hexdigest()
        raw={**row.raw,'payload':payload,'payload_sha256':h,'content_sha256':h,'schema_version':'synthetic-task14','collector_version':'test-only','market_type':'spot','symbol':'BTCUSDT'}
        with conn(target=target) as c:insert_record(c,'raw_events',raw);insert_record(c,'market_snapshots',dict(row.normalized))
    def capture(key,cutoff,context,target=dsn):
        with conn(True,target) as c:d=capture_inputs(c,as_of=cutoff,source_priorities=PRIORITIES,context=context)
        with conn(target=target) as c:publish_manifest(c,publication_key=key,draft=d)
        return d
    def spec(seq,seconds,bid='102',size='4',target=dsn,stale=False,edge='0'):
        obj,_,_=inputs(seq,seconds,bid=bid,fill_size=size);raw=canonical_json(obj);digest=sha256(raw.encode()).hexdigest();sig=signals(paper,(obj,None,None),edge_value=edge);sh=sha256(sig.encode()).hexdigest();ctx=strategy_attempt_context(ROOT,evidence_json=raw,expected_evidence_sha256=digest,signals_json=sig,expected_signals_sha256=sh)
        if not stale:insert(quote('decision-'+str(seq),seconds,bid=bid),target)
        dec=capture('decision-'+str(seq),CUT+timedelta(seconds=seconds),ctx,target)
        if not stale:insert(quote('fill-'+str(seq),seconds+1,bid=str(Decimal(bid)+Decimal('.1')),size=size),target)
        exe=capture('execution-'+str(seq),CUT+timedelta(seconds=seconds+60),ctx,target)
        return dict(evidence_json=raw,expected_evidence_sha256=digest,signals_json=sig,expected_signals_sha256=sh,decision_key='decision-'+str(seq),decision_sha256=dec.manifest_sha256,execution_key='execution-'+str(seq),execution_sha256=exe.manifest_sha256)
    def params(attempts,previous):return dict(root=ROOT,entry_params=ep,expected_paper_sha256=paper_hash,expected_previous_sha256=previous,attempts=attempts)
    def publish(attempts,previous,target=dsn):
        with conn(True,target) as r,conn(target=target) as w:return publish_residual_run(r,w,**params(attempts,previous))
    def replay(attempts,previous,target=dsn):
        with conn(True,target) as r:return replay_residual_run(r,**params(attempts,previous))
    def read(digest,target=dsn):
        with conn(True,target) as r:return readback_residual_run(r,expected_stream_sha256=digest)
    with conn() as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_performance_test'
        c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(IID,))
    (ROOT/'config/verification_inputs.json').write_text(canonical_json(evidence()));ctx=verification_context(ROOT)
    insert(book());original=capture('verified',CUT,ctx)
    with conn(True) as r:verified=replay_verified_run(r,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    verified_hash=sha256(verified.encode()).hexdigest()
    with conn(True) as r,conn() as w:publish_verified_run(r,w,root=ROOT,publication_key='verified',expected_manifest_sha256=original.manifest_sha256)
    insert(later());entryexec=capture('entry-execution',CUT+timedelta(seconds=60),ctx)
    ep=dict(publication_key='verified',expected_manifest_sha256=original.manifest_sha256,execution_key='entry-execution',expected_execution_sha256=entryexec.manifest_sha256,expected_verified_sha256=verified_hash)
    with conn(True) as r:paper=replay_paper_run(r,root=ROOT,**ep)
    paper_hash=sha256(paper.encode()).hexdigest()
    with conn(True) as r,conn() as w:publish_paper_run(r,w,root=ROOT,**ep)
    waiting=clone('strategy_waiting')
    wait_spec=spec(10,2,bid='101.9',target=waiting,edge='1');wait_result=replay([wait_spec],paper_hash,waiting);wh=sha256(wait_result.encode()).hexdigest();wr=publish([wait_spec],paper_hash,waiting)
    wait_rows=json.loads(read(wh,waiting));wd=max(wait_rows['decisions'],key=lambda x:x['decided_at'])
    check('no_rule_trigger_persists_wait_without_trade',wr.created and wd['action']=='WAIT' and 'NO_EXIT_TRIGGER' in wd['reason_codes'] and wait_rows['ledger_entries']==json.loads(paper)['ledger_entries'] and len(wait_rows['paper_orders'])==1)
    check('wait_retry_idempotent',not publish([wait_spec],paper_hash,waiting).created)
    wait_exit=spec(11,3,bid='102.2',size='20',target=waiting);we=replay([wait_spec,wait_exit],wh,waiting);we_r=publish([wait_spec,wait_exit],wh,waiting)
    check('wait_then_real_rule_closes_position',we_r.created and read(we_r.stream_sha256,waiting)==we and summarize_exit(we)['remaining_qty']=='0.000000000000')
    first_spec=spec(1,2);first=replay([first_spec],paper_hash);first_hash=sha256(first.encode()).hexdigest();missingprefix=clone('residual_missingprefix')
    receipt=publish([first_spec],paper_hash);check('first_partial_persisted_exactly',receipt.created and read(first_hash)==first and summarize_exit(first)['remaining_qty']=='0.600000000000')
    check('first_retry_exactly_once',not publish([first_spec],paper_hash).created)
    stale=clone('residual_stale')
    second_spec=spec(2,63,bid='103',size='20');second=replay([first_spec,second_spec],first_hash);second_hash=sha256(second.encode()).hexdigest()
    copy_spec=spec(2,63,bid='103',size='20',target=missingprefix);check('copied_inputs_same_identity',copy_spec==second_spec)
    check('cannot_skip_actual_persisted_predecessor',raises(ExitConflict,lambda:publish([first_spec,second_spec],first_hash,missingprefix)) and read(paper_hash,missingprefix)==paper)
    check('wrong_previous_hash_refused',raises(ExitConflict,lambda:publish([first_spec,second_spec],'0'*64)))
    altered=dict(second_spec,expected_evidence_sha256='0'*64)
    check('attempt_evidence_hash_mismatch_refused',raises(ExitError,lambda:publish([first_spec,altered],first_hash)))
    changed_obj=json.loads(second_spec['evidence_json']);changed_obj['availability']['allowed']=False;changed_raw=canonical_json(changed_obj)
    altered=dict(second_spec,evidence_json=changed_raw,expected_evidence_sha256=sha256(changed_raw.encode()).hexdigest())
    check('self_consistent_changed_evidence_cannot_reuse_old_manifests',raises(ManifestConflict,lambda:publish([first_spec,altered],first_hash)) and read(first_hash)==first)
    sig=json.loads(second_spec['signals_json']);sig['edge_value']='1';sigraw=canonical_json(sig)
    altered=dict(second_spec,signals_json=sigraw,expected_signals_sha256=sha256(sigraw.encode()).hexdigest())
    check('changed_signals_with_correct_hash_cannot_reuse_old_manifests',raises(ManifestConflict,lambda:publish([first_spec,altered],first_hash)) and read(first_hash)==first)
    risk_path=ROOT/'config/risk.yaml';policy_before=risk_path.read_bytes();policy_obj=yaml.safe_load(policy_before);policy_obj['exit_rules']['time_stop_seconds']=7200
    try:
        risk_path.write_text(yaml.safe_dump(policy_obj));check('changed_project_exit_rules_refuse_previous_manifests',raises(ManifestConflict,lambda:publish([first_spec,second_spec],first_hash)) and read(first_hash)==first)
    finally:risk_path.write_bytes(policy_before)
    altered=dict(second_spec,decision_key='missing')
    check('missing_attempt_view_refused',raises(ManifestNotFound,lambda:publish([first_spec,altered],first_hash)))
    pctx=strategy_attempt_context(ROOT,evidence_json=second_spec['evidence_json'],expected_evidence_sha256=second_spec['expected_evidence_sha256'],signals_json=second_spec['signals_json'],expected_signals_sha256=second_spec['expected_signals_sha256'])
    with conn(True) as r:pview=load_manifest(r,publication_key=second_spec['decision_key'],expected_manifest_sha256=second_spec['decision_sha256'],expected_context=pctx)
    nav=json.loads(portfolio_report(read(first_hash),pview,evidence_json=second_spec['evidence_json']))
    check('actual_partial_portfolio_nav_and_fees_reconcile',nav['nav_usd']=='1002.298960000000' and nav['liquidation_pnl_usd']=='2.237160000000' and read(first_hash)==first)
    (ev/'partial-portfolio.json').write_text(canonical_json(nav))
    lost=clone('residual_lost');killed=clone('residual_killed')
    with conn() as c:
        c.execute("CREATE FUNCTION task14_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected residual ledger failure'; END $$")
        c.execute('CREATE TRIGGER task14_fail BEFORE INSERT ON ledger_entries FOR EACH ROW EXECUTE FUNCTION task14_fail()')
    check('midwrite_rollback_keeps_exact_partial_position',raises(psycopg.Error,lambda:publish([first_spec,second_spec],first_hash)) and read(first_hash)==first)
    with conn() as c:c.execute('DROP TRIGGER task14_fail ON ledger_entries');c.execute('DROP FUNCTION task14_fail()')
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
    try:check('backend_termination_unknown',raises(ExitPublicationUnknown,lambda:publish_residual_run(r,KillWriter(w),**params([first_spec,second_spec],first_hash))))
    finally:r.close();w.close()
    check('backend_termination_rollback_preserves_predecessor',read(first_hash,killed)==first)
    check('retry_after_termination_closes_only_residual',publish([first_spec,second_spec],first_hash,killed).created and read(second_hash,killed)==second)
    barrier=Barrier(2)
    def concurrent(_):barrier.wait(timeout=5);return publish([first_spec,second_spec],first_hash)
    with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(concurrent,(0,1)))
    check('two_concurrent_second_attempts_create_once',sorted(r.created for r in receipts)==[False,True])
    check('second_exact_retry_does_not_oversell',not publish([first_spec,second_spec],first_hash).created and read(second_hash)==second)
    check('stale_first_attempt_retry_refused_after_advanced_head',raises(ExitConflict,lambda:publish([first_spec],paper_hash)))
    summary=summarize_exit(second)
    check('two_attempts_close_exactly_one_unit_and_all_basis',summary['sold_qty']=='1.000000000000' and summary['remaining_qty']=='0.000000000000' and summary['remaining_cost_usd']=='0.000000000000')
    check('both_entry_and_exit_fees_once_in_net_pnl',summary['realized_net_pnl_usd']=='2.297100000000' and summary['cash_usd']=='1002.297100000000')
    with conn(True) as r:closedview=load_manifest(r,publication_key=second_spec['execution_key'],expected_manifest_sha256=second_spec['execution_sha256'],expected_context=pctx)
    closed_ev=inputs(30,123)[0];closednav=json.loads(portfolio_report(read(second_hash),closedview,evidence_json=canonical_json(closed_ev)))
    check('actual_closed_portfolio_nav_equals_cash_realized_result',closednav['nav_usd']=='1002.297100000000' and closednav['pnl_usd']==closednav['realized_net_pnl_usd'] and read(second_hash)==second)
    (ev/'closed-portfolio.json').write_text(canonical_json(closednav))
    with conn(True) as c:check('all_ledger_transactions_balance' ,c.execute('SELECT count(*) FROM (SELECT transaction_id,currency FROM ledger_entries GROUP BY transaction_id,currency HAVING sum(amount)<>0) x').fetchone()[0]==0)
    from copy import deepcopy
    from unittest.mock import patch
    from gor.storage.performance_run import replay_performance_run,performance_context,_context
    from gor.paper.performance import append_performance_history
    from tests.test_performance import btc_evidence
    def pref(key,obj,at,context=None):
        raw=canonical_json(obj);digest=sha256(raw.encode()).hexdigest()
        pc=performance_context(ROOT,evidence_json=raw,expected_evidence_sha256=digest) if context is None else _context(context,raw,digest)
        pm=capture(key,at,pc)
        return dict(evidence_json=raw,expected_evidence_sha256=digest,publication_key=key,manifest_sha256=pm.manifest_sha256)
    benchmark_start=pref('btc-start',btc_evidence(),CUT)
    points=[]
    for i,(seconds,bid,count,stream_hash) in enumerate([(1,'99',0,paper_hash),(62,'90',1,first_hash),(64,'103.1',2,second_hash)]):
        a=inputs(100+i,seconds,bid=bid)
        if i==2:a[0]['quote_snapshot_id']=str(quote('fill-2',64,bid='103.1',size='20').normalized['snapshot_id'])
        else:insert(quote('decision-'+str(100+i),seconds,bid=bid))
        p=pref('performance-'+str(i),dict(portfolio=a[0],btc=btc_evidence(a)),CUT+timedelta(seconds=seconds))
        points.append(dict(p,attempt_count=count,expected_stream_sha256=stream_hash))
    perf_params=dict(root=ROOT,entry_params=ep,expected_paper_sha256=paper_hash,attempts=[first_spec,second_spec],benchmark_start=benchmark_start,points=points)
    def perf(**overrides):
        with conn(True) as r:return replay_performance_run(r,**(perf_params|overrides))
    performance=perf();history=json.loads(performance)
    check('performance_replays_actual_chain_at_three_correct_prefixes',len(history['points'])==3 and history['strategy_drawdown']['coverage']=='SAMPLED_COMPLETE' and history['points'][2]['strategy_nav_usd']=='1002.297100000000')
    check('independent_same_capital_btc_ask_fee_and_bid_mark',history['capital_usd']=='1000.000000000000' and json.loads(history['points'][0]['btc_json'])['qty']=='9.990009990009' and history['points'][2]['btc_nav_usd']=='1029.970029970027')
    check('drawdown_uses_opening_capital_and_prior_observed_peak',history['strategy_drawdown']['max_drawdown_usd']=='5.501040000000' and history['strategy_drawdown']['max_drawdown_pct']=='0.005501040000')
    check('new_connection_replay_is_byte_identical',perf()==performance)
    old=perf(points=points[:2]);last=history['points'][2]
    check('append_preserves_prior_receipts_and_matches_full_history',append_performance_history(old,expected_previous_sha256=sha256(old.encode()).hexdigest(),portfolio_json=last['portfolio_json'],btc_json=last['btc_json'])==performance)
    check('future_strategy_head_cannot_value_earlier_checkpoint',raises(ExitError,lambda:perf(points=[dict(points[0],attempt_count=2,expected_stream_sha256=second_hash)])))
    check('checkpoint_cannot_hide_already_available_exit',raises(ExitError,lambda:perf(points=[dict(points[1],attempt_count=0,expected_stream_sha256=paper_hash)])))
    check('checkpoint_wrong_stream_hash_refused',raises(ExitError,lambda:perf(points=[dict(points[0],expected_stream_sha256='0'*64)])))
    check('performance_missing_manifest_refused',raises(ManifestNotFound,lambda:perf(benchmark_start=dict(benchmark_start,publication_key='missing'))))
    changed=deepcopy(points);obj=json.loads(changed[0]['evidence_json']);obj['btc']['fees']['taker_bps']='20';raw=canonical_json(obj);changed[0].update(evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest())
    check('changed_performance_evidence_with_correct_digest_refuses_old_manifest',raises(ManifestConflict,lambda:perf(points=changed)))
    check('duplicate_performance_checkpoint_refused',raises(ExitError,lambda:perf(points=[points[0],points[0]])))
    check('reversed_performance_checkpoints_refused',raises(ExitError,lambda:perf(points=list(reversed(points)))))
    check('imagined_noncommitted_head_refused',raises(VerifiedRunConflict,lambda:perf(attempts=[first_spec],points=points[:2])))
    bad=json.loads(points[1]['evidence_json']);bad['btc']['quote_snapshot_id']='00000000-0000-0000-0000-000000000000'
    missing=pref('performance-missing-btc',bad,CUT+timedelta(seconds=62));missing.update(attempt_count=1,expected_stream_sha256=first_hash)
    incomplete=json.loads(perf(points=[points[0],missing]))
    check('missing_btc_point_stays_unknown_and_drawdown_partial',incomplete['points'][-1]['btc_nav_usd'] is None and incomplete['points'][-1]['excess_pnl_usd'] is None and incomplete['btc_drawdown']['max_drawdown_pct'] is None and incomplete['btc_drawdown']['coverage']=='PARTIAL')
    evaluation=ROOT/'config/evaluation.yaml';saved=evaluation.read_bytes();changed_policy=yaml.safe_load(saved);changed_policy['btc_hold_model']['quote_max_age_ms']=119000
    try:
        evaluation.write_text(yaml.safe_dump(changed_policy));check('changed_btc_policy_cannot_reuse_previous_manifest',raises(ManifestConflict,lambda:perf()))
    finally:evaluation.write_bytes(saved)
    with conn(True) as c:before_counts={t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    check('report_does_not_mutate_persisted_financial_stream',perf()==performance and read(second_hash)==second)
    with conn(True) as c:after_counts={t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    check('report_preserves_all_output_table_counts',before_counts==after_counts)
    (ev/'performance-history.json').write_text(performance);(ev/'performance-incomplete.json').write_text(canonical_json(incomplete));(ev/'performance-params.json').write_text(canonical_json({k:str(v) if k=='root' else v for k,v in perf_params.items()}))
    # Deterministic A->B->A context substitution. Actual persisted chain is B;
    # start/mark manifests are A. Only outer context reads are substituted.
    saved_risk=(ROOT/'config/risk.yaml').read_bytes();a_risk=yaml.safe_load(saved_risk);a_risk['exit_rules']['time_stop_seconds']=7200
    try:
        (ROOT/'config/risk.yaml').write_text(yaml.safe_dump(a_risk));context_a=verification_context(ROOT)
    finally:(ROOT/'config/risk.yaml').write_bytes(saved_risk)
    astart=pref('aba-start',btc_evidence(),CUT,context_a)
    apoints=[]
    for i,p in enumerate(points):
        obj=json.loads(p['evidence_json']);r=pref('aba-point-'+str(i),obj,CUT+timedelta(seconds=[1,62,64][i]),context_a);apoints.append(dict(r,attempt_count=p['attempt_count'],expected_stream_sha256=p['expected_stream_sha256']))
    with patch('gor.storage.performance_run.verification_context',return_value=context_a):
        check('outer_context_A_cannot_combine_actual_B_strategy_with_A_benchmark',raises(ManifestConflict,lambda:perf(benchmark_start=astart,points=apoints)))
    stale_spec=spec(3,200,target=stale,stale=True);stale_expected=replay([first_spec,stale_spec],first_hash,stale);stale_receipt=publish([first_spec,stale_spec],first_hash,stale);stale_hash=sha256(stale_expected.encode()).hexdigest()
    stale_rows=json.loads(read(stale_hash,stale));last=max(stale_rows['verifications'],key=lambda x:x['evaluated_at']);mark=json.loads(last['assumptions']['mark_json'])
    check('stale_attempt_records_blocked_mark_without_sell',last['status']!='PASS' and mark['position_state']=='EXIT_BLOCKED' and 'STALE_MARK' in mark['flags'] and len(stale_rows['paper_orders'])==2)
    check('stale_mark_uses_original_source_and_residual_quantity',mark['source_at']==(CUT+timedelta(seconds=2)).isoformat(timespec='microseconds').replace('+00:00','Z') and mark['qty']=='0.600000000000' and mark['gross_value_usd']=='60.894000000000')
    stale_ctx=strategy_attempt_context(ROOT,evidence_json=stale_spec['evidence_json'],expected_evidence_sha256=stale_spec['expected_evidence_sha256'],signals_json=stale_spec['signals_json'],expected_signals_sha256=stale_spec['expected_signals_sha256'])
    with conn(True,stale) as r:stale_view=load_manifest(r,publication_key=stale_spec['decision_key'],expected_manifest_sha256=stale_spec['decision_sha256'],expected_context=stale_ctx)
    stale_nav=json.loads(portfolio_report(read(stale_hash,stale),stale_view,evidence_json=stale_spec['evidence_json']))
    check('persisted_blocked_portfolio_keeps_state_and_haircut',stale_nav['mark']['position_state']=='EXIT_BLOCKED' and stale_nav['inventory_value_usd']=='60.894000000000' and 'STALE_MARK' in stale_nav['flags'])
    (ev/'blocked-portfolio.json').write_text(canonical_json(stale_nav))
    check('stale_attempt_preserves_all_financial_ledger_rows' ,stale_rows['ledger_entries']==json.loads(first)['ledger_entries'])
    check('stale_attempt_retry_idempotent',not publish([first_spec,stale_spec],first_hash,stale).created)
    recovery=spec(4,201,bid='104',size='20',target=stale);recovered=replay([first_spec,stale_spec,recovery],stale_hash,stale);rr=publish([first_spec,stale_spec,recovery],stale_hash,stale)
    check('fresh_quote_after_blocked_attempt_closes_residual',rr.created and read(rr.stream_sha256,stale)==recovered and summarize_exit(recovered)['remaining_qty']=='0.000000000000')
    class LostAck:
        def __init__(self,c):self.c=c
        def __getattr__(self,k):return getattr(self.c,k)
        @contextmanager
        def transaction(self):
            with self.c.transaction():yield
            raise psycopg.OperationalError('injected lostACK after first residual commit')
    with conn(True,lost) as r,conn(target=lost) as w:check('lost_ack_after_first_commit_unknown',raises(ExitPublicationUnknown,lambda:publish_residual_run(r,LostAck(w),**params([first_spec,second_spec],first_hash))))
    check('fresh_read_and_retry_resolve_lost_ack',read(second_hash,lost)==second and not publish([first_spec,second_spec],first_hash,lost).created)
    insert(quote('late',65,bid='106'))
    check('later_market_commit_does_not_change_performance_history',perf()==performance)
    check('later_market_commit_does_not_change_pinned_chain',replay([first_spec,second_spec],first_hash)==second)
    check('project_config_did_not_change_between_attempts',verification_context(ROOT)==ctx)
    risk=ROOT/'config/risk.yaml';overlay=risk.read_bytes();risk.write_bytes((ev/'project-risk-before.yaml').read_bytes())
    try:check('unknown_real_kyc_still_blocks',raises(VerificationIntegrityError,lambda:publish([first_spec,second_spec],first_hash)))
    finally:risk.write_bytes(overlay)
    for name,text in [('paper-base',paper),('first-attempt',first),('second-attempt',second),('stale-attempt',stale_expected),('recovered',recovered)]: (ev/(name+'.json')).write_text(text)
    (ev/'attempt-specs.json').write_text(json.dumps([first_spec,second_spec,stale_spec,recovery],indent=2));(ev/'runtime-context.json').write_text(json.dumps(ctx,indent=2))
    with conn(True) as c:counts={t:c.execute(sql.SQL('SELECT count(*) FROM public.{}').format(sql.Identifier(t))).fetchone()[0] for t in TABLES}
    report=dict(status='PASS',total=len(checks),skipped=0,checks=checks,counts=counts,summary=summary,stream_sha256=second_hash,receipts=[asdict(r) for r in receipts],limitations=['Synthetic market and KYC','One position, sampled checkpoints; top-ask/bid BTC reference, no capacity/fill guarantee; no scheduler','ABA check substitutes outer context reads deterministically; actual PostgreSQL chain/manifests','Stale mark not executable/liquidation guarantee','Backend termination not hostloss; lostACK injected after real commit'])
    (ev/'performance-results.json').write_text(json.dumps(report,indent=2));print(json.dumps(report))

if __name__=='__main__':
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_PERFORMANCE_EVIDENCE']);risk=ROOT/'config/risk.yaml';original=risk.read_bytes();(ev/'project-risk-before.yaml').write_bytes(original)
    obj=yaml.safe_load(original);obj['kyc_level']={'bybit':'synthetic-verified'};overlay=('# SYNTHETIC TEST OVERLAY; not account evidence.\n'+yaml.safe_dump(obj,sort_keys=True)).encode();(ev/'test-risk.yaml').write_bytes(overlay)
    try:risk.write_bytes(overlay);main()
    finally:risk.write_bytes(original);assert risk.read_bytes()==original
