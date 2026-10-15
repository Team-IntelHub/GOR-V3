"""Task17 bounded integration probe; owned temporary cluster, no service/live orders."""
import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json,os,time
from pathlib import Path
import psycopg
from psycopg import IsolationLevel,sql
from psycopg.rows import dict_row
from gor.core.canonical import canonical_json
from gor.core.clock import SystemClock,SimulationClock
from gor.collectors.binance_stream_capture import capture
from gor.storage.binance_stream import store_session
from gor.storage.input_manifest import capture_inputs,publish_manifest,load_manifest,ManifestConflict
from gor.storage.safety_run import runtime_context
from gor.storage.verified_run import publish_verified_run,readback_verified_run
from gor.storage.paper_run import publish_paper_run,replay_paper_run,readback_paper_run
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from gor.paper.simulation import DEFAULT_PROFILE,PROFILE,entry_evidence
from gor.paper.portfolio import portfolio_report
from tests.test_binance_stream import packet,frame,AT,MS

ROOT=Path(__file__).resolve().parents[1]
BASE=Path('/var/lib/wkb-remote/gor-m105-simulation-20261012-work')

def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    dsn=os.environ['GOR_SIMULATION_DSN'];ev=Path(os.environ['GOR_SIMULATION_EVIDENCE'])
    live=os.environ.get('GOR_SIMULATION_LIVE')=='1'
    assert 'dbname=gor_simulation_' in dsn and 'gor-m105-simulation-' in dsn and 'socket-' in dsn
    checks=[];out={'mode':'ISOLATED_PAPER_SIMULATION','real_orders_sent':0,'real_account_kyc':'UNKNOWN',
        'fees':'ASSUMED','fx':'ASSUMED','initial_virtual_cash_usd':'500','input_kind':'LIVE_PUBLIC_CAPTURE' if live else 'SYNTHETIC',
        'sampling':'THREE_BOUNDED_SNAPSHOTS_NOT_CONTINUOUS_EXECUTION','current_feed':'CLOSED','detector':'CALLER_REQUEST_NOT_STRATEGY_SIGNAL'}
    original={n:((ROOT/'config'/n).read_bytes() if (ROOT/'config'/n).exists() else None) for n in [PROFILE,'verification_inputs.json']}
    def save(name,obj):
        text=obj if isinstance(obj,str) else canonical_json(obj)
        (ev/name).write_text(text)
    def check(name,ok):
        checks.append({'check':name,'result':'PASS' if ok else 'FAIL'});save('checks-progress.json',checks)
        if not ok:raise AssertionError(name)
    def conn(read=False,target=None,dicts=False):
        c=psycopg.connect(target or dsn,connect_timeout=5,row_factory=dict_row if dicts else None)
        c.execute("SET lock_timeout='5s'; SET statement_timeout='10s'");c.commit()
        if read:c.isolation_level=IsolationLevel.REPEATABLE_READ;c.read_only=True
        return c
    def freeze(key,at):
        context=verification_context(ROOT)
        with conn(True) as r:draft=capture_inputs(r,as_of=at,source_priorities={'binance':50},context=context)
        with conn() as w:publish_manifest(w,publication_key=key,draft=draft)
        save(key+'-manifest.json',draft.canonical_manifest)
        return draft
    def take(label,seconds):
        if live:
            report=asyncio.run(capture(ev/label,clock=SystemClock(),target_updates=4))
            if report['collection_status']!='PASS':raise RuntimeError('public capture blocked: '+label)
            p=next(s for s in report['sessions'] if s['status']=='SYNCED');clock=SystemClock()
        else:
            at=AT+timedelta(seconds=seconds);p=packet()
            p['frames']=[frame(U=99,u=100,at=at,E=MS+seconds*1000),frame(at=at,E=MS+seconds*1000,b=[['99','20']],a=[['101','20']])]
            p['snapshot']['received_at']=p['snapshot']['requested_at']=p['processed_at']=at;clock=SimulationClock(at)
        with conn(dicts=True) as c:stored=store_session(c,p,clock=clock)
        # This is the actual post-commit decision time, never the source event time.
        at=SystemClock().now() if live else clock.now()
        save(label+'-stored.json',stored)
        return stored['snapshot'],at
    try:
        with conn() as c:
            counts=c.execute('SELECT (SELECT count(*) FROM raw_events),(SELECT count(*) FROM paper_orders),(SELECT count(*) FROM verifications)').fetchone()
            check('fresh_isolated_database',counts==(0,0,0))
            actual=c.execute('SHOW data_directory').fetchone()[0]
            check('owned_private_cluster',str(BASE) in actual and c.execute('SHOW listen_addresses').fetchone()[0]=='')
        (ROOT/'config'/PROFILE).write_text(canonical_json(DEFAULT_PROFILE))
        first,at=take('decision-capture',0)
        obj=entry_evidence(ROOT,runtime_context(ROOT)['config_hashes'],first,at=at,notional_usd='100')
        raw=canonical_json(obj);(ROOT/'config/verification_inputs.json').write_text(raw)
        save('verification_inputs.json',raw);save(PROFILE,DEFAULT_PROFILE)
        d=freeze('decision',at);ctx=verification_context(ROOT);save('runtime-context.json',ctx)
        with conn(True) as r,conn() as w:verified=publish_verified_run(r,w,root=ROOT,publication_key='decision',expected_manifest_sha256=d.manifest_sha256)
        with conn(True) as r:base=readback_verified_run(r,expected_stream_sha256=verified.stream_sha256)
        save('verified.json',base)
        check('paper_label_unknown_real_kyc',json.loads(base)['verifications'][0]['assumptions']['real_account_kyc']=='UNKNOWN')
        out['verification_status']=verified.status
        if verified.status!='PASS':
            out['result']='BLOCKED_BY_VERIFIER';return
        check('positive_verification_committed_before_future_capture',verified.created)
        second,later=take('execution-capture',1)
        deadline=at+timedelta(seconds=60)
        if live:
            # Let the real observation window finish before claiming terminal status.
            while SystemClock().now()<deadline:time.sleep(min(.25,max(0,(deadline-SystemClock().now()).total_seconds())))
        ex=freeze('execution',deadline)
        params=dict(root=ROOT,publication_key='decision',expected_manifest_sha256=d.manifest_sha256,execution_key='execution',expected_execution_sha256=ex.manifest_sha256,expected_verified_sha256=verified.stream_sha256)
        with conn(True) as r:expected=replay_paper_run(r,**params)
        digest=sha256(expected.encode()).hexdigest();rows=json.loads(expected)
        check('only_later_execution_prices',all(f['quote_snapshot_id']==str(second['snapshot_id']) for f in rows['paper_fills']))
        if not live:
            with conn() as c:
                c.execute("CREATE FUNCTION task17_fail() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected task17 ledger failure'; END $$")
                c.execute('CREATE TRIGGER task17_fail BEFORE INSERT ON ledger_entries FOR EACH ROW EXECUTE FUNCTION task17_fail()')
            failed=False
            try:
                with conn(True) as r,conn() as w:publish_paper_run(r,w,**params)
            except psycopg.Error:failed=True
            with conn(True) as r:unchanged=readback_verified_run(r,expected_stream_sha256=verified.stream_sha256)==base
            check('failed_ledger_write_rolls_back_orders_and_fills',failed and unchanged)
            with conn() as c:c.execute('DROP TRIGGER task17_fail ON ledger_entries');c.execute('DROP FUNCTION task17_fail()')
        def publish():
            with conn(True) as r,conn() as w:return publish_paper_run(r,w,**params)
        with ThreadPoolExecutor(max_workers=2) as pool:receipts=list(pool.map(lambda _:publish(),range(2)))
        check('concurrent_publish_once',sum(r.created for r in receipts)==1)
        check('same_retry_no_duplicate',publish().created is False)
        with conn(True) as r:readback=readback_paper_run(r,expected_stream_sha256=digest)
        check('exact_persisted_replay',readback==expected);save('paper-stream.json',readback)
        balances={};totals={}
        for x in rows['ledger_entries']:
            k=(x['account'],x['currency']);balances[k]=balances.get(k,Decimal(0))+Decimal(x['amount'])
            k=(x['transaction_id'],x['currency']);totals[k]=totals.get(k,Decimal(0))+Decimal(x['amount'])
        check('500_virtual_capital_and_balanced_ledger',balances['equity:virtual-capital','USD']==-500 and not any(totals.values()))
        check('unused_reserve_released',balances.get(('reserve:USD','USD'),Decimal(0))==0)
        last,mark_at=take('mark-capture',61)
        md=freeze('mark',mark_at)
        markev=canonical_json(dict(evaluated_at=mark_at,fees=obj['fees'],fx=obj['fx']))
        with conn(True) as r:mf=load_manifest(r,publication_key='mark',expected_manifest_sha256=md.manifest_sha256,expected_context=verification_context(ROOT))
        report=portfolio_report(readback,mf,evidence_json=markev);save('portfolio.json',report);save('mark-evidence.json',markev)
        p=json.loads(report)
        check('portfolio_reconciles_500_capital',Decimal(p['capital_flows_usd'])==500 and Decimal(p['nav_usd'])-500==Decimal(p['pnl_usd']))
        check('mark_is_fresh_or_empty_position',('FRESH_MARK' in p['flags']) or p['mark']['qty']=='0.000000000000')
        check('paid_fees_separate_from_future_closing_fee',Decimal(p['fees_paid_usd'])==sum(Decimal(f['fee_usd']) for f in rows['paper_fills']))
        # With no explicit profile, normal project KYC must still fail closed.
        (ROOT/'config'/PROFILE).unlink();blocked=False
        try:verification_context(ROOT)
        except VerificationIntegrityError:blocked=True
        check('real_account_path_still_blocked',blocked)
        (ROOT/'config'/PROFILE).write_text(canonical_json(DEFAULT_PROFILE))
        (ROOT/'config'/PROFILE).write_text(canonical_json({**DEFAULT_PROFILE,'taker_bps':'11'}));blocked=False
        try:
            with conn(True) as r:replay_paper_run(r,**params)
        except (VerificationIntegrityError,ManifestConflict):blocked=True
        check('changed_assumptions_refuse_old_manifest',blocked)
        out.update(result='PASS',fills=len(rows['paper_fills']),orders=len(rows['paper_orders']),
            stream_sha256=digest,virtual_cash_usd=p['cash_usd'],nav_usd=p['nav_usd'],pnl_usd=p['pnl_usd'],
            fees_paid_usd=p['fees_paid_usd'],position_state=p['mark']['position_state'],
            decision_at=at,mark_at=mark_at,limitations=['Sparse snapshots may miss executions','Request is a plumbing probe, not a strategy edge','USDT/USD=1 and fees assumed','One bounded entry and mark; no performance or full M1 acceptance'])
    except Exception as exc:
        out.update(result='ERROR',error=type(exc).__name__+': '+str(exc));raise
    finally:
        for n,raw in original.items():
            p=ROOT/'config'/n
            if raw is None:p.unlink(missing_ok=True)
            else:p.write_bytes(raw)
        out['checks']=checks;out['config_restored']=all(((ROOT/'config'/n).read_bytes() if (ROOT/'config'/n).exists() else None)==raw for n,raw in original.items())
        save('simulation-results.json',out);print(canonical_json(out),flush=True)

if __name__=='__main__':main()
