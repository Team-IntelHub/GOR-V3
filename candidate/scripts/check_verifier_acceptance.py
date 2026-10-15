"""PostgreSQL frozen-binding tests; no real venue fees/accounts or trading."""
import json
import os
from pathlib import Path
from hashlib import sha256
from copy import deepcopy
from decimal import Decimal
from uuid import uuid5
from datetime import timedelta
import psycopg
import yaml
from psycopg import IsolationLevel
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import capture_inputs,publish_manifest,ManifestConflict,ManifestNotFound,ManifestError
from gor.verification.frozen import verification_context,replay_verification
from gor.verification.spot import VerificationIntegrityError
from tests.verifier_fixtures import book,evidence
from tests.m1_05_fixtures import CUT,IID,NS,PRIORITIES
from tests.test_correction_writer import insert_record

ROOT=Path(__file__).resolve().parents[1]
BASE=Path('/var/lib/wkb-remote/gor-m105-verifier-20261011-work')


def main():
    assert ROOT.parent==BASE and os.getuid()!=0
    ev=Path(os.environ['GOR_VERIFIER_EVIDENCE']);dsn=os.environ['GOR_VERIFIER_DSN'];checks=[]
    def check(name,condition,**detail):
        checks.append(dict(check=name,result='PASS' if condition else 'FAIL',**detail));(ev/'checks-progress.json').write_text(json.dumps(checks,indent=2)+'\n');assert condition,name
    def raises(error,fn):
        try:fn()
        except error:return True
        return False
    def conn(read=False):
        c=psycopg.connect(dsn,connect_timeout=5)
        if read:c.isolation_level=IsolationLevel.REPEATABLE_READ;c.read_only=True
        return c
    def insert(c,row,label):
        payload={'fixture':label,'book':row.normalized['depth']};h=sha256(canonical_json(payload).encode()).hexdigest()
        raw={**row.raw,'payload':payload,'payload_sha256':h,'content_sha256':h,'schema_version':'synthetic-task08','collector_version':'test-only','market_type':'spot','symbol':'BTCUSDT'}
        insert_record(c,'raw_events',raw);insert_record(c,'market_snapshots',dict(row.normalized))
    def capture(key):
        context=verification_context(ROOT)
        with conn(True) as c:d=capture_inputs(c,as_of=CUT,source_priorities=PRIORITIES,context=context)
        with conn() as c:publish_manifest(c,publication_key=key,draft=d)
        return d
    def replay(key='original',digest=None):
        with conn(True) as c:return replay_verification(c,root=ROOT,publication_key=key,expected_manifest_sha256=digest or original.manifest_sha256)
    with conn() as c:
        assert c.execute('SELECT current_database()').fetchone()[0]=='gor_verifier_test'
        c.execute("INSERT INTO instruments VALUES(%s,'bybit','BTCUSDT','spot','BTC','USDT','{}')",(IID,))
        insert(c,book(),'original-book')
    config=ROOT/'config/verification_inputs.json';base=evidence();config.write_text(canonical_json(base))
    pending=conn()
    try:
        late=book();late.raw['event_id']=uuid5(NS,'late-verifier-event');late.normalized['event_id']=late.raw['event_id'];late.normalized['snapshot_id']=uuid5(NS,'late-verifier-snapshot')
        for part in (late.raw,late.normalized):part['available_at']+=timedelta(seconds=1)
        late.raw['received_at']+=timedelta(seconds=1)
        late.normalized.update(bid=Decimal('199'),ask=Decimal('200'),depth={'bids':[['199','20']],'asks':[['200','20']]})
        insert(pending,late,'delayed-second-book')
        original=capture('original');before=replay()
        check('committed_original_pass',json.loads(before)['status']=='PASS')
        check('computed_expected_roundtrip_cost',json.loads(before)['expected_cost_usd']=='1.199000000000')
        pending.commit()
    finally:pending.close()
    check('delayed_commit_preserves_original_result',replay()==before)
    changed=capture('new-market-view')
    check('new_market_capture_has_distinct_report_identity',replay('new-market-view',changed.manifest_sha256)!=before)
    check('fresh_connection_replay_identical',replay()==before)
    check('wrong_expected_hash_rejected',raises(ManifestConflict,lambda:replay(digest='0'*64)))
    check('missing_manifest_no_current_data_fallback',raises(ManifestNotFound,lambda:replay('missing')))
    with conn() as c:check('writable_reader_refused',raises(ManifestError,lambda:replay_verification(c,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    with conn(True) as c:
        c.execute('SELECT 1')
        check('existing_read_transaction_refused',raises(ManifestError,lambda:replay_verification(c,root=ROOT,publication_key='original',expected_manifest_sha256=original.manifest_sha256)))
    original_bytes=config.read_bytes()
    altered=deepcopy(base);altered['fees']['taker_bps']='1000';config.write_text(canonical_json(altered))
    check('changed_fee_values_block_original_manifest',raises(ManifestConflict,replay))
    updated=capture('new-fee-view');newreport=replay('new-fee-view',updated.manifest_sha256)
    check('new_fee_manifest_rejected_by_cost_gate',json.loads(newreport)['status']=='FAIL' and json.loads(newreport)['reason_codes']==['COST_LIMIT'])
    config.write_bytes(original_bytes);check('restored_exact_evidence_replays_original',replay()==before)
    for section,field,value,status in [('availability','allowed',None,'UNVERIFIABLE'),('risk','event_risk_block',True,'FAIL'),('fees','effective_to',CUT.isoformat(),'UNVERIFIABLE'),('fx','available_at',(CUT+timedelta(seconds=1)).isoformat(),'UNVERIFIABLE')]:
        altered=deepcopy(base);altered[section][field]=value;config.write_text(canonical_json(altered));key=section+'-negative';d=capture(key)
        check('frozen_'+key+'_fails_closed',json.loads(replay(key,d.manifest_sha256))['status']==status)
    config.write_bytes(original_bytes)
    # Existing immutable fee table is not a replay data source. The exact captured
    # artifact (whose source authenticity is not asserted) remains authoritative.
    with conn() as c:
        c.execute("INSERT INTO fee_schedules(fee_schedule_id,venue,instrument_type,account_tier,maker_bps,taker_bps,effective_from,source_ref,source_sha256) VALUES(%s,'bybit','spot','other',0,1000,%s,'synthetic-new-database-fee',%s)",(uuid5(NS,'unrelated-fee'),CUT,'2'*64))
    check('unrelated_fee_table_insert_cannot_change_replay',replay()==before)
    with conn(True) as c:
        counts=c.execute('SELECT (SELECT count(*) FROM decisions),(SELECT count(*) FROM verifications),(SELECT count(*) FROM paper_orders),(SELECT count(*) FROM paper_fills),(SELECT count(*) FROM ledger_entries)').fetchone()
        check('verifier_does_not_trade_or_write_outputs',counts==(0,0,0,0,0))
    check('final_exact_original_replay',replay()==before)
    (ev/'verification-pass.json').write_text(before);(ev/'verification-rejected.json').write_text(newreport)
    (ev/'runtime-context.json').write_text(json.dumps(verification_context(ROOT),indent=2)+'\n')
    for field,value in [('participation_cap','1'),('min_cash_reserve_usd','0')]:
        changed_policy=deepcopy(base);changed_policy['policy'][field]=value;config.write_text(canonical_json(changed_policy))
        check('project_'+field+'_override_rejected',raises(VerificationIntegrityError,lambda:verification_context(ROOT)))
    config.write_bytes(original_bytes)
    (ev/'pinned-input-manifest.json').write_text(original.canonical_manifest)
    result=dict(status='PASS',total=len(checks),skipped=0,checks=checks,verification_sha256=sha256(before.encode()).hexdigest(),
        limitations=['Constructed book/fee/FX/availability/risk fixtures, not real account truth','Offline read-only verifier, no allocation or fills',
        'Config evidence bytes must be retained; manifest pins their hash','No fullM1-05/06/07 acceptance or deployment'])
    (ev/'verifier-results.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))


if __name__=='__main__':
    assert ROOT.parent==BASE and os.getuid()!=0
    # Only the disposable candidate receives a temporary fictional KYC value.
    # Restore the authoritative project bytes even if any test fails.
    project_risk=ROOT/'config/risk.yaml';original_risk=project_risk.read_bytes()
    ev=Path(os.environ['GOR_VERIFIER_EVIDENCE'])
    (ev/'project-risk-before.yaml').write_bytes(original_risk)
    test_risk=yaml.safe_load(original_risk);test_risk['kyc_level']={'bybit':'synthetic-verified'}
    overlay=('# SYNTHETIC TEST OVERLAY; not real KYC or deployment configuration.\n'+yaml.safe_dump(test_risk,sort_keys=True)).encode()
    (ev/'test-risk.yaml').write_bytes(overlay)
    try:
        project_risk.write_bytes(overlay)
        main()
    finally:
        project_risk.write_bytes(original_risk)
        assert project_risk.read_bytes()==original_risk

