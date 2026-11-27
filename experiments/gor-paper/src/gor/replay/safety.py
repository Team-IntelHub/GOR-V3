"""Offline fail-closed request consumer, NOT a detector or complete verifier.

Produces only REJECT decisions and opening virtual-capital entries. No order,
fill or trade P&L can be generated. Publication is in storage.safety_run.
"""
from datetime import datetime
from decimal import Decimal, localcontext
from hashlib import sha256
import json
from uuid import UUID

from gor.core.canonical import canonical_json
from gor.core.clock import ensure_utc
from gor.core.ids import deterministic_id
from gor.storage.input_manifest import FrozenInputs

VERSION = 'safety-replay-0.1.0'
TABLES = ('detector_runs','signals','signal_transitions','verifications','decisions',
          'positions','paper_orders','order_events','paper_fills','ledger_entries','opportunity_audits')


class SafetyError(ValueError): pass


def _time(value):
    return ensure_utc(datetime.fromisoformat(value.replace('Z','+00:00')))


def canonical_stream(rows):
    with localcontext() as ctx:
        ctx.prec=60
        return canonical_json({t:sorted(rows[t],key=canonical_json) for t in TABLES})


def build_safety_stream(frozen, *, request_json, expected_request_sha256, clock):
    """Pure offline calculation; public coordinator supplies freshly loaded input.

    Python FrozenInputs is not an authenticated capability. Call the database
    coordinator for publication, never accept an untrusted constructed instance.
    """
    try:
        with localcontext() as ctx:
            ctx.prec=60
            return _build(frozen,request_json,expected_request_sha256,clock)
    except SafetyError: raise
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
        raise SafetyError('invalid safety request/input') from exc


def _build(frozen,text,expected_hash,clock):
    if not isinstance(frozen,FrozenInputs):raise SafetyError('resolved frozen input required')
    if sha256(text.encode()).hexdigest()!=expected_hash:raise SafetyError('request hash mismatch')
    request=json.loads(text)
    if canonical_json(request)!=text:raise SafetyError('canonical request required')
    if set(request)!={'contract','run_key','origin','at','initial_cash_usd','candidates'} or request['contract']!='gor-safety-request-v1':
        raise SafetyError('unsupported request contract')
    for k in ('run_key','origin'):
        if not isinstance(request[k],str) or not request[k].strip() or len(request[k])>200:raise SafetyError('explicit bounded identity/origin required')
    at=ensure_utc(clock.now());payload=json.loads(frozen.selection.canonical_input)
    if at!=_time(request['at']) or at<_time(payload['as_of']):raise SafetyError('clock/cutoff mismatch')
    value=request['initial_cash_usd']
    if not isinstance(value,str):raise SafetyError('capital must be a fixed-scale string')
    capital=Decimal(value)
    if not capital.is_finite() or capital<=0 or capital>=Decimal('1e18') or format(capital.quantize(Decimal('1e-12')),'f')!=value:
        raise SafetyError('invalid fixed-scale opening capital')
    candidates=request['candidates']
    if not isinstance(candidates,list) or not candidates or len(candidates)>100:raise SafetyError('1..100 candidates required')
    seen=set()
    for item in candidates:
        if not isinstance(item,dict) or set(item)!={'instrument_id','eligibility'}:raise SafetyError('invalid candidate shape')
        iid=item['instrument_id']
        if not isinstance(iid,str) or str(UUID(iid))!=iid or iid in seen:raise SafetyError('duplicate/invalid instrument')
        seen.add(iid)
        if item['eligibility'] not in ('EXECUTABLE_CANDIDATE','DISCOVERY_ONLY'):raise SafetyError('invalid eligibility')
    records=payload['records']
    known={r['normalized']['instrument_id'] for r in records}
    if not seen<=known:raise SafetyError('candidate absent from frozen input')
    reference=dict(publication_key=frozen.publication_key,manifest_sha256=frozen.manifest_sha256,
                   input_sha256=frozen.selection.input_sha256,request_sha256=expected_hash)
    rows={t:[] for t in TABLES}
    run_id=deterministic_id('detector_run',dict(version=VERSION,reference=reference,request=request))
    # The schema requires a detector_run. This adapter is explicitly named, and
    # never presents the caller's candidate as an observed market opportunity.
    rows['detector_runs'].append(dict(run_id=run_id,detector_name='safety-request-adapter-NOT-DETECTOR',
        detector_version=VERSION,config_hash=expected_hash,code_revision=VERSION,as_of=at))
    for item in sorted(candidates,key=lambda x:x['instrument_id']):
        iid=item['instrument_id'];eligible=item['eligibility']
        selected=[r for r in records if r['normalized']['instrument_id']==iid]
        quotes=[r for r in selected if r['table']=='market_snapshots' and r['normalized']['kind'] in ('quote','orderbook')]
        # Selection order already includes available time, source priority and tie breakers.
        quote=quotes[-1]['normalized'] if quotes else None
        reasons=['VERIFIER_NOT_IMPLEMENTED','FEE_INPUT_NOT_CAPTURED','AVAILABILITY_NOT_CAPTURED','EXIT_MODEL_NOT_IMPLEMENTED']
        if quote is None:reasons.append('QUOTE_UNAVAILABLE')
        elif quote['kind']!='orderbook' or not quote['depth']:reasons.append('DEPTH_UNAVAILABLE')
        status='UNVERIFIABLE'
        if eligible=='DISCOVERY_ONLY':status='NOT_ELIGIBLE';reasons.append('DISCOVERY_ONLY')
        reasons=sorted(reasons)
        sid=deterministic_id('signal',dict(run_id=run_id,instrument_id=iid,at=at))
        rows['signals'].append(dict(signal_id=sid,run_id=run_id,instrument_id=iid,observed_at=at,
            eligibility=eligible,score=Decimal(0),direction='NONE',
            features=dict(kind='CALLER_REQUEST_NOT_DETECTED_SIGNAL',origin=request['origin'],input=reference),
            input_event_ids=[r['normalized']['event_id'] for r in selected],
            rationale='Offline safety request; no detector/strategy acceptance'))
        prior=None
        for state in ('NEW','VERIFYING',status):
            rows['signal_transitions'].append(dict(transition_id=deterministic_id('signal_transition',dict(signal_id=sid,state=state,at=at)),
                signal_id=sid,at=at,from_state=prior,to_state=state,reason_codes=reasons if state==status else []))
            prior=state
        vid=deterministic_id('verification',dict(signal_id=sid,at=at,status=status,version=VERSION,reasons=reasons))
        rows['verifications'].append(dict(verification_id=vid,signal_id=sid,position_id=None,purpose='ENTRY',
            evaluated_at=at,status=status,entry_quote_snapshot_id=quote['snapshot_id'] if quote else None,
            exit_quote_snapshot_id=None,liquidity_snapshot_id=None,fee_schedule_id=None,
            fee_model_version='UNIMPLEMENTED',risk_model_version=VERSION,expected_cost_usd=None,
            worst_case_cost_usd=None,executable_notional_usd=None,reason_codes=reasons,
            assumptions=dict(input=reference,scope='rejection-only; fee IDs do not capture fee values')))
        did=deterministic_id('decision',dict(verification_id=vid,decided_at=at,action='REJECT',policy_version=VERSION))
        rows['decisions'].append(dict(decision_id=did,signal_id=sid,verification_id=vid,position_id=None,
            decided_at=at,action='REJECT',trigger='SIGNAL',notional_usd=Decimal(0),margin_usd=Decimal(0),
            committed_capital_usd=Decimal(0),reserve_after_usd=capital,reduce_fraction=None,
            reason_codes=reasons,policy_version=VERSION))
    tx=deterministic_id('ledger_transaction',dict(run_id=run_id,purpose='OPENING_VIRTUAL_CAPITAL',at=at,capital=capital))
    for seq,(account,amount) in enumerate((('cash:USD',capital),('equity:virtual-capital',-capital))):
        rows['ledger_entries'].append(dict(entry_id=deterministic_id('ledger_entry',dict(transaction_id=tx,account=account,currency='USD',seq=seq)),
            transaction_id=tx,posted_at=at,account=account,currency='USD',amount=amount,
            source_ref='safety-run:'+str(run_id)+':opening-capital'))
    return canonical_stream(rows)
