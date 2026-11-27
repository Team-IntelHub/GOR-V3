"""Independent offline long-spot ENTRY verifier; no orders or allocation.

Evidence is explicit and hash-pinned, not authenticated venue/account truth.
Missing inputs fail closed. The supported model prices a current round trip and
an adverse slippage-band scenario; capital at risk assumes full principal loss.
"""
from datetime import datetime
from decimal import Decimal, ROUND_DOWN, localcontext
from hashlib import sha256
import json
import re
from uuid import UUID

from gor.core.canonical import canonical_json, SCALE
from gor.core.clock import ensure_utc
from gor.core.ids import deterministic_id
from gor.storage.input_manifest import FrozenInputs

VERSION='spot-entry-verifier-0.1.0'
REQUEST='signal_id signal_observed_at instrument_id venue symbol instrument_type base_asset quote_ccy side eligibility notional_usd entry_snapshot_id exit_snapshot_id'.split()
POLICY='version quote_max_age_ms evidence_max_age_ms participation_cap slippage_band_bps max_cost_usd min_cash_reserve_usd max_strategy_usd max_committed_usd max_venue_usd max_counterparty_usd max_correlation_usd max_loss_usd max_drawdown_pct jurisdiction account_type account_tier kyc_level leverage'.split()
PROVENANCE='available_at valid_until source_ref source_sha256'.split()
FEES=PROVENANCE+'fee_schedule_id venue instrument_type account_tier taker_bps maker_bps gas_usd withdrawal_usd effective_from effective_to'.split()
FX=PROVENANCE+'quote_ccy usd_per_quote'.split()
AVAILABILITY=PROVENANCE+'instrument_id venue jurisdiction account_type account_tier kyc_level allowed'.split()
RISK=PROVENANCE+'instrument_id venue counterparty correlation_group cash_usd strategy_committed_usd total_committed_usd venue_committed_usd counterparty_committed_usd correlation_committed_usd remaining_loss_budget_usd drawdown_pct feed_healthy ledger_healthy event_risk_block'.split()


class VerificationIntegrityError(ValueError):pass
class Gate(Exception):
    def __init__(self,status,reason):self.status=status;self.reason=reason


def _require(condition,reason,status='UNVERIFIABLE'):
    if not condition:raise Gate(status,reason)


def _shape(obj,fields,name):
    _require(isinstance(obj,dict) and set(obj)==set(fields),'INVALID_'+name)


def _number(value,*,positive=False):
    _require(isinstance(value,str) and len(value)<=60,'INVALID_NUMBER')
    n=Decimal(value)
    _require(n.is_finite() and n>=0 and n<Decimal('1e18') and n.quantize(SCALE)==n,'INVALID_NUMBER')
    _require(not positive or n>0,'NONPOSITIVE_NUMBER')
    return n


def _time(value):
    _require(isinstance(value,str),'INVALID_TIME')
    return ensure_utc(datetime.fromisoformat(value.replace('Z','+00:00')))


def _text(value):
    return isinstance(value,str) and bool(value.strip()) and len(value)<=500


def _uuid(value):
    return isinstance(value,str) and str(UUID(value))==value


def _provenance(obj,at,max_age):
    _require(_text(obj['source_ref']) and isinstance(obj['source_sha256'],str) and re.fullmatch('[a-f0-9]{64}',obj['source_sha256']),'MISSING_PROVENANCE')
    available=_time(obj['available_at']);expires=_time(obj['valid_until'])
    _require(available<=at<expires,'EVIDENCE_NOT_AVAILABLE')
    _require((at-available).total_seconds()*1000<=max_age,'EVIDENCE_STALE','STALE')


def _book(frozen,ref,request,at,max_age):
    matches=[r for r in frozen.selection.records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==ref]
    _require(len(matches)==1,'QUOTE_NOT_FROZEN')
    row=matches[0];n=row['normalized'];key=json.loads(row['instrument_key'])
    _require(n['instrument_id']==request['instrument_id'] and key==dict(venue=request['venue'],symbol=request['symbol'],type=request['instrument_type']),'QUOTE_SCOPE_MISMATCH')
    _require(n['kind']=='orderbook' and not n['quality_flags'],'QUOTE_OR_QUALITY_INVALID')
    _require(n['attributes'].get('quote_ccy')==request['quote_ccy'] and n['attributes'].get('base_asset')==request['base_asset'],'QUOTE_DENOMINATION_UNKNOWN')
    for value in (row['effective_available_at'],n['source_event_at']):
        _require(value is not None,'QUOTE_TIME_UNKNOWN')
        t=_time(value);_require(t<=at,'FUTURE_QUOTE')
        _require((at-t).total_seconds()*1000<=max_age,'QUOTE_STALE','STALE')
    depth=n['depth'];_shape(depth,['bids','asks'],'DEPTH')
    result={}
    for side in ('bids','asks'):
        levels=depth[side];_require(isinstance(levels,list) and 0<len(levels)<=10000,'DEPTH_UNAVAILABLE')
        parsed=[]
        for level in levels:
            _require(isinstance(level,list) and len(level)==2,'INVALID_DEPTH_LEVEL')
            price,size=(_number(x,positive=True) for x in level)
            if parsed:_require(price<parsed[-1][0] if side=='bids' else price>parsed[-1][0],'UNSORTED_DEPTH')
            parsed.append((price,size))
        result[side]=parsed
    _require(result['bids'][0][0]<=result['asks'][0][0],'CROSSED_BOOK')
    for side,name in [('bids','bid'),('asks','ask')]:
        _require((_number(n[name],positive=True),_number(n[name+'_size'],positive=True))==result[side][0],'TOP_OF_BOOK_MISMATCH')
    return result


def _walk(levels,qty,participation,limit,buy):
    remaining=qty;amount=Decimal(0)
    for price,size in levels:
        if (buy and price>limit) or (not buy and price<limit):break
        take=min(remaining,(size*participation).quantize(SCALE,rounding=ROUND_DOWN))
        amount+=take*price;remaining-=take
        if remaining==0:return amount
    raise Gate('FAIL','ENTRY_DEPTH_INSUFFICIENT' if buy else 'EXIT_DEPTH_INSUFFICIENT')


def verify_spot(frozen,*,evidence_json,expected_evidence_sha256,clock):
    """Canonical result. Integrity mismatch raises; gate rejection returns status.

    All monetary calculations use local precision60 then canonical scale12.
    Unknown/malformed critical evidence cannot produce PASS.
    """
    if not isinstance(frozen,FrozenInputs) or not isinstance(evidence_json,str) or len(evidence_json.encode())>1024*1024 or sha256(evidence_json.encode()).hexdigest()!=expected_evidence_sha256:
        raise VerificationIntegrityError('exact resolved input and pinned evidence required')
    with localcontext() as ctx:
        ctx.prec=60
        reference=dict(publication_key=frozen.publication_key,manifest_sha256=frozen.manifest_sha256,input_sha256=frozen.selection.input_sha256,evidence_sha256=expected_evidence_sha256)
        result=dict(contract='gor-spot-verification-v1',version=VERSION,input=reference,status='UNVERIFIABLE',reason_codes=[],
            evaluated_at=None,verification_id=None,entry_quote_snapshot_id=None,exit_quote_snapshot_id=None,fee_schedule_id=None,
            qty=None,executable_notional_usd=None,expected_cost_usd=None,worst_case_cost_usd=None,capital_required_usd=None,worst_case_loss_usd=None,
            assumptions=['offline long-spot entry only','fees and eligibility are sourced assertions, not authenticated facts','full principal loss possible; stop not guaranteed','slippage-band cost is a scenario, not guaranteed future execution'])
        try:
            obj=json.loads(evidence_json)
            _require(canonical_json(obj)==evidence_json,'NONCANONICAL_EVIDENCE')
            _shape(obj,['contract','evaluated_at','request','policy','fees','fx','availability','risk'],'EVIDENCE')
            _require(obj['contract']=='gor-spot-verification-inputs-v1','UNSUPPORTED_CONTRACT')
            at=ensure_utc(clock.now());result['evaluated_at']=at
            _require(at==_time(obj['evaluated_at']),'CLOCK_MISMATCH')
            _require(_time(json.loads(frozen.selection.canonical_input)['as_of'])<=at,'INPUT_CUTOFF_IN_FUTURE')
            req=obj['request'];p=obj['policy'];fee=obj['fees'];fx=obj['fx'];a=obj['availability'];risk=obj['risk']
            for item,fields,name in [(req,REQUEST,'REQUEST'),(p,POLICY,'POLICY'),(fee,FEES,'FEES'),(fx,FX,'FX'),(a,AVAILABILITY,'AVAILABILITY'),(risk,RISK,'RISK')]:_shape(item,fields,name)
            _require(all(_text(req[k]) for k in ['venue','symbol','base_asset','quote_ccy']),'INVALID_INSTRUMENT')
            _require(all(_uuid(req[k]) for k in ['instrument_id','signal_id','entry_snapshot_id','exit_snapshot_id']),'INVALID_REFERENCE')
            _require(req['eligibility'] in ('EXECUTABLE_CANDIDATE','DISCOVERY_ONLY'),'INVALID_ELIGIBILITY')
            _require(req['eligibility']=='EXECUTABLE_CANDIDATE' and req['instrument_type']=='spot' and req['side']=='BUY','MODULE_NOT_ELIGIBLE','NOT_ELIGIBLE')
            _require(_time(req['signal_observed_at'])<=at,'FUTURE_SIGNAL')
            _require(type(p['leverage']) is int and p['leverage']==1,'LEVERAGE_NOT_SUPPORTED','NOT_ELIGIBLE')
            _require(all(_text(p[k]) for k in ['version','jurisdiction','account_type','account_tier','kyc_level']),'POLICY_IDENTITY_MISSING')
            for k in ['quote_max_age_ms','evidence_max_age_ms']:_require(type(p[k]) is int and 0<p[k]<=86400000,'INVALID_MAX_AGE')
            cap=_number(p['participation_cap'],positive=True);band=_number(p['slippage_band_bps'])/10000
            _require(cap<=1 and band<1,'INVALID_EXECUTION_LIMIT')
            amounts={k:_number(p[k]) for k in p if k.startswith('max_') and k not in ['quote_max_age_ms','evidence_max_age_ms']}
            minimum=_number(p['min_cash_reserve_usd']);_require(amounts['max_drawdown_pct']<=1,'INVALID_DRAWDOWN_LIMIT')
            for supplied in (fee,fx,a,risk):_provenance(supplied,at,p['evidence_max_age_ms'])
            _require(_uuid(fee['fee_schedule_id']),'INVALID_FEE_REFERENCE')
            _require(all(fee[k]==v for k,v in [('venue',req['venue']),('instrument_type','spot'),('account_tier',p['account_tier'])]),'FEE_SCOPE_MISMATCH')
            start=_time(fee['effective_from']);end=_time(fee['effective_to']) if fee['effective_to'] is not None else None
            _require(start<=at and (end is None or at<end),'FEE_NOT_EFFECTIVE')
            taker=_number(fee['taker_bps']);maker=_number(fee['maker_bps']);_require(max(taker,maker)<=10000,'INVALID_FEE_RATE')
            rate=taker/10000;fixed=_number(fee['gas_usd'])+_number(fee['withdrawal_usd'])
            _require(fx['quote_ccy']==req['quote_ccy'],'FX_SCOPE_MISMATCH');conversion=_number(fx['usd_per_quote'],positive=True)
            _require(all(a[k]==v for k,v in [('instrument_id',req['instrument_id']),('venue',req['venue']),('jurisdiction',p['jurisdiction']),('account_type',p['account_type']),('account_tier',p['account_tier']),('kyc_level',p['kyc_level'])]),'AVAILABILITY_SCOPE_MISMATCH')
            _require(type(a['allowed']) is bool,'AVAILABILITY_UNKNOWN');_require(a['allowed'],'VENUE_UNAVAILABLE','FAIL')
            _require(risk['instrument_id']==req['instrument_id'] and risk['venue']==req['venue'] and _text(risk['counterparty']) and _text(risk['correlation_group']),'RISK_SCOPE_MISMATCH')
            for k in ['feed_healthy','ledger_healthy','event_risk_block']:_require(type(risk[k]) is bool,'RISK_STATE_UNKNOWN')
            _require(risk['feed_healthy'],'FEED_UNRELIABLE','FAIL');_require(risk['ledger_healthy'],'LEDGER_CHECK_FAILED','FAIL');_require(not risk['event_risk_block'],'EVENT_RISK_BLOCK','FAIL')
            entry=_book(frozen,req['entry_snapshot_id'],req,at,p['quote_max_age_ms']);exit_book=_book(frozen,req['exit_snapshot_id'],req,at,p['quote_max_age_ms'])
            notional=_number(req['notional_usd'],positive=True);ask=entry['asks'][0][0];bid=exit_book['bids'][0][0]
            qty=(notional/(ask*conversion)).quantize(SCALE,rounding=ROUND_DOWN);_require(qty>0,'REQUEST_BELOW_PRECISION','FAIL')
            buy_limit=ask*(1+band);sell_limit=bid*(1-band)
            bought=_walk(entry['asks'],qty,cap,buy_limit,True)*conversion
            sold=_walk(exit_book['bids'],qty,cap,sell_limit,False)*conversion
            expected=max(Decimal(0),bought-sold)+(bought+sold)*rate+fixed
            worst_buy=qty*buy_limit*conversion;worst_sell=qty*sell_limit*conversion
            worst=max(Decimal(0),worst_buy-worst_sell)+(worst_buy+worst_sell)*rate+fixed
            capital=worst_buy*(1+rate)+fixed
            _require(worst<=amounts['max_cost_usd'],'COST_LIMIT','FAIL')
            _require(_number(risk['cash_usd'])-capital>=minimum,'CASH_RESERVE_LIMIT','FAIL')
            for field,limit in [('strategy_committed_usd','max_strategy_usd'),('total_committed_usd','max_committed_usd'),('venue_committed_usd','max_venue_usd'),('counterparty_committed_usd','max_counterparty_usd'),('correlation_committed_usd','max_correlation_usd')]:
                _require(_number(risk[field])+capital<=amounts[limit],limit.upper(),'FAIL')
            _require(capital<=min(amounts['max_loss_usd'],_number(risk['remaining_loss_budget_usd'])),'FULL_LOSS_BUDGET','FAIL')
            _require(_number(risk['drawdown_pct'])<=amounts['max_drawdown_pct'],'DRAWDOWN_LIMIT','FAIL')
            result.update(status='PASS',reason_codes=['SPOT_ENTRY_GATES_PASS'],entry_quote_snapshot_id=req['entry_snapshot_id'],exit_quote_snapshot_id=req['exit_snapshot_id'],fee_schedule_id=fee['fee_schedule_id'],qty=qty,executable_notional_usd=bought,expected_cost_usd=expected,worst_case_cost_usd=worst,capital_required_usd=capital,worst_case_loss_usd=capital)
        except Gate as e:result.update(status=e.status,reason_codes=[e.reason])
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):result.update(status='UNVERIFIABLE',reason_codes=['INVALID_CRITICAL_INPUT'])
        result['verification_id']=deterministic_id('verification',dict(version=VERSION,reference=reference,evaluated_at=result['evaluated_at']))
        return canonical_json(result)
