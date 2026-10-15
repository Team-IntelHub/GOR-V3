"""Offline BTC reference comparison and drawdown over explicit NAV checkpoints.

This benchmark is a spread/fee-aware reference, not an executable fill model.
Pure functions accept caller assertions; the storage coordinator binds manifests.
"""
from decimal import Decimal, localcontext, ROUND_HALF_EVEN, ROUND_DOWN
from hashlib import sha256
import json
from gor.core.canonical import canonical_json, SCALE
from gor.paper.exit import ExitError
from gor.verification.persistence import canonical_verified_stream
from gor.verification.spot import _time, _shape, _number, _book, _provenance, _require, FEES, FX, Gate

POLICY_FIELDS={'version','quote_max_age_ms','evidence_max_age_ms','price_model','fee_model','capital_flows'}
REQUEST_FIELDS={'instrument_id','venue','symbol','instrument_type','base_asset','quote_ccy'}

def validate_policy(p):
    if not isinstance(p,dict) or set(p)!=POLICY_FIELDS:raise ExitError('exact benchmark policy required')
    expected=dict(version='btc-reference-hold-0.1.0',price_model='top_ask_then_bid',fee_model='explicit_taker',capital_flows='one_initial_usd')
    if any(p[k]!=v for k,v in expected.items()):raise ExitError('unsupported benchmark model')
    if any(type(p[k]) is not int or not 1<=p[k]<=86400000 for k in ['quote_max_age_ms','evidence_max_age_ms']):raise ExitError('invalid benchmark freshness')

def _canonical(raw):
    obj=json.loads(raw)
    if canonical_json(obj)!=raw:raise ExitError('canonical JSON required')
    return obj

def _input(frozen,raw,digest,policy):
    validate_policy(policy)
    if not isinstance(raw,str) or len(raw.encode())>1048576 or sha256(raw.encode()).hexdigest()!=digest:raise ExitError('benchmark evidence hash mismatch')
    obj=_canonical(raw)
    _shape(obj,['contract','evaluated_at','request','account_tier','quote_snapshot_id','fees','fx'],'BENCHMARK')
    _shape(obj['request'],REQUEST_FIELDS,'BENCHMARK_REQUEST')
    if obj['contract']!='gor-btc-reference-inputs-v1' or obj['request']['base_asset']!='BTC' or obj['request']['instrument_type']!='spot':raise ExitError('BTC spot reference required')
    if not isinstance(obj['account_tier'],str) or not obj['account_tier'].strip():raise ExitError('explicit fee tier required')
    at=_time(obj['evaluated_at'])
    if _time(json.loads(frozen.selection.canonical_input)['as_of'])!=at:raise ExitError('exact benchmark cutoff required')
    ref=dict(publication_key=frozen.publication_key,manifest_sha256=frozen.manifest_sha256,input_sha256=frozen.selection.input_sha256,evidence_sha256=digest)
    return obj,at,ref

def _market(frozen,obj,at,policy):
    req=obj['request'];fx=obj['fx'];_shape(fx,FX,'FX');_provenance(fx,at,policy['evidence_max_age_ms'])
    _require(fx['quote_ccy']==req['quote_ccy'],'FX_SCOPE_MISMATCH')
    conversion=_number(fx['usd_per_quote'],positive=True)
    depth=_book(frozen,obj['quote_snapshot_id'],req,at,policy['quote_max_age_ms'])
    row=next(r for r in frozen.selection.records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==obj['quote_snapshot_id'])
    return depth['asks'][0][0]*conversion,depth['bids'][0][0]*conversion,row['effective_available_at']

def _fee(obj,at,policy):
    f=obj['fees'];_shape(f,FEES,'FEES');_provenance(f,at,policy['evidence_max_age_ms'])
    _require(f['venue']==obj['request']['venue'] and f['instrument_type']=='spot' and f['account_tier']==obj['account_tier'],'FEE_SCOPE_MISMATCH')
    _require(_time(f['effective_from'])<=at and (f['effective_to'] is None or at<_time(f['effective_to'])),'FEE_NOT_EFFECTIVE')
    _require(_number(f['gas_usd'])==_number(f['withdrawal_usd'])==0,'FIXED_COST_UNSUPPORTED')
    rate=_number(f['taker_bps'])/10000;_require(rate<=1,'INVALID_FEE_RATE')
    return rate

def start_btc_hold(stream,frozen,*,evidence_json,expected_evidence_sha256,policy):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            obj,at,ref=_input(frozen,evidence_json,expected_evidence_sha256,policy)
            rows=json.loads(stream)
            if canonical_verified_stream(rows)!=stream:raise ExitError('canonical portfolio stream required')
            flows=[r for r in rows['ledger_entries'] if r['account']=='equity:virtual-capital']
            if len(flows)!=1 or flows[0]['currency']!='USD' or _time(flows[0]['posted_at'])!=at:raise ExitError('one matching initial USD flow and start time required')
            capital=-Decimal(flows[0]['amount']);_number(str(capital),positive=True)
            result=dict(contract='gor-btc-reference-state-v1',model='REFERENCE_ONLY_NO_FILL_OR_CAPACITY_GUARANTEE',status='N/A',reason=None,start_at=at,capital_usd=capital,request=obj['request'],account_tier=obj['account_tier'],policy=policy,policy_sha256=sha256(canonical_json(policy).encode()).hexdigest(),input=ref,qty=None,cash_usd=None,entry_fee_usd=None,entry_principal_usd=None,source_at=None)
            try:
                ask,_,source_at=_market(frozen,obj,at,policy);fee=_fee(obj,at,policy)
                qty=(capital/(ask*(1+fee))).quantize(SCALE,rounding=ROUND_DOWN)
                _require(qty>0,'QUANTITY_BELOW_PRECISION')
                principal=(qty*ask).quantize(SCALE);paid=(principal*fee).quantize(SCALE)
                # Independent monetary rounding can exceed the pre-rounding budget.
                if principal+paid>capital:
                    qty-=SCALE;principal=(qty*ask).quantize(SCALE);paid=(principal*fee).quantize(SCALE)
                _require(qty>0 and principal+paid<=capital,'ROUNDING_BUDGET_UNSUPPORTED')
                result.update(status='AVAILABLE',qty=qty,cash_usd=capital-principal-paid,entry_fee_usd=paid,entry_principal_usd=principal,source_at=source_at)
            except (Gate,KeyError,ValueError,TypeError,ArithmeticError) as exc:result['reason']=exc.reason if isinstance(exc,Gate) else 'INVALID_BENCHMARK_START_INPUT'
            return canonical_json(result)
        except ExitError:raise
        except (Gate,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as exc:raise ExitError('invalid BTC benchmark start') from exc

def mark_btc_hold(state,frozen,*,evidence_json,expected_evidence_sha256,expected_state_sha256,policy):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            if sha256(state.encode()).hexdigest()!=expected_state_sha256:raise ExitError('benchmark start state hash mismatch')
            s=_canonical(state);obj,at,ref=_input(frozen,evidence_json,expected_evidence_sha256,policy)
            if s['contract']!='gor-btc-reference-state-v1' or s['policy_sha256']!=sha256(canonical_json(policy).encode()).hexdigest() or s['policy']!=policy:raise ExitError('benchmark policy mismatch')
            if s['request']!=obj['request'] or s['account_tier']!=obj['account_tier'] or at<_time(s['start_at']):raise ExitError('benchmark identity/period mismatch')
            result=dict(contract='gor-btc-reference-point-v1',model=s['model'],start_state_sha256=expected_state_sha256,start_at=s['start_at'],valuation_at=at,capital_usd=s['capital_usd'],status='N/A' if s['status']=='N/A' else 'UNAVAILABLE',reason=s['reason'],flags=[],qty=s['qty'],cash_usd=s['cash_usd'],entry_fee_usd=s['entry_fee_usd'],nav_usd=None,pnl_usd=None,liquidation_nav_usd=None,estimated_exit_fee_usd=None,source_at=None,input=ref)
            if s['status']=='N/A':return canonical_json(result)
            if s['status']!='AVAILABLE':raise ExitError('unknown benchmark start status')
            qty=_number(s['qty'],positive=True);cash=_number(s['cash_usd'])
            try:
                _,bid,source_at=_market(frozen,obj,at,policy);value=(qty*bid).quantize(SCALE);nav=cash+value
                result.update(status='AVAILABLE',source_at=source_at,nav_usd=nav,pnl_usd=nav-Decimal(s['capital_usd']),flags=['FRESH_BENCHMARK'])
            except (Gate,KeyError,ValueError,TypeError,ArithmeticError) as exc:
                result.update(reason=exc.reason if isinstance(exc,Gate) else 'INVALID_BENCHMARK_POINT',flags=['BENCHMARK_UNAVAILABLE']);return canonical_json(result)
            try:
                fee=(value*_fee(obj,at,policy)).quantize(SCALE);result.update(estimated_exit_fee_usd=fee,liquidation_nav_usd=nav-fee)
            except (Gate,KeyError,ValueError,TypeError,ArithmeticError):result['flags'].append('FEES_UNKNOWN')
            return canonical_json(result)
        except ExitError:raise
        except (Gate,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as exc:raise ExitError('invalid BTC benchmark mark') from exc

def _drawdown(points,key,capital,start):
    peak=capital;peak_at=start;max_usd=Decimal(0);max_pct=Decimal(0);best_peak=start;trough=start;missing=0
    for point in points:
        raw=point[key];flags=point['strategy_flags'] if key=='strategy_nav_usd' else point['btc_flags']
        if raw is None or 'STALE_MARK' in flags or 'UNVALUED' in flags:
            missing+=1;continue
        nav=_number(raw);at=point['valuation_at']
        if nav>peak:peak=nav;peak_at=at
        usd=peak-nav;pct=usd/peak
        if pct>max_pct:max_pct=pct;best_peak=peak_at;trough=at
        max_usd=max(max_usd,usd)
    return dict(coverage='PARTIAL' if missing else 'SAMPLED_COMPLETE',missing_or_stale_points=missing,max_drawdown_usd=None if missing else max_usd,max_drawdown_pct=None if missing else max_pct.quantize(SCALE),observed_max_drawdown_usd=max_usd,observed_max_drawdown_pct=max_pct.quantize(SCALE),percentage_peak_at=best_peak,percentage_trough_at=trough)

def performance_history(pairs):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            if not isinstance(pairs,list) or not 1<=len(pairs)<=4096:raise ExitError('1..4096 explicit checkpoints required')
            points=[];capital=None;start=None;identity=None;last=None
            for pair in pairs:
                if not isinstance(pair,(list,tuple)) or len(pair)!=2:raise ExitError('portfolio and BTC point required')
                p_raw,b_raw=pair;p=_canonical(p_raw);b=_canonical(b_raw)
                if p['contract']!='gor-single-position-portfolio-v1' or b['contract']!='gor-btc-reference-point-v1':raise ExitError('known report contracts required')
                at=_time(p['valuation_at']);this_start=_time(p['cash_benchmark']['start_at']);this_cap=_number(p['capital_flows_usd'],positive=True)
                this_identity=(p['mark']['position_id'],b['start_state_sha256'])
                if _time(b['valuation_at'])!=at or _time(b['start_at'])!=this_start or _number(b['capital_usd'],positive=True)!=this_cap or at<=this_start:raise ExitError('same capital and period required')
                if capital is None:capital=this_cap;start=this_start;identity=this_identity
                if capital!=this_cap or start!=this_start or identity!=this_identity or (last is not None and at<=last):raise ExitError('strict ordered same-position history required')
                last=at;pv=_number(p['nav_usd']) if p['nav_usd'] is not None else None;bv=_number(b['nav_usd']) if b['nav_usd'] is not None else None
                comparable=pv is not None and bv is not None and not {'STALE_MARK','UNVALUED','BENCHMARK_UNAVAILABLE'}.intersection(p['flags']+b['flags'])
                points.append(dict(valuation_at=at,strategy_nav_usd=pv,btc_nav_usd=bv,cash_nav_usd=capital,strategy_flags=p['flags'],btc_flags=b['flags'],excess_pnl_usd=pv-bv if comparable else None,portfolio_json=p_raw,portfolio_sha256=sha256(p_raw.encode()).hexdigest(),btc_json=b_raw,btc_sha256=sha256(b_raw.encode()).hexdigest()))
            # Canonicalize Decimal fields once so drawdown uses the saved precision.
            points=json.loads(canonical_json(points))
            return canonical_json(dict(contract='gor-performance-history-v1',sampling='CALLER_SUPPLIED_CHECKPOINTS',evaluation_status='NOT_STARTED',start_at=start,end_at=last,capital_usd=capital,initial_baseline='OPENING_CAPITAL_BEFORE_REFERENCE_COSTS',points=points,strategy_drawdown=_drawdown(points,'strategy_nav_usd',capital,start),btc_drawdown=_drawdown(points,'btc_nav_usd',capital,start),parking_benchmark=dict(status='N/A',reason='REALIZABLE_LENDING_AND_COST_INPUTS_MISSING')))
        except ExitError:raise
        except (Gate,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as exc:raise ExitError('invalid performance checkpoints') from exc

def append_performance_history(previous,*,expected_previous_sha256,portfolio_json,btc_json):
    if sha256(previous.encode()).hexdigest()!=expected_previous_sha256:raise ExitError('history predecessor hash mismatch')
    old=_canonical(previous);pairs=[(p['portfolio_json'],p['btc_json']) for p in old['points']]
    if performance_history(pairs)!=previous:raise ExitError('history content inconsistent with receipts')
    return performance_history(pairs+[(portfolio_json,btc_json)])
