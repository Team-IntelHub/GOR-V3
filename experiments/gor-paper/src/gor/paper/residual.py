"""Sequential offline exit attempts and conservative immutable decision marks."""
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from hashlib import sha256
import json
from gor.core.canonical import canonical_json,SCALE
from gor.paper.exit import _build,_balances,ExitError,summarize_exit
from gor.verification.spot import _time,_book,_number,_provenance,_shape,_require,FEES,FX,Gate
from gor.verification.persistence import canonical_verified_stream


def mark_position(stream,frozen,*,evidence_json,exit_blocked):
    """Mark remaining inventory, never mutate cash/ledger or fabricate execution.

    Current bid needs fresh book and FX. If unavailable use a preceding retained
    mark's raw unit bid, with original source timestamps and STALE_MARK. Unknown
    current fee makes net value unknown. Haircut is applied once to raw bid.
    """
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:return _mark(stream,frozen,json.loads(evidence_json),exit_blocked)
        except ExitError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:raise ExitError('invalid mark inputs') from exc


def _mark(stream,frozen,obj,blocked):
    rows=json.loads(stream)
    if canonical_verified_stream(rows)!=stream or type(blocked) is not bool:raise ExitError('canonical portfolio and explicit exit state required')
    entry=next(v for v in rows['verifications'] if v['purpose']=='ENTRY');entry_obj=json.loads(entry['assumptions']['evidence_json']);req=entry_obj['request'];policy=entry_obj['policy'];at=_time(obj['evaluated_at'])
    if _time(json.loads(frozen.selection.canonical_input)['as_of'])!=at:raise ExitError('exact valuation cutoff required')
    if any(_time(x['posted_at'])>at for x in rows['ledger_entries']):raise ExitError('future portfolio state at mark')
    summary=summarize_exit(stream);qty=Decimal(summary['remaining_qty']);cost=Decimal(summary['remaining_cost_usd'])
    buy_ids={o['order_id'] for o in rows['paper_orders'] if o['side']=='BUY'}
    buy_fee=sum((Decimal(f['fee_usd']) for f in rows['paper_fills'] if f['order_id'] in buy_ids),Decimal(0))
    remaining_fee=buy_fee-Decimal(summary['allocated_entry_fee_usd'])
    out=dict(contract='gor-position-mark-v1',valuation_at=at,position_id=rows['positions'][0]['position_id'],position_state='EXIT_BLOCKED' if blocked else 'EXIT_PENDING',qty=qty,cost_usd=cost,remaining_entry_fee_usd=remaining_fee,flags=[],source_quote_snapshot_id=None,source_at=None,source_unit_bid_usd=None,source_bid=None,source_fx_rate=None,source_fx_sha256=None,fee_evidence_sha256=None,gross_value_usd=None,net_value_usd=None,unrealized_net_pnl_usd=None,model='long-bid-once-haircut-v1')
    if qty==0:
        out.update(position_state='CLOSED',gross_value_usd=Decimal(0),net_value_usd=Decimal(0),unrealized_net_pnl_usd=Decimal(0));return canonical_json(out)
    if qty<0 or cost<0:raise ExitError('negative holding')
    fx=obj.get('fx');unit=None;source=None
    try:
        _shape(fx,FX,'FX');_provenance(fx,at,policy['evidence_max_age_ms']);_require(fx['quote_ccy']==req['quote_ccy'],'FX_SCOPE_MISMATCH')
        rate=_number(fx['usd_per_quote'],positive=True)
        candidates=[r for r in frozen.selection.records if r['table']=='market_snapshots' and r['normalized']['instrument_id']==req['instrument_id']]
        for record in reversed(candidates):
            try:
                depth=_book(frozen,record['normalized']['snapshot_id'],req,at,policy['quote_max_age_ms'])
                unit=depth['bids'][0][0]*rate;source=record;break
            except (Gate,ValueError,TypeError,KeyError,ArithmeticError):continue
    except (Gate,ValueError,TypeError,KeyError,ArithmeticError):pass
    if source is not None:
        out.update(source_quote_snapshot_id=source['normalized']['snapshot_id'],source_at=source['effective_available_at'],source_unit_bid_usd=unit,source_bid=depth['bids'][0][0],source_fx_rate=rate,source_fx_sha256=sha256(canonical_json(fx).encode()).hexdigest());out['flags'].append('FRESH_MARK')
    else:
        candidates=[]
        for v in rows['verifications']:
            raw=v['assumptions'].get('mark_json')
            if raw is None:continue
            if sha256(raw.encode()).hexdigest()!=v['assumptions'].get('mark_sha256'):raise ExitError('retained mark hash mismatch')
            prior=json.loads(raw)
            if prior['position_id']!=out['position_id'] or _time(prior['valuation_at'])>at:raise ExitError('invalid prior mark identity/time')
            if prior['source_unit_bid_usd'] is not None:candidates.append(prior)
        if candidates:
            prior=max(candidates,key=lambda p:(_time(p['source_at']),_time(p['valuation_at'])))
            unit=_number(prior['source_bid'],positive=True)*_number(prior['source_fx_rate'],positive=True)
            for k in ('source_quote_snapshot_id','source_at','source_unit_bid_usd','source_bid','source_fx_rate','source_fx_sha256'):out[k]=prior[k]
            out['flags'].append('STALE_MARK')
        else:out['flags'].append('UNVALUED')
    fee_rate=None
    try:
        f=obj.get('fees');_shape(f,FEES,'FEES');_provenance(f,at,policy['evidence_max_age_ms'])
        _require(f['venue']==req['venue'] and f['instrument_type']=='spot' and f['account_tier']==policy['account_tier'],'FEE_SCOPE_MISMATCH')
        _require(_time(f['effective_from'])<=at and (f['effective_to'] is None or at<_time(f['effective_to'])),'FEE_NOT_EFFECTIVE')
        _require(_number(f['gas_usd'])==_number(f['withdrawal_usd'])==0,'FIXED_COST_UNSUPPORTED')
        fee_rate=_number(f['taker_bps'])/10000;_require(fee_rate<=1,'INVALID_FEE_RATE');out['fee_evidence_sha256']=sha256(canonical_json(f).encode()).hexdigest()
    except (Gate,ValueError,TypeError,KeyError,ArithmeticError):
        fee_rate=None;out['flags'].append('FEES_UNKNOWN')
    if unit is not None:
        band=_number(policy['slippage_band_bps'])/10000
        value=(qty*unit*(1-band if blocked else 1)).quantize(SCALE);out['gross_value_usd']=value
        if fee_rate is not None:
            fee=(value*fee_rate).quantize(SCALE);out['net_value_usd']=value-fee;out['unrealized_net_pnl_usd']=value-fee-cost-remaining_fee
    return canonical_json(out)


def build_residual_exit_stream(stream,decision_inputs,execution_inputs,*,evidence_json,expected_evidence_sha256,execution_config):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            if sha256(evidence_json.encode()).hexdigest()!=expected_evidence_sha256:raise ExitError('attempt evidence hash mismatch')
            result=_build(stream,decision_inputs,execution_inputs,json.loads(evidence_json),evidence_json,expected_evidence_sha256,execution_config,residual=True)
            before={v['verification_id'] for v in json.loads(stream)['verifications']};rows=json.loads(result)
            verification=next(v for v in rows['verifications'] if v['verification_id'] not in before)
            mark=mark_position(stream,decision_inputs,evidence_json=evidence_json,exit_blocked=verification['status']!='PASS')
            verification['assumptions'].update(mark_json=mark,mark_sha256=sha256(mark.encode()).hexdigest(),scope='OFFLINE_SEQUENTIAL_EXIT_ATTEMPT')
            return canonical_verified_stream(rows)
        except ExitError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:raise ExitError('invalid residual exit') from exc
