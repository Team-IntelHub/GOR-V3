"""One isolated long-spot exit over a task10 paper entry, never live trading.

Decision-time valuation and verification are separate from future execution.
The public DB coordinator is the trust boundary; this pure model is offline.
"""
from datetime import timedelta
from decimal import Decimal, localcontext, ROUND_HALF_EVEN, ROUND_DOWN, ROUND_CEILING
from hashlib import sha256
import json
from gor.core.canonical import canonical_json, SCALE
from gor.core.ids import deterministic_id
from gor.verification.persistence import canonical_verified_stream
from gor.verification.spot import (_book, _number, _time, _provenance, _shape,
    _require, _uuid, _walk, FEES, FX, AVAILABILITY, PROVENANCE, Gate)
from gor.paper.entry import PaperError

VERSION='isolated-paper-exit-0.1.0'
class ExitError(PaperError): pass


def _balances(rows):
    out={}
    for row in rows['ledger_entries']:
        k=(row['account'],row['currency']);out[k]=out.get(k,Decimal(0))+Decimal(row['amount'])
    return out


def _fee_row(f):
    return dict(fee_schedule_id=f['fee_schedule_id'],venue=f['venue'],instrument_type=f['instrument_type'],account_tier=f['account_tier'],maker_bps=_number(f['maker_bps']),taker_bps=_number(f['taker_bps']),withdrawal_fees=dict(withdrawal_usd=f['withdrawal_usd'],gas_usd=f['gas_usd']),effective_from=_time(f['effective_from']),effective_to=_time(f['effective_to']) if f['effective_to'] else None,source_ref=f['source_ref'],source_sha256=f['source_sha256'])


def _live_evidence(obj,req,policy,at):
    fee,fx,a,h=(obj[k] for k in ('fees','fx','availability','health'))
    for value,fields,label in [(fee,FEES,'FEES'),(fx,FX,'FX'),(a,AVAILABILITY,'AVAILABILITY'),(h,PROVENANCE+['feed_healthy','ledger_healthy'],'HEALTH')]:
        _shape(value,fields,label);_provenance(value,at,policy['evidence_max_age_ms'])
    _require(_uuid(fee['fee_schedule_id']),'INVALID_FEE_ID')
    _require(all(fee[k]==v for k,v in [('venue',req['venue']),('instrument_type','spot'),('account_tier',policy['account_tier'])]),'FEE_SCOPE_MISMATCH')
    _require(_time(fee['effective_from'])<=at and (fee['effective_to'] is None or at<_time(fee['effective_to'])),'FEE_NOT_EFFECTIVE')
    _require(max(_number(fee['taker_bps']),_number(fee['maker_bps']))<=10000,'INVALID_FEE_RATE')
    _require(_number(fee['gas_usd'])==_number(fee['withdrawal_usd'])==0,'FIXED_COST_UNSUPPORTED')
    _require(fx['quote_ccy']==req['quote_ccy'],'FX_SCOPE_MISMATCH');_number(fx['usd_per_quote'],positive=True)
    _require(all(a[k]==v for k,v in [('instrument_id',req['instrument_id']),('venue',req['venue']),('jurisdiction',policy['jurisdiction']),('account_type',policy['account_type']),('account_tier',policy['account_tier']),('kyc_level',policy['kyc_level'])]),'AVAILABILITY_SCOPE_MISMATCH')
    _require(type(a['allowed']) is bool and a['allowed'],'VENUE_UNAVAILABLE')
    _require(h['feed_healthy'] is True and h['ledger_healthy'] is True,'FEED_OR_LEDGER_UNHEALTHY')


def build_exit_stream(paper_stream,decision_inputs,execution_inputs,*,evidence_json,expected_evidence_sha256,execution_config):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            if sha256(evidence_json.encode()).hexdigest()!=expected_evidence_sha256:raise ExitError('exit evidence hash mismatch')
            return _build(paper_stream,decision_inputs,execution_inputs,json.loads(evidence_json),evidence_json,expected_evidence_sha256,execution_config)
        except ExitError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:raise ExitError('invalid exit input') from exc


def _build(stream,frozen,execution,obj,raw,digest,config,*,residual=False,strategy_json=None):
    version='isolated-residual-exit-0.1.0' if residual else VERSION
    if strategy_json is not None:version='isolated-strategy-exit-0.1.0'
    rows=json.loads(stream)
    if canonical_verified_stream(rows)!=stream or len(rows['positions'])!=1:raise ExitError('exact single-entry portfolio required')
    entries=[v for v in rows['verifications'] if v['purpose']=='ENTRY']
    buys=[o for o in rows['paper_orders'] if o['side']=='BUY']
    if len(entries)!=1 or len(buys)!=1 or (not residual and (len(rows['paper_orders'])!=1 or len(rows['verifications'])!=1)):raise ExitError('exact single-entry portfolio required')
    entry=entries[0];entry_obj=json.loads(entry['assumptions']['evidence_json']);req=entry_obj['request'];p=entry_obj['policy'];asset=req['base_asset']
    if entry['purpose']!='ENTRY' or entry['status']!='PASS' or buys[0]['side']!='BUY':raise ExitError('PASS paper BUY required')
    if canonical_json(obj)!=raw or set(obj)!=set('contract evaluated_at position_selector quote_snapshot_id fees fx availability health'.split()) or obj['contract']!='gor-paper-exit-inputs-v1':raise ExitError('canonical exit contract required')
    at=_time(obj['evaluated_at']);pid=rows['positions'][0]['position_id'];b=_balances(rows)
    qty=b.get(('inventory:'+asset,asset),Decimal(0));cost=b.get(('inventory_cost:'+asset,'USD'),Decimal(0));cash=b.get(('cash:USD','USD'),Decimal(0))
    if obj['position_selector']!='single-entry' or qty<=0 or cost<0 or (cost==0 and not residual) or b.get(('reserve:USD','USD'),0)!=0:raise ExitError('settled positive inventory required')
    # Reject a view using entry outcomes that were not yet available at exit time.
    if any(_time(x['posted_at'])>at for x in rows['ledger_entries']) or any(_time(x['at'])>at for x in rows['order_events']):raise ExitError('entry has not settled at exit decision time')
    if residual:
        if any(_time(v['evaluated_at'])>=at for v in rows['verifications'] if v['purpose']=='EXIT'):raise ExitError('new attempt must follow previous decision')
        for order in rows['paper_orders']:
            events=[e for e in rows['order_events'] if e['order_id']==order['order_id']]
            if not events or not any(e['status'] in ('FILLED','EXPIRED','NO_FILL') for e in events):raise ExitError('previous order not terminal')
    elif not any(e['status'] in ('FILLED','EXPIRED') for e in rows['order_events']):raise ExitError('entry not terminal')
    if _time(json.loads(frozen.selection.canonical_input)['as_of'])!=at:raise ExitError('exact decision cutoff required')
    if type(config['latency_ms']) is not int or not 0<=config['latency_ms']<=60000 or type(config['order_ttl_seconds']) is not int or not 0<config['order_ttl_seconds']<=86400:raise ExitError('invalid execution window')
    cap=_number(p['participation_cap'],positive=True);band=_number(p['slippage_band_bps'])/10000
    if cap>1 or band>=1 or config['fill_price_source']!='orderbook_only' or config['max_fills_per_order_per_snapshot']!=1 or _number(config['participation_cap'])!=cap or Decimal(str(config['slippage_band_bps']))/10000!=band:raise ExitError('execution policy mismatch')
    expires=at+timedelta(seconds=config['order_ttl_seconds']);ready=at+timedelta(milliseconds=config['latency_ms'])
    if _time(json.loads(execution.selection.canonical_input)['as_of'])!=expires:raise ExitError('exact complete execution window required')
    reference=dict(publication_key=frozen.publication_key,manifest_sha256=frozen.manifest_sha256,input_sha256=frozen.selection.input_sha256,evidence_sha256=digest,paper_stream_sha256=sha256(stream.encode()).hexdigest())
    if strategy_json is not None:reference['strategy_sha256']=sha256(strategy_json.encode()).hexdigest()
    vid=deterministic_id('verification',dict(version=version,input=reference))
    buy_fees=sum(Decimal(f['fee_usd']) for f in rows['paper_fills'] if f['order_id']==buys[0]['order_id'])
    if residual:
        bought=sum(Decimal(f['qty']) for f in rows['paper_fills'] if f['order_id']==buys[0]['order_id'])
        buy_fees-= (buy_fees*(bought-qty)/bought).quantize(SCALE)
    report=dict(version=version,status='UNVERIFIABLE',reason_codes=[],evaluated_at=at,qty=qty,inventory_cost_usd=cost,entry_fees_usd=buy_fees,gross_liquidation_value_usd=None,net_liquidation_value_usd=None,unrealized_net_pnl_usd=None,expected_cost_usd=None,worst_case_cost_usd=None,input=reference)
    fee_row=None;limit=None
    try:
        _live_evidence(obj,req,p,at)
        depth=_book(frozen,obj['quote_snapshot_id'],req,at,p['quote_max_age_ms'])
        limit=(depth['bids'][0][0]*(1-band)).quantize(SCALE,rounding=ROUND_CEILING)
        gross=(_walk(depth['bids'],qty,cap,limit,False)*_number(obj['fx']['usd_per_quote'],positive=True)).quantize(SCALE)
        fees=(gross*_number(obj['fees']['taker_bps'])/10000).quantize(SCALE)
        top_value=qty*depth['bids'][0][0]*_number(obj['fx']['usd_per_quote'])
        expected=(top_value-gross+fees).quantize(SCALE)
        worst=(top_value-qty*limit*_number(obj['fx']['usd_per_quote'])+fees).quantize(SCALE)
        _require(worst<=_number(p['max_cost_usd']),'EXIT_COST_LIMIT','FAIL')
        fee_row=json.loads(canonical_json(_fee_row(obj['fees'])))
        same=[f for f in rows['fee_schedules'] if f['fee_schedule_id']==fee_row['fee_schedule_id']]
        _require(not same or same==[fee_row],'FEE_ID_CONFLICT')
        report.update(status='PASS',reason_codes=['SPOT_EXIT_GATES_PASS'],gross_liquidation_value_usd=gross,net_liquidation_value_usd=gross-fees,unrealized_net_pnl_usd=gross-fees-cost-buy_fees,expected_cost_usd=expected,worst_case_cost_usd=worst)
    except Gate as exc:report.update(status=exc.status,reason_codes=[exc.reason])
    except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError):report.update(status='UNVERIFIABLE',reason_codes=['INVALID_CRITICAL_EXIT_INPUT'])
    passing=report['status']=='PASS'
    if passing:
        # Decision snapshot must be byte-identical in future execution history.
        original=[r for r in frozen.selection.records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==obj['quote_snapshot_id']]
        overlap=[r for r in execution.selection.records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==obj['quote_snapshot_id']]
        if len(original)!=1 or overlap!=original:raise ExitError('exit decision quote changed in execution inputs')
        if any(r['raw']['supersedes_event_id'] is not None for r in execution.selection.records):raise ExitError('corrected execution history unsupported')
        if fee_row not in rows['fee_schedules']:rows['fee_schedules'].append(fee_row)
    report_json=canonical_json(report)
    rows['verifications'].append(dict(verification_id=vid,signal_id=None,position_id=pid,purpose='EXIT',evaluated_at=at,status=report['status'],entry_quote_snapshot_id=None,exit_quote_snapshot_id=obj['quote_snapshot_id'] if passing else None,liquidity_snapshot_id=obj['quote_snapshot_id'] if passing else None,fee_schedule_id=obj['fees']['fee_schedule_id'] if passing else None,fee_model_version='spot-explicit-taker-v1',risk_model_version=version,expected_cost_usd=report['expected_cost_usd'],worst_case_cost_usd=report['worst_case_cost_usd'],executable_notional_usd=report['gross_liquidation_value_usd'],reason_codes=report['reason_codes'],assumptions=dict(scope='OFFLINE_EXPLICIT_EXIT_NOT_STRATEGY',report_json=report_json,report_sha256=sha256(report_json.encode()).hexdigest(),evidence_json=raw,input=reference)))
    proceed=passing and (strategy_json is None or json.loads(strategy_json)['want_exit'])
    decision_reasons=report['reason_codes'] if strategy_json is None else json.loads(strategy_json)['reasons']+report['reason_codes']
    did=deterministic_id('decision',dict(verification_id=vid,action='EXIT' if proceed else 'WAIT',policy_version=version))
    rows['decisions'].append(dict(decision_id=did,signal_id=None,verification_id=vid,position_id=pid,decided_at=at,action='EXIT' if proceed else 'WAIT',trigger='EXIT_RULE',notional_usd=report['gross_liquidation_value_usd'] or Decimal(0),margin_usd=Decimal(0),committed_capital_usd=cost,reserve_after_usd=cash,reduce_fraction=None,reason_codes=decision_reasons,policy_version=version))
    if not proceed:return canonical_verified_stream(rows)
    oid=deterministic_id('order',dict(decision_id=did,side='SELL',seq=0))
    rows['paper_orders'].append(dict(order_id=oid,decision_id=did,instrument_id=req['instrument_id'],side='SELL',order_type='MARKETABLE_LIMIT',limit_price=limit,requested_qty=qty,placed_at=at,latency_ms=config['latency_ms'],expires_at=expires,execution_model_version=version))
    def event(status,when):
        rows['order_events'].append(dict(order_event_id=deterministic_id('order_event',dict(order_id=oid,at=when,status=status)),order_id=oid,at=when,status=status,reason_codes=['PAPER_EXIT_ONLY','EXECUTION_MANIFEST:'+execution.manifest_sha256]))
    def ledger(label,when,entries):
        tx=deterministic_id('ledger_transaction',dict(order_id=oid,label=label))
        for seq,(account,currency,amount) in enumerate(entries):
            amount=amount.quantize(SCALE)
            if amount:rows['ledger_entries'].append(dict(entry_id=deterministic_id('ledger_entry',dict(transaction_id=tx,account=account,currency=currency,seq=seq)),transaction_id=tx,posted_at=when,account=account,currency=currency,amount=amount,source_ref='paper-order:'+str(oid)+':'+label))
    event('OPEN',at);remaining=qty;remaining_cost=cost;last=None;last_available=None
    exec_ref=dict(publication_key=execution.publication_key,manifest_sha256=execution.manifest_sha256,input_sha256=execution.selection.input_sha256)
    for record in execution.selection.records:
        if not remaining:break
        n=record['normalized']
        if record['table']!='market_snapshots' or n['instrument_id']!=req['instrument_id']:continue
        when=_time(record['effective_available_at']);available=_time(n['available_at'])
        if not ready<available<=when<=expires or (last is not None and (when<=last or available<=last_available)):continue
        try:
            depth=_book(execution,n['snapshot_id'],req,when,p['quote_max_age_ms']);_live_evidence(obj,req,p,when)
        except (Gate,ValueError,TypeError,KeyError,ArithmeticError):continue
        bound=max(limit,depth['bids'][0][0]*(1-band));left=remaining;amount=Decimal(0);levels=[]
        for price,size in depth['bids']:
            if price<bound:break
            take=min(left,(size*cap).quantize(SCALE,rounding=ROUND_DOWN))
            if take>0:levels.append(dict(price=price,qty=take));left-=take;amount+=price*take
            if not left:break
        sold=remaining-left
        if not sold:continue
        proceeds=(amount*_number(obj['fx']['usd_per_quote'])).quantize(SCALE);fee=(proceeds*_number(obj['fees']['taker_bps'])/10000).quantize(SCALE)
        removed=remaining_cost if left==0 else (remaining_cost*sold/remaining).quantize(SCALE)
        fid=deterministic_id('fill',dict(order_id=oid,quote_snapshot_id=n['snapshot_id']))
        rows['paper_fills'].append(dict(fill_id=fid,order_id=oid,quote_snapshot_id=n['snapshot_id'],filled_at=when,qty=sold,vwap_price=(amount/sold).quantize(SCALE),levels_consumed=dict(levels=levels,execution_input=exec_ref,usd_per_quote=obj['fx']['usd_per_quote'],removed_cost_usd=removed),fee_usd=fee,fee_schedule_id=obj['fees']['fee_schedule_id']))
        ledger('FILL:'+str(fid),when,[('cash:USD','USD',proceeds-fee),('inventory_cost:'+asset,'USD',-removed),('income:realized','USD',-(proceeds-removed)),('expense:fees','USD',fee),('inventory:'+asset,asset,-sold),('inventory:clearing',asset,sold)])
        remaining=left;remaining_cost-=removed;last=when;last_available=available;event('FILLED' if not remaining else 'PARTIAL',when)
    if remaining:event('NO_FILL' if remaining==qty else 'EXPIRED',expires)
    return canonical_verified_stream(rows)


def summarize_exit(stream):
    """Realized net P&L allocates opening fee only to actually sold quantity."""
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        rows=json.loads(stream);b=_balances(rows);v=next(x for x in rows['verifications'] if x['purpose']=='ENTRY')
        asset=json.loads(v['assumptions']['evidence_json'])['request']['base_asset']
        orders={o['order_id']:o['side'] for o in rows['paper_orders']}
        buys=[f for f in rows['paper_fills'] if orders[f['order_id']]=='BUY'];sells=[f for f in rows['paper_fills'] if orders[f['order_id']]=='SELL']
        bought=sum((Decimal(f['qty']) for f in buys),Decimal(0));sold=sum((Decimal(f['qty']) for f in sells),Decimal(0))
        entry_fees=sum((Decimal(f['fee_usd']) for f in buys),Decimal(0));exit_fees=sum((Decimal(f['fee_usd']) for f in sells),Decimal(0))
        allocated=(entry_fees*sold/bought).quantize(SCALE) if bought else Decimal(0)
        return json.loads(canonical_json(dict(sold_qty=sold,remaining_qty=b.get(('inventory:'+asset,asset),Decimal(0)),remaining_cost_usd=b.get(('inventory_cost:'+asset,'USD'),Decimal(0)),realized_gross_pnl_usd=-b.get(('income:realized','USD'),Decimal(0)),allocated_entry_fee_usd=allocated,exit_fee_usd=exit_fees,realized_net_pnl_usd=-b.get(('income:realized','USD'),Decimal(0))-allocated-exit_fees,cash_usd=b.get(('cash:USD','USD'),Decimal(0)))))
