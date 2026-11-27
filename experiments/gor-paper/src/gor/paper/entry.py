"""One isolated long-spot paper entry; no exits, valuation or live execution."""
from datetime import timedelta
from decimal import Decimal,localcontext,ROUND_DOWN,ROUND_HALF_EVEN
from hashlib import sha256
import json
from gor.core.canonical import canonical_json,SCALE
from gor.core.ids import deterministic_id
from gor.verification.persistence import canonical_verified_stream
from gor.verification.spot import _book,_number,_time,_provenance,Gate

VERSION='isolated-paper-entry-0.1.0'
class PaperError(ValueError):pass


def build_paper_stream(verified_stream,execution_inputs,*,verified_inputs,execution_config,initial_cash_usd):
    """Pure model; only storage.paper_run binds actual context/persisted inputs."""
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:return _build(verified_stream,execution_inputs,verified_inputs,execution_config,initial_cash_usd)
        except PaperError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:
            raise PaperError('invalid or unsupported paper input') from exc


def _build(stream,frozen,verified_inputs,config,initial):
    rows=json.loads(stream)
    if canonical_verified_stream(rows)!=stream or len(rows['verifications'])!=1:raise PaperError('one canonical verification required')
    v=rows['verifications'][0];a=v['assumptions'];report=json.loads(a['report_json']);obj=json.loads(a['evidence_json'])
    if sha256(a['report_json'].encode()).hexdigest()!=a['report_sha256'] or v['status']!='PASS' or report['status']!='PASS':raise PaperError('PASS verification required')
    if any(rows[t] for t in ('decisions','positions','paper_orders','order_events','paper_fills','ledger_entries','opportunity_audits')):raise PaperError('not an empty paper portfolio')
    req=obj['request'];p=obj['policy'];risk=obj['risk'];fee=obj['fees'];at=_time(v['evaluated_at'])
    cash=_number(initial,positive=True);capital=_number(report['capital_required_usd'],positive=True);qty=_number(report['qty'],positive=True)
    if _number(risk['cash_usd'])!=cash or any(_number(risk[k])!=0 for k in risk if k.endswith('_committed_usd')):raise PaperError('only fresh all-cash isolated portfolio supported')
    if _number(fee['gas_usd'])!=0 or _number(fee['withdrawal_usd'])!=0:raise PaperError('nonzero fixed execution costs not supported')
    if cash-capital<_number(p['min_cash_reserve_usd']) or capital>min(_number(p[k]) for k in ('max_strategy_usd','max_committed_usd','max_venue_usd','max_counterparty_usd','max_correlation_usd','max_loss_usd')):raise PaperError('capital limits exceeded')
    if config['fill_price_source']!='orderbook_only' or config['max_fills_per_order_per_snapshot']!=1:raise PaperError('unsupported fill model')
    if type(config['latency_ms']) is not int or not 0<=config['latency_ms']<=60000 or type(config['order_ttl_seconds']) is not int or not 0<config['order_ttl_seconds']<=86400:raise PaperError('invalid execution window')
    cap=_number(config['participation_cap'],positive=True);band=Decimal(str(config['slippage_band_bps']))/10000
    if cap!=_number(p['participation_cap']) or band!=_number(p['slippage_band_bps'])/10000:raise PaperError('execution policy mismatch')
    expires=at+timedelta(seconds=config['order_ttl_seconds']);ready=at+timedelta(milliseconds=config['latency_ms'])
    if _time(json.loads(frozen.selection.canonical_input)['as_of'])!=expires:raise PaperError('exact complete order window required')
    records=frozen.selection.records
    if any(r['raw']['supersedes_event_id'] is not None for r in records):raise PaperError('corrected execution histories unsupported')
    source=[r for r in records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==v['entry_quote_snapshot_id']]
    verified_source=[r for r in verified_inputs.selection.records if r['table']=='market_snapshots' and r['normalized']['snapshot_id']==v['entry_quote_snapshot_id']]
    if len(source)!=1 or len(verified_source)!=1 or source!=verified_source:raise PaperError('original entry snapshot missing or changed across frozen inputs')
    limit=(_number(verified_source[0]['normalized']['ask'],positive=True)*(1+band)).quantize(SCALE,rounding=ROUND_DOWN)
    did=deterministic_id('decision',dict(verification_id=v['verification_id'],decided_at=at,action='ENTER',policy_version=VERSION))
    pid=deterministic_id('position',dict(opened_by_decision_id=did));oid=deterministic_id('order',dict(decision_id=did,side='BUY',seq=0))
    rows['decisions']=[dict(decision_id=did,signal_id=v['signal_id'],verification_id=v['verification_id'],position_id=pid,decided_at=at,action='ENTER',trigger='SIGNAL',notional_usd=report['executable_notional_usd'],margin_usd=Decimal(0),committed_capital_usd=capital,reserve_after_usd=cash-capital,reduce_fraction=None,reason_codes=['VERIFIED_SINGLE_SPOT_ENTRY'],policy_version=VERSION)]
    rows['positions']=[dict(position_id=pid,opened_by_decision_id=did,instrument_id=req['instrument_id'],module='spot')]
    rows['paper_orders']=[dict(order_id=oid,decision_id=did,instrument_id=req['instrument_id'],side='BUY',order_type='MARKETABLE_LIMIT',limit_price=limit,requested_qty=qty,placed_at=at,latency_ms=config['latency_ms'],expires_at=expires,execution_model_version=VERSION)]
    rows['signal_transitions'].append(dict(transition_id=deterministic_id('signal_transition',dict(signal_id=v['signal_id'],state='ACTED',at=at)),signal_id=v['signal_id'],at=at,from_state='VERIFIED',to_state='ACTED',reason_codes=['PAPER_ORDER_PLACED']))
    def event(status,time,reasons):
        rows['order_events'].append(dict(order_event_id=deterministic_id('order_event',dict(order_id=oid,at=time,status=status)),order_id=oid,at=time,status=status,reason_codes=reasons))
    def ledger(label,time,entries):
        tx=deterministic_id('ledger_transaction',dict(order_id=oid,label=label))
        for seq,(account,currency,amount) in enumerate(entries):
            amount=amount.quantize(SCALE)
            if amount:
                rows['ledger_entries'].append(dict(entry_id=deterministic_id('ledger_entry',dict(transaction_id=tx,account=account,currency=currency,seq=seq)),transaction_id=tx,posted_at=time,account=account,currency=currency,amount=amount,source_ref='paper-order:'+str(oid)+':'+label))
    ledger('OPENING_VIRTUAL_CAPITAL',at,[('cash:USD','USD',cash),('equity:virtual-capital','USD',-cash)])
    ledger('RESERVE',at,[('cash:USD','USD',-capital),('reserve:USD','USD',capital)])
    event('OPEN',at,['PAPER_ONLY']);remaining=qty;reserved=capital;last_fill=None;last_snapshot=None
    reference=dict(publication_key=frozen.publication_key,manifest_sha256=frozen.manifest_sha256,input_sha256=frozen.selection.input_sha256)
    # Records arrive in the frozen selector's deterministic availability order.
    for record in records:
        n=record['normalized']
        if remaining==0:break
        if record['table']!='market_snapshots' or n['instrument_id']!=req['instrument_id']:continue
        when=_time(record['effective_available_at']);available=_time(n['available_at'])
        if not ready<available<=when<=expires or (last_fill is not None and (when<=last_fill or available<=last_snapshot)):continue
        try:
            depth=_book(frozen,n['snapshot_id'],req,when,p['quote_max_age_ms'])
            for item in (fee,obj['fx'],obj['availability'],risk):_provenance(item,when,p['evidence_max_age_ms'])
            if when<_time(fee['effective_from']) or (fee['effective_to'] is not None and when>=_time(fee['effective_to'])):continue
        except (Gate,ValueError,TypeError,KeyError,ArithmeticError):continue
        bound=min(limit,depth['asks'][0][0]*(1+band));left=remaining;quote_amount=Decimal(0);levels=[]
        for price,size in depth['asks']:
            if price>bound:break
            take=min(left,(size*cap).quantize(SCALE,rounding=ROUND_DOWN))
            if take>0:levels.append(dict(price=price,qty=take));left-=take;quote_amount+=take*price
            if left==0:break
        executed=remaining-left
        if executed<=0:continue
        conversion=_number(obj['fx']['usd_per_quote'],positive=True);principal=(quote_amount*conversion).quantize(SCALE);fees=(principal*_number(fee['taker_bps'])/10000).quantize(SCALE)
        if principal+fees>reserved:raise PaperError('fill exceeds reserved capital')
        fid=deterministic_id('fill',dict(order_id=oid,quote_snapshot_id=n['snapshot_id']))
        rows['paper_fills'].append(dict(fill_id=fid,order_id=oid,quote_snapshot_id=n['snapshot_id'],filled_at=when,qty=executed,vwap_price=(quote_amount/executed).quantize(SCALE),levels_consumed=dict(levels=levels,execution_input=reference,usd_per_quote=obj['fx']['usd_per_quote']),fee_usd=fees,fee_schedule_id=fee['fee_schedule_id']))
        asset=req['base_asset'];ledger('FILL:'+str(fid),when,[('reserve:USD','USD',-principal-fees),('inventory_cost:'+asset,'USD',principal),('expense:fees','USD',fees),('inventory:'+asset,asset,executed),('inventory:clearing',asset,-executed)])
        reserved-=principal+fees;remaining=left;last_fill=when;last_snapshot=available
        event('FILLED' if remaining==0 else 'PARTIAL',when,['PAPER_DEPTH_FILL','EXECUTION_MANIFEST:'+frozen.manifest_sha256])
    terminal=last_fill if remaining==0 else expires
    if remaining>0:event('NO_FILL' if remaining==qty else 'EXPIRED',terminal,['ORDER_WINDOW_COMPLETE','EXECUTION_MANIFEST:'+frozen.manifest_sha256])
    ledger('RELEASE_UNUSED_RESERVE',terminal,[('reserve:USD','USD',-reserved),('cash:USD','USD',reserved)])
    return canonical_verified_stream(rows)
