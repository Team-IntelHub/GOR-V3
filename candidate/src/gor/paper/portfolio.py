"""Read-only single-position NAV; paid fees and hypothetical closing fees separate."""
import json
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from hashlib import sha256
from gor.core.canonical import canonical_json,SCALE
from gor.paper.exit import ExitError,_balances,summarize_exit
from gor.paper.residual import mark_position
from gor.verification.persistence import canonical_verified_stream
from gor.verification.spot import _time,Gate


def portfolio_report(stream,frozen,*,evidence_json):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            rows=json.loads(stream);at=_time(json.loads(evidence_json)['evaluated_at'])
            if canonical_verified_stream(rows)!=stream or len(rows['positions'])!=1:raise ExitError('single canonical portfolio required')
            if any(_time(x['at'])>at for x in rows['order_events']) or any(_time(x['evaluated_at'])>at for x in rows['verifications']):raise ExitError('future portfolio state')
            totals={}
            for x in rows['ledger_entries']:
                n=Decimal(x['amount'])
                if not n.is_finite():raise ExitError('nonfinite ledger')
                key=(x['transaction_id'],x['currency']);totals[key]=totals.get(key,Decimal(0))+n
            if any(totals.values()):raise ExitError('unbalanced ledger')
            b=_balances(rows);cash=b.get(('cash:USD','USD'),Decimal(0));reserve=b.get(('reserve:USD','USD'),Decimal(0));capital=-b.get(('equity:virtual-capital','USD'),Decimal(0));fees=b.get(('expense:fees','USD'),Decimal(0));gross_realized=-b.get(('income:realized','USD'),Decimal(0))
            flows=[x for x in rows['ledger_entries'] if x['account']=='equity:virtual-capital']
            if len(flows)!=1 or capital<=0 or min(cash,reserve,fees)<0:raise ExitError('one positive opening capital flow required')
            exits=[v for v in rows['verifications'] if v['purpose']=='EXIT'];state='OPEN'
            if exits:
                latest=max(exits,key=lambda v:(_time(v['evaluated_at']),v['verification_id']))
                raw=latest['assumptions'].get('mark_json')
                if raw is not None:
                    retained=json.loads(raw)
                    if sha256(raw.encode()).hexdigest()!=latest['assumptions'].get('mark_sha256') or retained['position_id']!=rows['positions'][0]['position_id'] or _time(retained['valuation_at'])!=_time(latest['evaluated_at']):raise ExitError('invalid retained position state')
                    state=retained['position_state']
                    if state not in ('OPEN','EXIT_PENDING','EXIT_BLOCKED','CLOSED'):raise ExitError('unknown retained state')
                else:state='EXIT_PENDING' if latest['status']=='PASS' else 'EXIT_BLOCKED'
            mark=json.loads(mark_position(stream,frozen,evidence_json=evidence_json,exit_blocked=state=='EXIT_BLOCKED'))
            if Decimal(mark['qty'])>0:
                if state=='CLOSED':raise ExitError('closed state with inventory')
                mark['position_state']=state
            summary=summarize_exit(stream);cost=Decimal(mark['cost_usd']);value=Decimal(mark['gross_value_usd']) if mark['gross_value_usd'] is not None else None;netvalue=Decimal(mark['net_value_usd']) if mark['net_value_usd'] is not None else None
            nav=cash+reserve+value if value is not None else None;liq=cash+reserve+netvalue if netvalue is not None else None;pnl=nav-capital if nav is not None else None;unrealized=value-cost if value is not None else None
            if pnl is not None and pnl!=gross_realized+unrealized-fees:raise ExitError('NAV does not reconcile to ledger PnL')
            if liq is not None and liq-capital!=Decimal(summary['realized_net_pnl_usd'])+Decimal(mark['unrealized_net_pnl_usd']):raise ExitError('liquidation PnL fee allocation mismatch')
            return canonical_json(dict(contract='gor-single-position-portfolio-v1',valuation_at=at,stream_sha256=sha256(stream.encode()).hexdigest(),mark=mark,flags=mark['flags'],capital_flows_usd=capital,cash_usd=cash,reserve_usd=reserve,inventory_cost_usd=cost,inventory_value_usd=value,nav_usd=nav,pnl_usd=pnl,return_pct=(pnl/capital).quantize(SCALE) if pnl is not None else None,realized_gross_pnl_usd=gross_realized,realized_net_pnl_usd=Decimal(summary['realized_net_pnl_usd']),unrealized_gross_pnl_usd=unrealized,fees_paid_usd=fees,estimated_exit_fee_usd=value-netvalue if netvalue is not None else None,liquidation_nav_usd=liq,liquidation_pnl_usd=liq-capital if liq is not None else None,cash_benchmark=dict(status='AVAILABLE',start_at=flows[0]['posted_at'],end_at=at,capital_flows_usd=capital,nav_usd=capital,pnl_usd=Decimal(0),excess_pnl_usd=pnl),btc_hold_benchmark=dict(status='N/A',reason='INDEPENDENT_PINNED_BTC_HOLD_INPUTS_MISSING'),parking_benchmark=dict(status='N/A',reason='REALIZABLE_LENDING_AND_COST_INPUTS_MISSING')))
        except ExitError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:raise ExitError('invalid portfolio inputs') from exc
