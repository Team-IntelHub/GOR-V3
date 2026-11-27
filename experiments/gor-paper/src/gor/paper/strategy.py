"""Pinned, caller-driven exit rules for one settled paper position."""
import json
from hashlib import sha256
from decimal import Decimal,localcontext,ROUND_HALF_EVEN
from gor.core.canonical import canonical_json,SCALE
from gor.paper.exit import ExitError,_build
from gor.paper.residual import mark_position
from gor.verification.persistence import canonical_verified_stream
from gor.verification.spot import _time,_provenance,_shape,PROVENANCE,Gate

POLICY_FIELDS={'version','time_stop_seconds','max_loss_pct','min_edge','evidence_max_age_ms'}
SIGNAL_FIELDS=set(PROVENANCE)|{'contract','evaluated_at','position_id','instrument_id','edge_value','event_risk_block','feed_reliable'}

def _decimal(value):
    if not isinstance(value,str):raise ExitError('decimal string required')
    n=Decimal(value)
    if not n.is_finite() or abs(n)>Decimal('1e18') or n!=n.quantize(SCALE):raise ExitError('invalid bounded decimal')
    return n

def validate_policy(policy):
    if not isinstance(policy,dict) or set(policy)!=POLICY_FIELDS or policy['version']!='paper-exit-rules-0.1.0':raise ExitError('exact exit rules required')
    if type(policy['time_stop_seconds']) is not int or not 1<=policy['time_stop_seconds']<=31536000:raise ExitError('invalid time stop')
    if type(policy['evidence_max_age_ms']) is not int or not 1<=policy['evidence_max_age_ms']<=86400000:raise ExitError('invalid evidence age')
    if not 0<_decimal(policy['max_loss_pct'])<1:raise ExitError('invalid loss limit')
    _decimal(policy['min_edge'])


def evaluate_exit_rules(stream,frozen,*,evidence_json,signals_json,expected_signals_sha256,policy):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        try:
            validate_policy(policy)
            if not isinstance(signals_json,str) or len(signals_json.encode())>1048576 or sha256(signals_json.encode()).hexdigest()!=expected_signals_sha256:raise ExitError('signals hash mismatch')
            obj=json.loads(signals_json);evidence=json.loads(evidence_json);rows=json.loads(stream)
            if canonical_json(obj)!=signals_json or canonical_json(evidence)!=evidence_json or canonical_verified_stream(rows)!=stream:raise ExitError('canonical inputs required')
            _shape(obj,SIGNAL_FIELDS,'EXIT_SIGNALS')
            if obj['contract']!='gor-exit-signals-v1' or len(rows['positions'])!=1:raise ExitError('single position exit signals required')
            at=_time(evidence['evaluated_at'])
            if _time(obj['evaluated_at'])!=at:raise ExitError('signals cutoff mismatch')
            _provenance(obj,at,policy['evidence_max_age_ms'])
            entry=next(v for v in rows['verifications'] if v['purpose']=='ENTRY');req=json.loads(entry['assumptions']['evidence_json'])['request']
            if obj['position_id']!=rows['positions'][0]['position_id'] or obj['instrument_id']!=req['instrument_id']:raise ExitError('signal scope mismatch')
            if type(obj['event_risk_block']) is not bool or type(obj['feed_reliable']) is not bool or obj['feed_reliable'] is not evidence['health']['feed_healthy']:raise ExitError('invalid or contradictory risk flags')
            edge=_decimal(obj['edge_value']);mark=json.loads(mark_position(stream,frozen,evidence_json=evidence_json,exit_blocked=False))
            if Decimal(mark['qty'])<=0:raise ExitError('open filled holding required')
            if any(_time(x['at'])>at for x in rows['order_events']) or any(_time(x['evaluated_at'])>at for x in rows['verifications']):raise ExitError('future state at rule evaluation')
            buy_ids={o['order_id'] for o in rows['paper_orders'] if o['side']=='BUY'}
            opened=min(_time(f['filled_at']) for f in rows['paper_fills'] if f['order_id'] in buy_ids)
            reasons=[];unknowns=[]
            if obj['event_risk_block']:reasons.append('EVENT_RISK_BLOCK')
            if not obj['feed_reliable']:reasons.append('FEED_UNRELIABLE')
            basis=Decimal(mark['cost_usd'])+Decimal(mark['remaining_entry_fee_usd'])
            if 'FRESH_MARK' in mark['flags'] and mark['unrealized_net_pnl_usd'] is not None and basis>0:
                if Decimal(mark['unrealized_net_pnl_usd'])<=-basis*_decimal(policy['max_loss_pct']):reasons.append('LOSS_LIMIT')
            else:unknowns.append('LOSS_MARK_UNAVAILABLE')
            if (at-opened).total_seconds()>=policy['time_stop_seconds']:reasons.append('TIME_STOP')
            if edge<=_decimal(policy['min_edge']):reasons.append('EDGE_GONE')
            return canonical_json(dict(contract='gor-exit-rule-result-v1',evaluated_at=at,position_id=obj['position_id'],want_exit=bool(reasons),reasons=reasons or ['NO_EXIT_TRIGGER'],unknowns=unknowns,opened_at=opened,policy=policy,policy_sha256=sha256(canonical_json(policy).encode()).hexdigest(),signals_json=signals_json,signals_sha256=expected_signals_sha256,mark_json=canonical_json(mark)))
        except ExitError:raise
        except (KeyError,ValueError,TypeError,AttributeError,ArithmeticError,Gate) as exc:raise ExitError('invalid exit rule inputs') from exc


def build_strategy_exit_stream(stream,decision_inputs,execution_inputs,*,evidence_json,expected_evidence_sha256,signals_json,expected_signals_sha256,policy,execution_config):
    with localcontext() as ctx:
        ctx.prec=60;ctx.rounding=ROUND_HALF_EVEN
        if sha256(evidence_json.encode()).hexdigest()!=expected_evidence_sha256:raise ExitError('attempt evidence mismatch')
        strategy=evaluate_exit_rules(stream,decision_inputs,evidence_json=evidence_json,signals_json=signals_json,expected_signals_sha256=expected_signals_sha256,policy=policy)
        result=_build(stream,decision_inputs,execution_inputs,json.loads(evidence_json),evidence_json,expected_evidence_sha256,execution_config,residual=True,strategy_json=strategy)
        before={v['verification_id'] for v in json.loads(stream)['verifications']};rows=json.loads(result)
        v=next(v for v in rows['verifications'] if v['verification_id'] not in before);want=json.loads(strategy)['want_exit']
        mark=json.loads(mark_position(stream,decision_inputs,evidence_json=evidence_json,exit_blocked=want and v['status']!='PASS'))
        if not want:mark['position_state']='OPEN'
        raw=canonical_json(mark);v['assumptions'].update(mark_json=raw,mark_sha256=sha256(raw.encode()).hexdigest(),strategy_json=strategy,strategy_sha256=sha256(strategy.encode()).hexdigest(),scope='OFFLINE_PINNED_STRATEGY_EXIT')
        return canonical_verified_stream(rows)
