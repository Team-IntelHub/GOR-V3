import importlib.util,json,unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal,localcontext
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.verification.persistence import canonical_verified_stream
from gor.paper.exit import ExitError,summarize_exit
from tests.test_paper_entry import simulate,EXEC
from tests.test_residual_exit import inputs,run
from tests.test_paper_exit import view
from tests.m1_05_fixtures import CUT

POLICY=dict(version='paper-exit-rules-0.1.0',time_stop_seconds=3600,max_loss_pct='0.02',min_edge='0',evidence_max_age_ms=120000)

def base():return canonical_verified_stream(simulate())
def signals(stream,args,**changes):
 obj=args[0];rows=json.loads(stream);entry=next(v for v in rows['verifications'] if v['purpose']=='ENTRY');req=json.loads(entry['assumptions']['evidence_json'])['request']
 result=dict(contract='gor-exit-signals-v1',evaluated_at=obj['evaluated_at'],position_id=rows['positions'][0]['position_id'],instrument_id=req['instrument_id'],edge_value='1',event_risk_block=False,feed_reliable=obj['health']['feed_healthy'],**{k:obj['health'][k] for k in ['available_at','valid_until','source_ref','source_sha256']});result.update(changes);return canonical_json(result)
def evaluate(stream=None,args=None,**kw):
 from gor.paper.strategy import evaluate_exit_rules
 stream=stream or base();args=args or inputs();raw=signals(stream,args,**kw)
 return json.loads(evaluate_exit_rules(stream,args[1],evidence_json=canonical_json(args[0]),signals_json=raw,expected_signals_sha256=sha256(raw.encode()).hexdigest(),policy=POLICY))
def build(stream=None,args=None,**kw):
 from gor.paper.strategy import build_strategy_exit_stream
 stream=stream or base();args=args or inputs();raw=signals(stream,args,**kw);ev=canonical_json(args[0])
 return build_strategy_exit_stream(stream,args[1],args[2],evidence_json=ev,expected_evidence_sha256=sha256(ev.encode()).hexdigest(),signals_json=raw,expected_signals_sha256=sha256(raw.encode()).hexdigest(),policy=POLICY,execution_config=EXEC)
def report(stream=None,args=None):
 from gor.paper.portfolio import portfolio_report
 stream=stream or base();args=args or inputs()
 return json.loads(portfolio_report(stream,args[1],evidence_json=canonical_json(args[0])))

class StrategyTests(unittest.TestCase):
 def test_no_trigger_waits_without_trade(self):
  s=build();rows=json.loads(s);v=max(rows['verifications'],key=lambda x:x['evaluated_at']);d=max(rows['decisions'],key=lambda x:x['decided_at'])
  self.assertEqual(d['action'],'WAIT');self.assertIn('NO_EXIT_TRIGGER',d['reason_codes']);self.assertEqual(rows['paper_orders'],json.loads(base())['paper_orders']);self.assertEqual(rows['ledger_entries'],json.loads(base())['ledger_entries']);self.assertEqual(v['status'],'PASS')
 def test_time_stop_uses_first_actual_buy_fill(self):
  self.assertNotIn('TIME_STOP',evaluate(args=inputs(seconds=3600))['reasons'])
  self.assertIn('TIME_STOP',evaluate(args=inputs(seconds=3601))['reasons'])
 def test_edge_equal_threshold_exits(self):self.assertIn('EDGE_GONE',evaluate(edge_value='0')['reasons'])
 def test_negative_edge_exits(self):self.assertIn('EDGE_GONE',evaluate(edge_value='-0.1')['reasons'])
 def test_event_risk_exits(self):self.assertIn('EVENT_RISK_BLOCK',evaluate(event_risk_block=True)['reasons'])
 def test_unreliable_feed_requests_exit_but_verifier_blocks(self):
  args=inputs();args[0]['health']['feed_healthy']=False;s=build(args=args);v=max(json.loads(s)['verifications'],key=lambda x:x['evaluated_at']);self.assertEqual(len(json.loads(s)['paper_orders']),1);self.assertEqual(json.loads(v['assumptions']['mark_json'])['position_state'],'EXIT_BLOCKED');self.assertIn('FEED_UNRELIABLE',json.loads(v['assumptions']['strategy_json'])['reasons'])
 def test_loss_includes_paid_entry_and_estimated_exit_fees(self):self.assertIn('LOSS_LIMIT',evaluate(args=inputs(bid='98.3'))['reasons'])
 def test_future_signals_refused(self):
  with self.assertRaises(ExitError):evaluate(available_at=(CUT+timedelta(seconds=3)).isoformat())
 def test_expired_signals_refused(self):
  with self.assertRaises(ExitError):evaluate(valid_until=(CUT+timedelta(seconds=2)).isoformat())
 def test_wrong_position_refused(self):
  with self.assertRaises(ExitError):evaluate(position_id='00000000-0000-0000-0000-000000000000')
 def test_contradictory_feed_state_refused(self):
  with self.assertRaises(ExitError):evaluate(feed_reliable=False)
 def test_missing_signal_never_treated_as_healthy(self):
  with self.assertRaises(ExitError):evaluate(edge_value=None)
 def test_policy_changes_identity_even_if_same_trigger(self):
  from gor.paper.strategy import evaluate_exit_rules
  a=inputs();raw=signals(base(),a,event_risk_block=True);kw=dict(evidence_json=canonical_json(a[0]),signals_json=raw,expected_signals_sha256=sha256(raw.encode()).hexdigest());p=dict(POLICY,time_stop_seconds=7200)
  self.assertNotEqual(evaluate_exit_rules(base(),a[1],policy=POLICY,**kw),evaluate_exit_rules(base(),a[1],policy=p,**kw))
 def test_wait_then_exit_retains_wait_and_closes(self):
  first=build();second=build(first,inputs(2,3,fill_size='20'),edge_value='0');self.assertEqual(summarize_exit(second)['remaining_qty'],'0.000000000000');self.assertEqual(len(json.loads(second)['decisions']),3)
 def test_future_execution_outcome_does_not_change_rule_or_decision(self):
  a=json.loads(build(args=inputs(fill_size='20'),edge_value='0'));b=json.loads(build(args=inputs(fill=False),edge_value='0'))
  self.assertEqual(a['decisions'],b['decisions']);self.assertEqual(a['verifications'],b['verifications'])
 def test_stale_mark_cannot_trigger_price_loss(self):
  first=run();obj,_,es=inputs(2,200,bid='80');a=(obj,view([],CUT+timedelta(seconds=200),'empty'),es);r=evaluate(first,a)
  self.assertNotIn('LOSS_LIMIT',r['reasons']);self.assertIn('LOSS_MARK_UNAVAILABLE',r['unknowns'])
 def test_invalid_policy_is_refused(self):
  from gor.paper.strategy import evaluate_exit_rules
  a=inputs();raw=signals(base(),a)
  with self.assertRaises(ExitError):evaluate_exit_rules(base(),a[1],evidence_json=canonical_json(a[0]),signals_json=raw,expected_signals_sha256=sha256(raw.encode()).hexdigest(),policy=dict(POLICY,max_loss_pct='1.1'))

class PortfolioTests(unittest.TestCase):
 def test_open_nav_and_pnl_reconcile_without_double_fees(self):
  p=report();self.assertEqual(p['nav_usd'],'1001.699800000000');self.assertEqual(p['pnl_usd'],'1.699800000000');self.assertEqual(p['liquidation_pnl_usd'],'1.597800000000');self.assertEqual(p['fees_paid_usd'],'0.100200000000');self.assertEqual(p['cash_benchmark']['excess_pnl_usd'],p['pnl_usd'])
 def test_partial_residual_pnl_reconciles(self):
  p=report(run(),inputs(2,63,bid='103'));self.assertEqual(p['nav_usd'],'1002.298960000000');self.assertEqual(p['liquidation_pnl_usd'],'2.237160000000')
 def test_closed_nav_equals_cash_and_realized_result(self):
  s=run(run(),inputs(2,63,bid='103',fill_size='20'));p=report(s,inputs(3,64));self.assertEqual(p['nav_usd'],'1002.297100000000');self.assertEqual(p['pnl_usd'],p['realized_net_pnl_usd']);self.assertEqual(p['estimated_exit_fee_usd'],'0.000000000000')
 def test_unknown_inventory_value_is_not_zero_nav(self):
  obj,_,es=inputs();p=report(args=(obj,view([],CUT+timedelta(seconds=2),'empty'),es));self.assertIsNone(p['nav_usd']);self.assertIsNone(p['pnl_usd']);self.assertEqual(p['cash_usd'],'899.699800000000')
 def test_stale_nav_explicitly_flagged(self):
  first=run();obj,_,es=inputs(2,200);p=report(first,(obj,view([],CUT+timedelta(seconds=200),'empty'),es));self.assertIn('STALE_MARK',p['flags'])
 def test_unknown_fees_do_not_erase_gross_nav(self):
  a=inputs();a[0]['fees']=None;p=report(args=a);self.assertEqual(p['nav_usd'],'1001.699800000000');self.assertIsNone(p['liquidation_nav_usd'])
 def test_future_stream_state_refused(self):
  with self.assertRaises(ExitError):report(run(),inputs(2,2))
 def test_unbalanced_ledger_refused(self):
  s=json.loads(base());s['ledger_entries'][0]['amount']='7.000000000000'
  with self.assertRaises(ExitError):report(canonical_verified_stream(s))
 def test_hold_benchmark_explicitly_unavailable_without_independent_inputs(self):
  self.assertEqual(report()['btc_hold_benchmark']['status'],'N/A');self.assertEqual(report()['parking_benchmark']['status'],'N/A')
 def test_retained_blocked_state_and_haircut_survive_portfolio_report(self):
  a=inputs();a[0]['health']['feed_healthy']=False;s=build(args=a);p=report(s,a)
  self.assertEqual(p['mark']['position_state'],'EXIT_BLOCKED');self.assertEqual(p['inventory_value_usd'],'101.490000000000')
 def test_no_trigger_report_preserves_open_state(self):
  a=inputs();p=report(build(args=a),a);self.assertEqual(p['mark']['position_state'],'OPEN')
 def test_ambient_precision_does_not_change_result(self):
  wanted=report()
  with localcontext() as ctx:ctx.prec=7;self.assertEqual(report(),wanted)

if __name__=='__main__':unittest.main(verbosity=2)
