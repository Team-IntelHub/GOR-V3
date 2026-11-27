import json,unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal,localcontext
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.paper.exit import ExitError
from gor.paper.portfolio import portfolio_report
from tests.test_strategy_portfolio import base,build
from tests.test_residual_exit import inputs,run
from tests.test_paper_exit import view
from tests.verifier_fixtures import book,evidence,frozen
from tests.m1_05_fixtures import CUT

POLICY=dict(version='btc-reference-hold-0.1.0',quote_max_age_ms=120000,evidence_max_age_ms=120000,price_model='top_ask_then_bid',fee_model='explicit_taker',capital_flows='one_initial_usd')

def btc_evidence(args=None):
 e=evidence() if args is None else args[0];req=evidence()['request']
 return dict(contract='gor-btc-reference-inputs-v1',evaluated_at=e['evaluated_at'],request={k:req[k] for k in ['instrument_id','venue','symbol','instrument_type','base_asset','quote_ccy']},account_tier='test-tier',quote_snapshot_id=req['entry_snapshot_id'] if args is None else e['quote_snapshot_id'],fees=e['fees'],fx=e['fx'])
def start(obj=None,stream=None,iv=None):
 from gor.paper.performance import start_btc_hold
 raw=canonical_json(obj or btc_evidence())
 return start_btc_hold(stream or base(),iv or frozen(),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),policy=POLICY)
def mark(state=None,args=None,obj=None):
 from gor.paper.performance import mark_btc_hold
 state=state or start();args=args or inputs();raw=canonical_json(obj or btc_evidence(args))
 return mark_btc_hold(state,args[1],evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),expected_state_sha256=sha256(state.encode()).hexdigest(),policy=POLICY)
def pair(stream=None,args=None,state=None):
 args=args or inputs();stream=stream or base()
 return portfolio_report(stream,args[1],evidence_json=canonical_json(args[0])),mark(state,args)
def history(pairs):
 from gor.paper.performance import performance_history
 return json.loads(performance_history(pairs))

class BenchmarkTests(unittest.TestCase):
 def test_purchase_uses_full_same_capital_ask_and_entry_fee(self):
  s=json.loads(start());self.assertEqual(s['qty'],'9.990009990009');self.assertEqual(s['entry_fee_usd'],'0.999000999001');self.assertEqual(s['cash_usd'],'0.000000000099');self.assertEqual(s['capital_usd'],'1000.000000000000')
 def test_mark_uses_bid_and_keeps_paid_and_future_fees_separate(self):
  b=json.loads(mark());self.assertEqual(b['nav_usd'],'1018.981018981017');self.assertEqual(b['liquidation_nav_usd'],'1017.962037962036');self.assertEqual(b['status'],'AVAILABLE')
 def test_benchmark_does_not_depend_on_strategy_realized_exit(self):
  self.assertEqual(start(stream=run()),start(stream=base()))
 def test_non_btc_is_refused(self):
  o=btc_evidence();o['request']['base_asset']='ETH'
  with self.assertRaises(ExitError):start(o)
 def test_start_period_mismatch_refused(self):
  o=btc_evidence();o['evaluated_at']=(CUT+timedelta(seconds=1)).isoformat()
  with self.assertRaises(ExitError):start(o)
 def test_no_start_quote_is_na_not_cash_benchmark(self):
  s=json.loads(start(iv=view([],CUT,'none')));self.assertEqual(s['status'],'N/A');self.assertIsNone(s['qty'])
 def test_missing_start_fees_is_na(self):
  o=btc_evidence();o['fees']=None;self.assertEqual(json.loads(start(o))['status'],'N/A')
 def test_expired_fx_is_unavailable(self):
  a=inputs();o=btc_evidence(a);o['fx']['valid_until']=o['evaluated_at'];m=json.loads(mark(args=a,obj=o));self.assertIsNone(m['nav_usd']);self.assertEqual(m['status'],'UNAVAILABLE')
 def test_future_cutoff_refused(self):
  a=inputs();o=btc_evidence(a);o['evaluated_at']=(CUT+timedelta(seconds=1)).isoformat()
  with self.assertRaises(ExitError):mark(args=a,obj=o)
 def test_missing_point_quote_is_unknown_not_zero(self):
  o,_,es=inputs();a=(o,view([],CUT+timedelta(seconds=2),'none'),es);self.assertIsNone(json.loads(mark(args=a))['nav_usd'])
 def test_unknown_point_fees_leave_gross_nav_known(self):
  o=btc_evidence(inputs());o['fees']=None;m=json.loads(mark(obj=o));self.assertEqual(m['nav_usd'],'1018.981018981017');self.assertIsNone(m['liquidation_nav_usd'])
 def test_changed_benchmark_instrument_refused(self):
  o=btc_evidence(inputs());o['request']['instrument_id']='00000000-0000-0000-0000-000000000000'
  with self.assertRaises(ExitError):mark(obj=o)
 def test_policy_change_cannot_reuse_start_state(self):
  from gor.paper.performance import mark_btc_hold
  s=start();a=inputs();raw=canonical_json(btc_evidence(a))
  with self.assertRaises(ExitError):mark_btc_hold(s,a[1],evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),expected_state_sha256=sha256(s.encode()).hexdigest(),policy=dict(POLICY,quote_max_age_ms=1000))
 def test_additional_capital_flow_refused(self):
  from gor.verification.persistence import canonical_verified_stream
  s=json.loads(base());s['ledger_entries'].append(dict(s['ledger_entries'][0],entry_id='00000000-0000-0000-0000-000000000000',account='equity:virtual-capital',amount='-1.000000000000'))
  with self.assertRaises(ExitError):start(stream=canonical_verified_stream(s))
 def test_ambient_precision_does_not_change_benchmark(self):
  s=start();b=mark(s)
  with localcontext() as c:c.prec=7;self.assertEqual(start(),s);self.assertEqual(mark(s),b)

class HistoryTests(unittest.TestCase):
 def test_excess_uses_same_capital_and_period(self):
  h=history([pair()]);self.assertEqual(h['points'][0]['excess_pnl_usd'],'-17.281218981017');self.assertEqual(h['start_at'],json.loads(start())['start_at']);self.assertEqual(h['capital_usd'],'1000.000000000000')
 def test_drawdown_is_from_prior_peak_not_initial_cash(self):
  # Strategy NAV:1001.6998 ->989.6998 ->1004.6998. Independent arithmetic oracle.
  h=history([pair(args=inputs(1,2,bid='102')),pair(args=inputs(2,3,bid='90')),pair(args=inputs(3,4,bid='105'))]);d=h['strategy_drawdown'];self.assertEqual(d['coverage'],'SAMPLED_COMPLETE');self.assertEqual(d['max_drawdown_usd'],'12.000000000000');self.assertEqual(d['max_drawdown_pct'],'0.011979637013');self.assertEqual(d['percentage_trough_at'],(CUT+timedelta(seconds=3)).isoformat(timespec='microseconds').replace('+00:00','Z'))
 def test_baseline_captures_initial_loss(self):
  h=history([pair(args=inputs(bid='99'))]);self.assertEqual(h['strategy_drawdown']['max_drawdown_usd'],'1.300200000000')
 def test_duplicate_or_reversed_times_refused(self):
  p=pair()
  for ps in [[p,p],[pair(args=inputs(2,3)),p]]:
   with self.assertRaises(ExitError):history(ps)
 def test_different_capital_or_period_refused(self):
  p,b=pair();b=json.loads(b);b['capital_usd']='999.000000000000'
  with self.assertRaises(ExitError):history([(p,canonical_json(b))])
 def test_unknown_point_prevents_complete_drawdown_claim(self):
  o,_,es=inputs(2,3);a=(o,view([],CUT+timedelta(seconds=3),'none'),es);h=history([pair(),pair(args=a)]);self.assertEqual(h['strategy_drawdown']['coverage'],'PARTIAL');self.assertIsNone(h['strategy_drawdown']['max_drawdown_pct']);self.assertIsNone(h['points'][-1]['excess_pnl_usd'])
 def test_stale_strategy_value_is_not_complete_coverage(self):
  s=run();o,_,es=inputs(2,200);a=(o,view([],CUT+timedelta(seconds=200),'none'),es);h=history([pair(s,a)]);self.assertIsNone(h['strategy_drawdown']['max_drawdown_pct']);self.assertEqual(h['strategy_drawdown']['coverage'],'PARTIAL')
 def test_stale_strategy_with_fresh_btc_has_no_numeric_excess(self):
  s=run();o,_,es=inputs(2,200);a=(o,view([],CUT+timedelta(seconds=200),'none'),es);p,_=pair(s,a);b=mark(args=inputs(2,200));h=history([(p,b)])
  self.assertIn('STALE_MARK',h['points'][0]['strategy_flags']);self.assertIsNotNone(h['points'][0]['btc_nav_usd']);self.assertIsNone(h['points'][0]['excess_pnl_usd'])
 def test_new_point_preserves_exact_prior_points(self):
  from gor.paper.performance import performance_history,append_performance_history
  first=performance_history([pair()]);p,b=pair(args=inputs(2,3));second=append_performance_history(first,expected_previous_sha256=sha256(first.encode()).hexdigest(),portfolio_json=p,btc_json=b);self.assertEqual(json.loads(first)['points'],json.loads(second)['points'][:1])
 def test_wrong_prior_hash_refused(self):
  from gor.paper.performance import performance_history,append_performance_history
  h=performance_history([pair()]);p,b=pair(args=inputs(2,3))
  with self.assertRaises(ExitError):append_performance_history(h,expected_previous_sha256='0'*64,portfolio_json=p,btc_json=b)
 def test_mixed_benchmark_starts_refused(self):
  p,b=pair(args=inputs(2,3));o=btc_evidence();o['fees']['taker_bps']='20';other=start(o);b=mark(other,inputs(2,3))
  with self.assertRaises(ExitError):history([pair(),(p,b)])
 def test_no_edge_or_continuous_monitor_claim(self):
  h=history([pair()]);self.assertEqual(h['evaluation_status'],'NOT_STARTED');self.assertEqual(h['sampling'],'CALLER_SUPPLIED_CHECKPOINTS')

if __name__=='__main__':unittest.main(verbosity=2)
