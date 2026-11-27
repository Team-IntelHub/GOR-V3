import json,unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal,localcontext
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.verification.persistence import canonical_verified_stream
from gor.paper.exit import ExitError,summarize_exit
from gor.paper.residual import build_residual_exit_stream,mark_position
from tests.test_paper_entry import simulate,EXEC,balances
from tests.test_paper_exit import quote,close_evidence,view
from tests.m1_05_fixtures import CUT


def inputs(seq=1,seconds=2,bid='102',fill_size='4',fill_bid=None,fill=True):
    q=quote('decision-'+str(seq),seconds,bid=bid)
    obj=close_evidence();obj['evaluated_at']=(CUT+timedelta(seconds=seconds)).isoformat();obj['quote_snapshot_id']=str(q.normalized['snapshot_id'])
    for key in ('fees','fx','availability','health'):
        obj[key]['available_at']=(CUT+timedelta(seconds=seconds-1)).isoformat();obj[key]['valid_until']=(CUT+timedelta(seconds=seconds+61)).isoformat()
    ds=view([q],CUT+timedelta(seconds=seconds),'decision-'+str(seq))
    rows=[q]+([quote('fill-'+str(seq),seconds+1,bid=fill_bid or str(Decimal(bid)+Decimal('.1')),size=fill_size)] if fill else [])
    es=view(rows,CUT+timedelta(seconds=seconds+60),'execution-'+str(seq))
    return obj,ds,es

def run(stream=None,args=None):
    obj,ds,es=args or inputs();raw=canonical_json(obj)
    return build_residual_exit_stream(stream or canonical_verified_stream(simulate()),ds,es,evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),execution_config=EXEC)

def mark(stream,args,blocked=True):
    obj,ds,_=args
    return json.loads(mark_position(stream,ds,evidence_json=canonical_json(obj),exit_blocked=blocked))

class ResidualTests(unittest.TestCase):
    def test_partial_then_second_attempt_closes_only_remaining(self):
        first=run();second=run(first,inputs(2,63,bid='103',fill_size='20'))
        r=summarize_exit(second);s=json.loads(second);sells=[o for o in s['paper_orders'] if o['side']=='SELL']
        self.assertEqual(sorted(o['requested_qty'] for o in sells),['0.600000000000','1.000000000000'])
        self.assertEqual(r['remaining_qty'],'0.000000000000');self.assertEqual(r['remaining_cost_usd'],'0.000000000000')
        self.assertEqual(r['realized_net_pnl_usd'],'2.297100000000')
        self.assertTrue(all(row in s[t] for t,rs in json.loads(first).items() for row in rs))
    def test_three_partial_attempts_preserve_basis_rounding(self):
        a=run(args=inputs(fill_size='3.33333333333'))
        b=run(a,inputs(2,63,fill_size='3.33333333333'))
        c=run(b,inputs(3,124,fill_size='20'))
        self.assertEqual(summarize_exit(c)['remaining_cost_usd'],'0.000000000000')
        self.assertEqual(summarize_exit(c)['allocated_entry_fee_usd'],'0.100200000000')
    def test_no_fill_then_retry_does_not_duplicate_funding(self):
        first=run(args=inputs(fill=False));second=run(first,inputs(2,63,fill_size='20'))
        self.assertEqual(summarize_exit(second)['sold_qty'],'1.000000000000')
        self.assertEqual(sum(Decimal(x['amount']) for x in json.loads(second)['ledger_entries'] if x['account']=='equity:virtual-capital'),Decimal('-1000'))
    def test_second_attempt_before_first_expiry_refused(self):
        with self.assertRaises(ExitError):run(run(),inputs(2,61))
    def test_second_attempt_after_full_close_refused(self):
        with self.assertRaises(ExitError):run(run(args=inputs(fill_size='20')),inputs(2,63))
    def test_repeated_identical_request_is_not_new_attempt(self):
        with self.assertRaises(ExitError):run(run(),inputs())
    def test_blocked_attempt_can_be_followed_by_fresh_exit(self):
        args=inputs();args[0]['availability']['allowed']=False
        first=run(args=args);second=run(first,inputs(2,3,fill_size='20'))
        self.assertEqual(len(json.loads(first)['paper_orders']),1)
        self.assertEqual(summarize_exit(second)['remaining_qty'],'0.000000000000')
    def test_mark_of_blocked_exit_haircuts_bid(self):
        args=inputs();args[0]['availability']['allowed']=False;s=run(args=args)
        v=next(v for v in json.loads(s)['verifications'] if v['purpose']=='EXIT');m=json.loads(v['assumptions']['mark_json'])
        self.assertEqual(m['position_state'],'EXIT_BLOCKED');self.assertEqual(m['gross_value_usd'],'101.490000000000')
        self.assertIn('FRESH_MARK',m['flags']);self.assertEqual(m['qty'],'1.000000000000')
    def test_mark_uses_residual_fee_not_all_previous_fees(self):
        first=run();args=inputs(2,63,bid='103',fill=False);m=mark(first,args,False)
        self.assertEqual(m['qty'],'0.600000000000');self.assertEqual(m['remaining_entry_fee_usd'],'0.060120000000')
        self.assertEqual(m['unrealized_net_pnl_usd'],'1.558080000000')
    def test_no_current_quote_uses_previous_saved_mark(self):
        first=run();obj,_,es=inputs(2,200)
        ds=view([],CUT+timedelta(seconds=200),'empty');m=mark(first,(obj,ds,es))
        self.assertIn('STALE_MARK',m['flags']);self.assertEqual(m['qty'],'0.600000000000')
        self.assertEqual(m['gross_value_usd'],'60.894000000000')
        self.assertEqual(m['source_at'],(CUT+timedelta(seconds=2)).isoformat(timespec='microseconds').replace('+00:00','Z'))
    def test_no_valid_current_or_previous_mark_is_unknown(self):
        obj,_,es=inputs(1,200);m=mark(canonical_verified_stream(simulate()),(obj,view([],CUT+timedelta(seconds=200),'empty'),es))
        self.assertIn('UNVALUED',m['flags']);self.assertIsNone(m['gross_value_usd']);self.assertIsNone(m['unrealized_net_pnl_usd'])
    def test_future_quote_cannot_refresh_mark(self):
        first=run();obj,ds,es=inputs(2,63)
        # Selected view with cutoff in future is forbidden, not silently adopted.
        with self.assertRaises(ExitError):mark(first,(obj,view([quote('future',64)],CUT+timedelta(seconds=64),'future'),es))
    def test_expired_fx_does_not_refresh_quote_mark(self):
        first=run();args=inputs(2,63);args[0]['fx']['valid_until']=(CUT+timedelta(seconds=63)).isoformat();m=mark(first,args)
        self.assertIn('STALE_MARK',m['flags']);self.assertEqual(m['source_quote_snapshot_id'],str(quote('decision-1',2).normalized['snapshot_id']))
    def test_missing_fee_never_labels_gross_as_net(self):
        args=inputs();args[0]['fees']=None;m=mark(canonical_verified_stream(simulate()),args)
        self.assertIn('FEES_UNKNOWN',m['flags']);self.assertIsNone(m['net_value_usd']);self.assertIsNone(m['unrealized_net_pnl_usd'])
    def test_invalid_fee_rate_never_produces_net_mark(self):
        args=inputs();args[0]['fees']['taker_bps']='10001';m=mark(canonical_verified_stream(simulate()),args)
        self.assertIn('FEES_UNKNOWN',m['flags']);self.assertIsNone(m['net_value_usd'])
    def test_malformed_latest_quote_falls_back_to_prior_mark(self):
        first=run();obj,ds,es=inputs(2,200);q=quote('bad',200);q.normalized['depth']={};ds=view([q],CUT+timedelta(seconds=200),'bad')
        m=mark(first,(obj,ds,es));self.assertIn('STALE_MARK',m['flags'])
    def test_second_mark_does_not_double_haircut(self):
        args=inputs();args[0]['availability']['allowed']=False;first=run(args=args)
        obj,_,es=inputs(2,200);ds=view([],CUT+timedelta(seconds=200),'empty');second=run(first,(obj,ds,es))
        m=json.loads(max((v for v in json.loads(second)['verifications'] if v['purpose']=='EXIT'),key=lambda v:v['evaluated_at'])['assumptions']['mark_json'])
        self.assertEqual(m['gross_value_usd'],'101.490000000000');self.assertIn('STALE_MARK',m['flags'])
    def test_closed_position_mark_is_zero_not_stale(self):
        first=run(args=inputs(fill_size='20'));m=mark(first,inputs(2,63))
        self.assertEqual(m['position_state'],'CLOSED');self.assertEqual(m['gross_value_usd'],'0.000000000000')
    def test_stale_roundtrip_preserves_original_price_and_fx_precision(self):
        args=inputs(bid='102.123456789123');args[0]['availability']['allowed']=False;args[0]['fx']['usd_per_quote']='0.987654320004'
        first=run(args=args);fresh=json.loads(next(v for v in json.loads(first)['verifications'] if v['purpose']=='EXIT')['assumptions']['mark_json'])
        obj,_,es=inputs(2,200);stale=mark(first,(obj,view([],CUT+timedelta(seconds=200),'empty'),es))
        self.assertEqual(fresh['gross_value_usd'],'100.358359905162')
        self.assertEqual(stale['gross_value_usd'],fresh['gross_value_usd'])
    def test_subscale_unit_bid_does_not_break_stale_mark(self):
        args=inputs(bid='0.000000000001');args[0]['availability']['allowed']=False;args[0]['fx']['usd_per_quote']='0.000000000001'
        first=run(args=args);obj,_,es=inputs(2,200);m=mark(first,(obj,view([],CUT+timedelta(seconds=200),'empty'),es))
        self.assertIn('STALE_MARK',m['flags']);self.assertEqual(m['gross_value_usd'],'0.000000000000')
    def test_zero_basis_dust_can_be_closed(self):
        from tests.verifier_fixtures import book,evidence
        from gor.verification.persistence import build_verified_stream
        from gor.paper.entry import build_paper_stream
        from gor.core.clock import SimulationClock
        from tests.test_paper_entry import later
        row=book();row.normalized.update(bid=Decimal('.099'),ask=Decimal('.1'),bid_size=Decimal('20000'),ask_size=Decimal('20000'),depth={'bids':[['0.099','20000']],'asks':[['0.1','20000']]})
        original=view([row],CUT,'tiny-entry');raw=canonical_json(evidence())
        verified=build_verified_stream(original,evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(CUT))
        fill=later(ask='0.1002',size='20000');fill.normalized.update(bid=Decimal('.099'),bid_size=Decimal('20000'),depth={'bids':[['0.099','20000']],'asks':[['0.1002','20000']]})
        paper=build_paper_stream(verified,view([row,fill],CUT+timedelta(seconds=60),'tiny-exec'),verified_inputs=original,execution_config=EXEC,initial_cash_usd='1000')
        obj,_,_=inputs(bid='.102');q=quote('decision-1',2,bid='.102',size='20000')
        f=quote('fill-1',3,bid='.1021',size='9999.99999999999')
        first=run(paper,(obj,view([q],CUT+timedelta(seconds=2),'dust-decision'),view([q,f],CUT+timedelta(seconds=62),'dust-exec')))
        self.assertEqual(summarize_exit(first)['remaining_qty'],'0.000000000001');self.assertEqual(summarize_exit(first)['remaining_cost_usd'],'0.000000000000')
        second=run(first,inputs(2,63,bid='.103',fill_size='20',fill_bid='.1031'))
        self.assertEqual(summarize_exit(second)['remaining_qty'],'0.000000000000')
    def test_ambient_precision_cannot_change_chain_or_mark(self):
        a=run();b=run(a,inputs(2,63,fill_size='20'))
        with localcontext() as c:c.prec=7;self.assertEqual(run(a,inputs(2,63,fill_size='20')),b)

if __name__=='__main__':unittest.main(verbosity=2)
