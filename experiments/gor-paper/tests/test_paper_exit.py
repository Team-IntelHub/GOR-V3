import json, unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal, localcontext
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.storage.input_manifest import FrozenInputs
from gor.storage.historical import select_inputs
from gor.verification.persistence import canonical_verified_stream
from gor.paper.exit import build_exit_stream, summarize_exit, ExitError
from tests.test_paper_entry import simulate, later, EXEC, balances
from tests.verifier_fixtures import evidence
from tests.m1_05_fixtures import CUT, PRIORITIES

def quote(label='exit-decision', seconds=2, bid='102', size='20'):
    row=later(label,seconds,ask=str(Decimal(bid)+1),size=size)
    row.normalized.update(bid=Decimal(bid),bid_size=Decimal(size),depth={'bids':[[bid,size]],'asks':[[str(Decimal(bid)+1),size]]})
    return row

def close_evidence(stream=None):
    obj=evidence(); s=stream or simulate()
    return dict(contract='gor-paper-exit-inputs-v1',evaluated_at=(CUT+timedelta(seconds=2)).isoformat(),position_selector='single-entry',quote_snapshot_id=str(quote().normalized['snapshot_id']),
                fees=obj['fees'],fx=obj['fx'],availability=obj['availability'],health=dict(**{k:obj['risk'][k] for k in ('available_at','valid_until','source_ref','source_sha256','feed_healthy','ledger_healthy')}))

def view(rows,at,key):
    return FrozenInputs(key,sha256(key.encode()).hexdigest(),select_inputs(rows,as_of=at,source_priorities=PRIORITIES))

def close(rows=None,obj=None,stream=None,decision=None):
    s=stream or simulate(); dec=decision or view([quote()],CUT+timedelta(seconds=2),'close-decision')
    execution=view([quote()]+([quote('exit-fill',3)] if rows is None else rows),CUT+timedelta(seconds=62),'close-execution')
    raw=canonical_json(obj or close_evidence(s))
    return json.loads(build_exit_stream(canonical_verified_stream(s),dec,execution,evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),execution_config=EXEC))

class ExitTests(unittest.TestCase):
    def test_close_profit_fees_cost_and_quantity(self):
        s=close();b=balances(s);r=summarize_exit(canonical_verified_stream(s))
        self.assertEqual(b['cash:USD','USD'],Decimal('1001.5978'))
        self.assertEqual(b['inventory:BTC','BTC'],0);self.assertEqual(b['inventory_cost:BTC','USD'],0)
        self.assertEqual(r['realized_net_pnl_usd'],'1.597800000000')
        self.assertEqual(r['remaining_qty'],'0.000000000000')
        self.assertEqual(len(s['paper_orders']),2)
        totals={}
        for x in s['ledger_entries']:
            k=x['transaction_id'],x['currency'];totals[k]=totals.get(k,Decimal(0))+Decimal(x['amount'])
        self.assertTrue(all(v==0 for v in totals.values()))
    def test_loss_is_negative_and_no_fake_cost_valuation(self):
        dec=view([quote(bid='99')],CUT+timedelta(seconds=2),'loss')
        # Same decision snapshot bytes must overlap exactly in execution.
        s=simulate();obj=close_evidence(s);raw=canonical_json(obj)
        out=build_exit_stream(canonical_verified_stream(s),dec,view([quote(bid='99'),quote('loss-fill',3,bid='98.8')],CUT+timedelta(seconds=62),'loss-exec'),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),execution_config=EXEC)
        self.assertEqual(summarize_exit(out)['realized_net_pnl_usd'],'-1.599000000000')
    def test_mark_uses_bid_minus_exit_fee_and_entry_fee(self):
        s=close();v=next(v for v in s['verifications'] if v['purpose']=='EXIT');r=json.loads(v['assumptions']['report_json'])
        self.assertEqual(r['net_liquidation_value_usd'],'101.898000000000')
        self.assertEqual(r['unrealized_net_pnl_usd'],'1.597800000000')
    def test_partial_exit_keeps_residual_cost_and_allocates_buy_fee(self):
        s=close([quote('partial',3,size='4')]);r=summarize_exit(canonical_verified_stream(s))
        self.assertEqual(r['remaining_qty'],'0.600000000000');self.assertEqual(r['remaining_cost_usd'],'60.120000000000')
        self.assertEqual(r['realized_net_pnl_usd'],'0.639120000000')
    def test_no_fill_keeps_holding_and_zero_realized_pnl(self):
        s=close([]);r=summarize_exit(canonical_verified_stream(s))
        self.assertEqual(r['remaining_qty'],'1.000000000000');self.assertEqual(r['realized_net_pnl_usd'],'0.000000000000')
    def test_next_snapshot_after_latency_required(self):
        self.assertEqual(summarize_exit(canonical_verified_stream(close([quote('too-early',2.5)])))['sold_qty'],'0.000000000000')
    def test_expired_evidence_cannot_fill(self):
        obj=close_evidence();obj['fx']['valid_until']=(CUT+timedelta(seconds=3)).isoformat()
        self.assertEqual(summarize_exit(canonical_verified_stream(close(obj=obj)))['sold_qty'],'0.000000000000')
    def test_stale_decision_rejected_without_sell_order(self):
        obj=close_evidence();obj['availability']['valid_until']=(CUT+timedelta(seconds=2)).isoformat()
        s=close(obj=obj);self.assertEqual(len(s['paper_orders']),1)
        self.assertEqual(next(v for v in s['verifications'] if v['purpose']=='EXIT')['status'],'UNVERIFIABLE')
    def test_insufficient_exit_depth_rejects_before_order(self):
        dec=view([quote(size='1')],CUT+timedelta(seconds=2),'small')
        s=close(decision=dec);self.assertEqual(len(s['paper_orders']),1)
    def test_future_execution_cannot_change_decision_order_or_mark(self):
        a=close();b=close([quote('bad',3,bid='90')])
        for table in ('verifications','decisions','paper_orders'):self.assertEqual(a[table],b[table])
    def test_oversell_impossible_across_multiple_snapshots(self):
        s=close([quote('a',3,size='4'),quote('b',4,size='100'),quote('c',5)])
        self.assertEqual(summarize_exit(canonical_verified_stream(s))['sold_qty'],'1.000000000000')
    def test_same_time_cannot_reuse_liquidity(self):
        s=close([quote('a',3,size='4'),quote('b',3,size='4')])
        self.assertEqual(summarize_exit(canonical_verified_stream(s))['sold_qty'],'0.400000000000')
    def test_wrong_fee_scope_and_unknown_access_fail_closed(self):
        for field,value in [('venue','other'),('account_tier','other')]:
            obj=close_evidence();obj['fees'][field]=value;self.assertEqual(len(close(obj=obj)['paper_orders']),1)
        obj=close_evidence();obj['availability']['allowed']=None;self.assertEqual(len(close(obj=obj)['paper_orders']),1)
    def test_cost_limit_counts_depth_slippage_from_best_bid(self):
        row=quote(bid='1020',size='0.01')
        row.normalized['depth']['bids'].append(['1014.9','20'])
        dec=view([row],CUT+timedelta(seconds=2),'cost-limit')
        raw=canonical_json(close_evidence())
        s=json.loads(build_exit_stream(canonical_verified_stream(simulate()),dec,view([row],CUT+timedelta(seconds=62),'cost-execution'),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),execution_config=EXEC))
        v=next(v for v in s['verifications'] if v['purpose']=='EXIT')
        self.assertEqual(v['status'],'FAIL')
        self.assertIn('EXIT_COST_LIMIT',v['reason_codes'])
        self.assertEqual(len(s['paper_orders']),1)
    def test_hash_mismatch_and_second_exit_refused(self):
        with self.assertRaises(ExitError):close(stream=close())
        with self.assertRaises(ExitError):build_exit_stream('',None,None,evidence_json='{}',expected_evidence_sha256='0'*64,execution_config=EXEC)
    def test_no_holding_refused(self):
        with self.assertRaises(ExitError):close(stream=simulate([]))
    def test_replay_independent_of_ambient_decimal_precision(self):
        expected=close()
        with localcontext() as c:c.prec=8;self.assertEqual(close(),expected)
    def test_mismatched_original_exit_quote_refused(self):
        dec=view([quote(bid='103')],CUT+timedelta(seconds=2),'changed')
        with self.assertRaises(ExitError):close(decision=dec)

if __name__=='__main__':unittest.main(verbosity=2)
