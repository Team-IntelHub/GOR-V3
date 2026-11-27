import json,unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal,localcontext
from hashlib import sha256
from uuid import uuid5
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.storage.historical import select_inputs
from gor.storage.input_manifest import FrozenInputs
from gor.verification.persistence import build_verified_stream
from gor.paper.entry import build_paper_stream,PaperError
from tests.verifier_fixtures import book,evidence,frozen
from tests.m1_05_fixtures import CUT,NS,PRIORITIES

EXEC=dict(version='exec-1.1.0',latency_ms=500,order_ttl_seconds=60,participation_cap='0.10',slippage_band_bps=50,max_fills_per_order_per_snapshot=1,fill_price_source='orderbook_only')

def later(label='one',seconds=1,ask='100.2',size='20'):
    row=book();at=CUT+timedelta(seconds=seconds)
    row.raw.update(event_id=uuid5(NS,'paper-event-'+label),received_at=at,available_at=at,source_event_at=at,payload_sha256=sha256(label.encode()).hexdigest())
    row.normalized.update(event_id=row.raw['event_id'],snapshot_id=uuid5(NS,'paper-quote-'+label),available_at=at,source_event_at=at,ask=Decimal(ask),ask_size=Decimal(size),depth={'bids':[['99','20']],'asks':[[ask,size]]})
    return row

def base(obj=None):
    raw=canonical_json(obj or evidence())
    return build_verified_stream(frozen(),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(CUT))

def execution(rows=None,cutoff=None):
    return FrozenInputs('test:execution','b'*64,select_inputs([book()]+([later()] if rows is None else rows),as_of=cutoff or CUT+timedelta(seconds=60),source_priorities=PRIORITIES))

def simulate(rows=None,obj=None,settings=None,cutoff=None):
    return json.loads(build_paper_stream(base(obj),execution(rows,cutoff),verified_inputs=frozen(),execution_config=settings or EXEC,initial_cash_usd='1000.00'))

def balances(stream):
    out={}
    for r in stream['ledger_entries']:
        key=(r['account'],r['currency']);out[key]=out.get(key,Decimal(0))+Decimal(r['amount'])
    return out


class PaperTests(unittest.TestCase):
    def test_one_entry_at_future_ask_with_fee_and_balanced_ledger(self):
        s=simulate();f=s['paper_fills'][0];b=balances(s)
        self.assertEqual(f['qty'],'1.000000000000');self.assertEqual(f['vwap_price'],'100.200000000000');self.assertEqual(f['fee_usd'],'0.100200000000')
        self.assertEqual(b['cash:USD','USD'],Decimal('899.6998'));self.assertEqual(b['reserve:USD','USD'],0)
        self.assertEqual(b['inventory:BTC','BTC'],1);self.assertEqual(b['inventory_cost:BTC','USD'],Decimal('100.2'))
        totals={}
        for row in s['ledger_entries']:
            k=(row['transaction_id'],row['currency']);totals[k]=totals.get(k,Decimal(0))+Decimal(row['amount'])
        self.assertTrue(all(x==0 for x in totals.values()))
    def test_no_fill_at_or_before_latency_boundary(self):
        s=simulate([later(seconds=.5)]);self.assertEqual(s['paper_fills'],[])
        self.assertIn('NO_FILL',[e['status'] for e in s['order_events']]);self.assertEqual(balances(s)['cash:USD','USD'],1000)
    def test_partial_then_later_fill(self):
        s=simulate([later('a',1,size='4'),later('b',2,size='6')]);self.assertEqual(len(s['paper_fills']),2)
        self.assertEqual(sorted(f['qty'] for f in s['paper_fills']),['0.400000000000','0.600000000000'])
    def test_partial_then_expiry_releases_unused_reserve(self):
        s=simulate([later(size='4')]);self.assertEqual(s['paper_fills'][0]['qty'],'0.400000000000')
        self.assertIn('EXPIRED',[e['status'] for e in s['order_events']]);self.assertEqual(balances(s)['reserve:USD','USD'],0)
    def test_only_strictly_later_snapshot_can_add_second_fill(self):
        s=simulate([later('a',1,size='4'),later('b',1,size='4')]);self.assertEqual(len(s['paper_fills']),1)
    def test_limit_price_and_last_price_cannot_fake_fill(self):
        s=simulate([later(ask='101')]);self.assertEqual(s['paper_fills'],[])
    def test_malformed_depth_fails_closed(self):
        row=later();row.normalized['depth']={};self.assertEqual(simulate([row])['paper_fills'],[])
    def test_fee_must_be_effective_at_fill(self):
        obj=evidence();obj['fees']['effective_to']=(CUT+timedelta(seconds=1)).isoformat()
        self.assertEqual(simulate(obj=obj)['paper_fills'],[])
    def test_expired_fx_cannot_fund_fill(self):
        obj=evidence();obj['fx']['valid_until']=(CUT+timedelta(seconds=1)).isoformat()
        self.assertEqual(simulate(obj=obj)['paper_fills'],[])
    def test_nonpass_verification_cannot_trade(self):
        obj=evidence();obj['risk']['event_risk_block']=True
        with self.assertRaises(PaperError):simulate(obj=obj)
    def test_existing_exposure_cannot_be_fabricated_as_empty_portfolio(self):
        obj=evidence();obj['risk']['venue_committed_usd']='1'
        with self.assertRaises(PaperError):simulate(obj=obj)
    def test_incomplete_execution_window_refused(self):
        with self.assertRaises(PaperError):simulate(cutoff=CUT+timedelta(seconds=30))
    def test_execution_cannot_override_verified_participation(self):
        with self.assertRaises(PaperError):simulate(settings={**EXEC,'participation_cap':'1'})
    def test_future_execution_does_not_change_allocation_or_order(self):
        a=simulate();b=simulate([later(ask='101')])
        self.assertEqual(a['decisions'],b['decisions']);self.assertEqual(a['paper_orders'],b['paper_orders'])
    def test_exact_replay_under_low_decimal_precision(self):
        a=simulate()
        with localcontext() as c:c.prec=8;self.assertEqual(simulate(),a)
    def test_changed_original_quote_under_execution_manifest_is_refused(self):
        row=book();row.normalized['ask']=Decimal('100.1');row.normalized['depth']['asks'][0][0]='100.1'
        selected=select_inputs([row,later()],as_of=CUT+timedelta(seconds=60),source_priorities=PRIORITIES)
        changed=FrozenInputs('test:changed-original','c'*64,selected)
        with self.assertRaises(PaperError):
            build_paper_stream(base(),changed,verified_inputs=frozen(),execution_config=EXEC,initial_cash_usd='1000.00')

if __name__=='__main__':unittest.main(verbosity=2)
