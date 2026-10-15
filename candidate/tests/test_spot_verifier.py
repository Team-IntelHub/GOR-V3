import importlib.util
import json
import unittest
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal,localcontext
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from tests.m1_05_fixtures import CUT
from tests.verifier_fixtures import book,evidence,frozen


class SpotVerifierTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec('gor.verification.spot'),'independent spot verifier missing')
        from gor.verification import spot
        self.m=spot;self.inputs=evidence();self.frozen=frozen()

    def run_check(self):
        text=canonical_json(self.inputs)
        return json.loads(self.m.verify_spot(self.frozen,evidence_json=text,expected_evidence_sha256=sha256(text.encode()).hexdigest(),clock=SimulationClock(CUT)))

    def test_complete_fixture_passes_with_independent_costs(self):
        r=self.run_check();self.assertEqual(r['status'],'PASS')
        self.assertEqual(r['qty'],'1.000000000000')
        self.assertEqual(r['expected_cost_usd'],'1.199000000000')
        self.assertEqual(r['worst_case_cost_usd'],'2.194005000000')
        self.assertEqual(r['capital_required_usd'],'100.600500000000')
        self.assertEqual(r['worst_case_loss_usd'],'100.600500000000')

    def test_exact_repeat_and_ambient_decimal_precision(self):
        first=self.run_check()
        with localcontext() as c:c.prec=10;self.assertEqual(self.run_check(),first)

    def test_discovery_only_and_derivatives_never_pass(self):
        for field,value in [('eligibility','DISCOVERY_ONLY'),('instrument_type','perpetual'),('side','SELL')]:
            with self.subTest(field=field):
                self.inputs=evidence();self.inputs['request'][field]=value
                self.assertEqual(self.run_check()['status'],'NOT_ELIGIBLE')

    def test_missing_critical_evidence(self):
        for field in ['fees','fx','risk','availability','policy']:
            with self.subTest(field=field):
                self.inputs=evidence();del self.inputs[field]
                self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_no_depth_cannot_use_last_price(self):
        b=book();b.normalized['depth']=None;self.frozen=frozen([b])
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_fee_effective_end_is_exclusive(self):
        self.inputs['fees']['effective_to']=CUT.isoformat()
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_future_and_stale_evidence_rejected(self):
        for section in ('fees','fx','risk','availability'):
            for delta in (1,-121):
                with self.subTest(section=section,delta=delta):
                    self.inputs=evidence();self.inputs[section]['available_at']=(CUT+timedelta(seconds=delta)).isoformat()
                    self.assertNotEqual(self.run_check()['status'],'PASS')

    def test_future_signal_or_clock_rejected(self):
        self.inputs['request']['signal_observed_at']=(CUT+timedelta(seconds=1)).isoformat()
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')
        self.inputs=evidence();self.inputs['evaluated_at']=(CUT+timedelta(seconds=1)).isoformat()
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_quote_stale(self):
        self.inputs['policy']['quote_max_age_ms']=1000
        self.assertEqual(self.run_check()['status'],'STALE')

    def test_exit_and_entry_size_independently_required(self):
        for side in ('asks','bids'):
            with self.subTest(side=side):
                b=book();b.normalized['depth'][side]=[[b.normalized['depth'][side][0][0],'0.1']]
                b.normalized['ask_size' if side=='asks' else 'bid_size']=Decimal('0.1');self.frozen=frozen([b])
                self.assertEqual(self.run_check()['status'],'FAIL')

    def test_no_top_quote_or_crossed_unsorted_depth(self):
        for mutate in ('unsorted','crossed','wrongtop','negative','nan'):
            with self.subTest(mutate=mutate):
                b=book()
                if mutate=='unsorted':b.normalized['depth']['asks'].reverse()
                if mutate=='crossed':b.normalized['depth']['bids'][0][0]='101'
                if mutate=='wrongtop':b.normalized['depth']['asks'][0][0]='100.1'
                if mutate=='negative':b.normalized['depth']['asks'][0][1]='-1'
                if mutate=='nan':b.normalized['depth']['asks'][0][1]='NaN'
                self.frozen=frozen([b]);self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_quality_flags_fail_closed(self):
        b=book();b.normalized['quality_flags']=['UNRELIABLE'];self.frozen=frozen([b])
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_risk_blocks(self):
        for field,value in [('feed_healthy',False),('ledger_healthy',False),('event_risk_block',True),('cash_usd','250'),('strategy_committed_usd','200'),('total_committed_usd','750'),('venue_committed_usd','750'),('counterparty_committed_usd','750'),('correlation_committed_usd','450'),('remaining_loss_budget_usd','50'),('drawdown_pct','0.11')]:
            with self.subTest(field=field):
                self.inputs=evidence();self.inputs['risk'][field]=value
                self.assertEqual(self.run_check()['status'],'FAIL')

    def test_unknown_unavailable_and_mismatched_availability(self):
        for value,status in [(None,'UNVERIFIABLE'),(False,'FAIL')]:
            self.inputs=evidence();self.inputs['availability']['allowed']=value
            self.assertEqual(self.run_check()['status'],status)
        self.inputs=evidence();self.inputs['availability']['jurisdiction']='elsewhere'
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_nonunit_fx_is_used(self):
        self.inputs['fx']['usd_per_quote']='2'
        r=self.run_check();self.assertEqual(r['status'],'PASS');self.assertEqual(r['qty'],'0.500000000000')

    def test_fee_scope_and_cost_ceiling(self):
        self.inputs['fees']['account_tier']='wrong';self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')
        self.inputs=evidence();self.inputs['policy']['max_cost_usd']='1'
        self.assertEqual(self.run_check()['status'],'FAIL')

    def test_bad_numbers_and_booleans(self):
        for path,value in [(('fx','usd_per_quote'),'0'),(('fees','taker_bps'),'NaN'),(('fees','gas_usd'),'-1'),(('risk','cash_usd'),True),(('risk','feed_healthy'),'true'),(('policy','participation_cap'),'1.1'),(('policy','slippage_band_bps'),'10000'),(('request','notional_usd'),'0')]:
            with self.subTest(path=path):
                self.inputs=evidence();self.inputs[path[0]][path[1]]=value
                self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_tampered_evidence_raises_integrity_error(self):
        with self.assertRaises(self.m.VerificationIntegrityError):
            self.m.verify_spot(self.frozen,evidence_json=canonical_json(self.inputs),expected_evidence_sha256='0'*64,clock=SimulationClock(CUT))

    def test_unknown_fields_fail_closed(self):
        self.inputs['policy']['allow_all']=True
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

    def test_snapshot_reference_must_be_frozen(self):
        self.inputs['request']['exit_snapshot_id']='00000000-0000-0000-0000-000000000000'
        self.assertEqual(self.run_check()['status'],'UNVERIFIABLE')

if __name__=='__main__':unittest.main(verbosity=2)
