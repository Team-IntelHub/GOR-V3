"""Nonempty rejection replay. No detector or successful trading claim."""
import importlib.util
import json
import unittest
from copy import deepcopy
from datetime import timedelta
from hashlib import sha256

from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.storage.historical import select_inputs
from gor.storage.input_manifest import FrozenInputs
from tests.m1_05_fixtures import CUT, IID, PRIORITIES, fixture


def request():
    return dict(contract='gor-safety-request-v1', run_key='test-safety-run',
                origin='synthetic-test-request', at=CUT.isoformat(),
                initial_cash_usd='1000.000000000000',
                candidates=[dict(instrument_id=str(IID), eligibility='EXECUTABLE_CANDIDATE')])


class SafetyReplayTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec('gor.replay.safety'),
                             'frozen-input safety consumer is missing')
        from gor.replay import safety
        self.m=safety
        self.frozen=FrozenInputs('input:test','a'*64,select_inputs([fixture('A'),fixture('C')],as_of=CUT,source_priorities=PRIORITIES))
        self.request=request()

    def build(self, req=None, frozen=None, at=None):
        raw=canonical_json(self.request if req is None else req)
        return self.m.build_safety_stream(frozen or self.frozen, request_json=raw,
            expected_request_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(at or CUT))

    def test_rejects_with_real_reasons_and_balanced_initial_capital(self):
        r=self.build();s=json.loads(r)
        self.assertEqual(s['decisions'][0]['action'],'REJECT')
        self.assertEqual(s['verifications'][0]['status'],'UNVERIFIABLE')
        self.assertIn('VERIFIER_NOT_IMPLEMENTED',s['decisions'][0]['reason_codes'])
        self.assertIn('DEPTH_UNAVAILABLE',s['decisions'][0]['reason_codes'])
        self.assertEqual(s['verifications'][0]['entry_quote_snapshot_id'],str(fixture('C').normalized['snapshot_id']))
        from decimal import Decimal
        self.assertEqual(sum(Decimal(x['amount']) for x in s['ledger_entries']),0)
        self.assertEqual(len(s['ledger_entries']),2)
        for table in ('positions','paper_orders','order_events','paper_fills'):
            self.assertEqual(s[table],[])

    def test_repeated_bytes_and_ids_identical(self):
        self.assertEqual(self.build(),self.build())

    def test_frozen_input_changes_provenance_and_ids(self):
        f=FrozenInputs('input:new','b'*64,select_inputs([fixture('A')],as_of=CUT,source_priorities=PRIORITIES))
        self.assertNotEqual(self.build(),self.build(frozen=f))

    def test_discovery_only_never_becomes_eligible(self):
        self.request['candidates'][0]['eligibility']='DISCOVERY_ONLY'
        s=json.loads(self.build())
        self.assertEqual(s['verifications'][0]['status'],'NOT_ELIGIBLE')
        self.assertEqual(s['decisions'][0]['action'],'REJECT')

    def test_missing_instrument_rejected_before_report(self):
        self.request['candidates'][0]['instrument_id']='00000000-0000-0000-0000-000000000000'
        with self.assertRaises(self.m.SafetyError):self.build()

    def test_duplicate_candidate_rejected(self):
        self.request['candidates']*=2
        with self.assertRaises(self.m.SafetyError):self.build()

    def test_request_hash_required(self):
        with self.assertRaises(self.m.SafetyError):
            self.m.build_safety_stream(self.frozen,request_json=canonical_json(self.request),expected_request_sha256='0'*64,clock=SimulationClock(CUT))

    def test_clock_must_match_pinned_time_and_not_precede_cutoff(self):
        with self.assertRaises(self.m.SafetyError):self.build(at=CUT+timedelta(seconds=1))
        self.request['at']=(CUT-timedelta(seconds=1)).isoformat()
        with self.assertRaises(self.m.SafetyError):self.build(at=CUT-timedelta(seconds=1))

    def test_invalid_capital_and_empty_request_rejected(self):
        for amount in ('NaN','-1','0','0.0000000000001','1000000000000000000'):
            r=deepcopy(self.request);r['initial_cash_usd']=amount
            with self.subTest(amount=amount),self.assertRaises(self.m.SafetyError):self.build(req=r)
        self.request['candidates']=[]
        with self.assertRaises(self.m.SafetyError):self.build()

    def test_depth_presence_cannot_enable_entry(self):
        f=fixture('C');f.normalized['depth']={'bids':[['20','10']],'asks':[['21','10']]}
        frozen=FrozenInputs('input:depth','c'*64,select_inputs([f],as_of=CUT,source_priorities=PRIORITIES))
        s=json.loads(self.build(frozen=frozen))
        self.assertEqual(s['decisions'][0]['action'],'REJECT')
        self.assertIn('VERIFIER_NOT_IMPLEMENTED',s['decisions'][0]['reason_codes'])

    def test_database_decimal_canonicalization_ignores_ambient_precision(self):
        from decimal import Decimal, localcontext
        rows={t:[] for t in self.m.TABLES}
        rows['ledger_entries']=[{'amount':Decimal('10000000000000000.000000000000')}]
        with localcontext() as c:
            c.prec=60
            expected=self.m.canonical_stream(rows)
        with localcontext() as c:
            c.prec=18
            self.assertEqual(self.m.canonical_stream(rows),expected)

    def test_audit_output_is_explicitly_empty_and_in_stream(self):
        self.assertIn('opportunity_audits',json.loads(self.build()))
        self.assertEqual(json.loads(self.build())['opportunity_audits'],[])


if __name__=='__main__':unittest.main(verbosity=2)
