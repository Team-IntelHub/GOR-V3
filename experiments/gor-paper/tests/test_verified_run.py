import json
import unittest
from decimal import localcontext
from datetime import timedelta
from hashlib import sha256
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.verification.persistence import build_verified_stream, VerifiedRunError
from tests.verifier_fixtures import evidence, frozen, book
from tests.m1_05_fixtures import CUT


class VerifiedMappingTests(unittest.TestCase):
    def build(self,obj=None,**kw):
        raw=canonical_json(evidence() if obj is None else obj)
        return build_verified_stream(frozen(),evidence_json=raw,expected_evidence_sha256=kw.get('digest',sha256(raw.encode()).hexdigest()),clock=SimulationClock(CUT))
    def test_pass_and_complete_retained_report(self):
        x=json.loads(self.build());v=x['verifications'][0]
        self.assertEqual(v['status'],'PASS');self.assertEqual(v['purpose'],'ENTRY')
        self.assertEqual(json.loads(v['assumptions']['report_json'])['expected_cost_usd'],v['expected_cost_usd'])
        self.assertEqual(sha256(v['assumptions']['report_json'].encode()).hexdigest(),v['assumptions']['report_sha256'])
        self.assertEqual(json.loads(v['assumptions']['evidence_json']),evidence())
    def test_exact_replay_ignores_decimal_context(self):
        a=self.build()
        with localcontext() as c:c.prec=8;self.assertEqual(self.build(),a)
    def test_no_allocation_or_trading(self):
        x=json.loads(self.build())
        for t in ('decisions','positions','paper_orders','order_events','paper_fills','ledger_entries','opportunity_audits'):self.assertEqual(x[t],[])
    def test_request_is_not_detector_signal(self):
        x=json.loads(self.build())
        self.assertIn('NOT-DETECTOR',x['detector_runs'][0]['detector_name'])
        self.assertEqual(x['signals'][0]['features']['kind'],'CALLER_REQUEST_NOT_DETECTED_SIGNAL')
        self.assertNotEqual(x['signals'][0]['signal_id'],evidence()['request']['signal_id'])
    def test_fee_projection_retains_actual_values(self):
        x=json.loads(self.build());fee=x['fee_schedules'][0]
        self.assertEqual(fee['taker_bps'],'10.000000000000')
        self.assertEqual(fee['fee_schedule_id'],x['verifications'][0]['fee_schedule_id'])
    def test_success_transitions(self):
        t=json.loads(self.build())['signal_transitions']
        self.assertEqual({(x['from_state'],x['to_state']) for x in t},{(None,'NEW'),('NEW','VERIFYING'),('VERIFYING','VERIFIED')})
    def test_risk_rejection_persists_without_fee_reference(self):
        obj=evidence();obj['risk']['event_risk_block']=True;x=json.loads(self.build(obj))
        self.assertEqual(x['verifications'][0]['status'],'FAIL');self.assertEqual(x['fee_schedules'],[])
        self.assertIn('REJECTED',[r['to_state'] for r in x['signal_transitions']])
    def test_missing_fee_is_explicit_unverifiable(self):
        obj=evidence();obj['fees']=None;x=json.loads(self.build(obj))
        self.assertEqual(x['verifications'][0]['status'],'UNVERIFIABLE')
        self.assertIsNone(x['verifications'][0]['fee_schedule_id'])
    def test_discovery_only_is_not_eligible(self):
        obj=evidence();obj['request']['eligibility']='DISCOVERY_ONLY'
        self.assertEqual(json.loads(self.build(obj))['verifications'][0]['status'],'NOT_ELIGIBLE')
    def test_no_fabricated_identity_for_malformed_request(self):
        for k in ('signal_id','instrument_id','signal_observed_at'):
            with self.subTest(k=k):
                obj=evidence();del obj['request'][k]
                with self.assertRaises(VerifiedRunError):self.build(obj)
    def test_mismatched_evidence_cannot_publish(self):
        with self.assertRaises(ValueError):self.build(digest='0'*64)
    def test_future_request_cannot_make_backdated_signal(self):
        obj=evidence();obj['request']['signal_observed_at']='2099-01-01T00:00:00Z'
        with self.assertRaises(VerifiedRunError):self.build(obj)
    def test_signal_cannot_attach_future_available_inputs(self):
        for part in ('raw','normalized'):
            with self.subTest(part=part):
                row=book();getattr(row,part)['available_at']=CUT
                obj=evidence();obj['request']['signal_observed_at']=(CUT-timedelta(seconds=30)).isoformat()
                raw=canonical_json(obj)
                with self.assertRaises(VerifiedRunError):
                    build_verified_stream(frozen([row]),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(CUT))

if __name__=='__main__':unittest.main(verbosity=2)
