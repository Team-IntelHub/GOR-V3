"""Boundary tests: real gates unchanged, assumptions pinned, future prices separate."""
from copy import deepcopy
from datetime import timedelta
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest
import yaml
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.normalization.binance_stream import records
from gor.storage.historical import InputRow,COLUMNS,RAW_COLUMNS,select_inputs
from gor.storage.input_manifest import FrozenInputs
from gor.verification.frozen import _project_policy
from gor.verification.spot import VerificationIntegrityError,verify_spot
from gor.verification.persistence import build_verified_stream
from gor.paper.entry import build_paper_stream
from tests.test_binance_stream import packet,AT,frame,MS
ROOT=Path(__file__).resolve().parents[1]
def row(seconds=0):
    p=packet();at=AT+timedelta(seconds=seconds)
    p['frames']=[frame(U=99,u=100,at=at,E=MS+seconds*1000),frame(at=at,E=MS+seconds*1000,b=[['99','20']],a=[['101','20']])]
    p['snapshot']['requested_at']=p['snapshot']['received_at']=at;p['processed_at']=at
    raw,n=records(p,processed_at=at);raw['supersedes_event_id']=None
    return InputRow('market_snapshots',{k:n[k] for k in COLUMNS['market_snapshots']},{k:raw[k] for k in RAW_COLUMNS},canonical_json(dict(venue='binance',symbol='BTCUSDT',type='spot')))
def view(rows,at):return FrozenInputs('simulation:test','a'*64,select_inputs(rows,as_of=at,source_priorities={'binance':50}))
class SimulationTests(unittest.TestCase):
    def setUp(self):
        from gor.paper.simulation import DEFAULT_PROFILE,load_settings,entry_evidence
        self.load=load_settings;self.make=entry_evidence
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);(self.root/'config').mkdir()
        for name in ('risk.yaml','execution.yaml'):(self.root/'config'/name).write_bytes((ROOT/'config'/name).read_bytes())
        self.profile=deepcopy(DEFAULT_PROFILE);self.write()
    def write(self):
        (self.root/'config/paper_simulation.json').write_text(canonical_json(self.profile))
        self.hashes={p.name:sha256(p.read_bytes()).hexdigest() for p in (self.root/'config').iterdir()}
    def evidence(self):return self.make(self.root,self.hashes,row().normalized,at=AT,notional_usd='100')
    def test_paper_capital_limits_and_unchanged_real_kyc(self):
        original=(self.root/'config/risk.yaml').read_bytes();risk,execution,profile=self.load(self.root,self.hashes)
        self.assertEqual(Decimal(risk['capital']['virtual_starting_cash_usd']),500)
        self.assertEqual(Decimal(risk['capital']['max_committed_usd']),400)
        self.assertEqual(risk['account_type'],'paper');self.assertEqual(risk['kyc_level']['binance'],'SIMULATED_NO_ACCOUNT')
        self.assertEqual((self.root/'config/risk.yaml').read_bytes(),original);self.assertEqual(yaml.safe_load(original)['kyc_level'],{})
    def test_default_account_path_still_refuses_unknown_kyc(self):
        obj=self.evidence();(self.root/'config/paper_simulation.json').unlink();self.hashes.pop('paper_simulation.json')
        with self.assertRaises(VerificationIntegrityError):_project_policy(self.root,obj,self.hashes)
    def test_explicit_simulation_policy_passes_without_real_account_claim(self):
        obj=self.evidence();_project_policy(self.root,obj,self.hashes);raw=canonical_json(obj)
        s=json.loads(build_verified_stream(view([row()],AT),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(AT)))
        v=s['verifications'][0];self.assertEqual(v['status'],'PASS');self.assertEqual(v['assumptions']['scope'],'ISOLATED_PAPER_SIMULATION')
        self.assertEqual(v['assumptions']['real_account_kyc'],'UNKNOWN');self.assertEqual(v['assumptions']['fees'],'ASSUMED')
    def test_invalid_or_live_profile_rejected(self):
        for key,value in [('mode','LIVE'),('real_orders_enabled',True),('real_account_kyc','VERIFIED'),('fee_source','ACTUAL')]:
            with self.subTest(key=key):
                original=deepcopy(self.profile);self.profile[key]=value;self.write()
                with self.assertRaises(VerificationIntegrityError):self.load(self.root,self.hashes)
                self.profile=original;self.write()
    def test_changed_profile_bytes_cannot_use_old_hash(self):
        self.profile['taker_bps']='1';(self.root/'config/paper_simulation.json').write_text(canonical_json(self.profile))
        with self.assertRaises(VerificationIntegrityError):self.load(self.root,self.hashes)
    def test_unpinned_profile_appearance_cannot_enable_simulation(self):
        self.hashes.pop('paper_simulation.json')
        with self.assertRaises(VerificationIntegrityError):self.load(self.root,self.hashes)
    def test_fee_fx_or_eligibility_cannot_escape_pinned_assumptions(self):
        for section,key,value in [('fees','taker_bps','0'),('fx','usd_per_quote','2'),('availability','kyc_level','REAL_VERIFIED'),('policy','quote_max_age_ms',120000),('fees','source_ref','actual:account')]:
            obj=self.evidence();obj[section][key]=value
            with self.subTest(key=key),self.assertRaises(VerificationIntegrityError):_project_policy(self.root,obj,self.hashes)
    def test_excess_capital_or_unscoped_symbol_cannot_be_simulated(self):
        for section,key,value in [('risk','cash_usd','1000'),('request','venue','bybit'),('request','symbol','ETHUSDT')]:
            obj=self.evidence();obj[section][key]=value
            with self.subTest(key=key),self.assertRaises(VerificationIntegrityError):_project_policy(self.root,obj,self.hashes)
    def test_stale_book_is_not_refreshed_by_evidence_generation(self):
        at=AT+timedelta(seconds=6);obj=self.make(self.root,self.hashes,row().normalized,at=at,notional_usd='100');raw=canonical_json(obj)
        report=json.loads(verify_spot(view([row()],at),evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(at)))
        self.assertEqual(report['status'],'STALE')
    def test_future_execution_cannot_change_decision_and_ledger_uses_500(self):
        obj=self.evidence();raw=canonical_json(obj);decision=view([row()],AT)
        base=build_verified_stream(decision,evidence_json=raw,expected_evidence_sha256=sha256(raw.encode()).hexdigest(),clock=SimulationClock(AT));_,model,_=self.load(self.root,self.hashes)
        yes=json.loads(build_paper_stream(base,view([row(),row(1)],AT+timedelta(seconds=60)),verified_inputs=decision,execution_config=model,initial_cash_usd='500'))
        no=json.loads(build_paper_stream(base,view([row()],AT+timedelta(seconds=60)),verified_inputs=decision,execution_config=model,initial_cash_usd='500'))
        self.assertEqual(yes['decisions'],no['decisions']);self.assertEqual(yes['paper_orders'],no['paper_orders'])
        self.assertEqual(len(yes['paper_fills']),1);self.assertEqual(no['paper_fills'],[])
        self.assertEqual(next(Decimal(x['amount']) for x in yes['ledger_entries'] if x['account']=='equity:virtual-capital'),-500)
        self.assertLess(abs(Decimal(yes['paper_fills'][0]['fee_usd'])-Decimal('0.1')),Decimal('0.00000001'))

class ProfileRestorationTests(unittest.TestCase):
    def test_parent_restores_after_actual_child_timeout(self):
        import subprocess,sys
        from gor.paper.simulation import preserve_run_config
        with tempfile.TemporaryDirectory() as d:
            p=Path(d);(p/'config').mkdir();f=p/'config/verification_inputs.json';f.write_bytes(b'original')
            with self.assertRaises(subprocess.TimeoutExpired):
                with preserve_run_config(p):
                    subprocess.run([sys.executable,'-c',"from pathlib import Path; import time; p=Path(__import__('sys').argv[1]); (p/'config/verification_inputs.json').write_text('changed'); (p/'config/paper_simulation.json').write_text('enabled'); time.sleep(10)",str(p)],timeout=.3)
            self.assertEqual(f.read_bytes(),b'original');self.assertFalse((p/'config/paper_simulation.json').exists())
