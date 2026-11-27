"""Coordinator policy binding; modifies only its own isolated test artifact copy."""
import json
from pathlib import Path
import unittest
from copy import deepcopy
from unittest.mock import patch
import yaml
from gor.storage.safety_run import runtime_context
from gor.core.canonical import canonical_json
from gor.verification.frozen import verification_context
from gor.verification.spot import VerificationIntegrityError
from tests.verifier_fixtures import evidence

ROOT=Path(__file__).resolve().parents[1]

class ProjectPolicyTests(unittest.TestCase):
    def setUp(self):
        # Only the original and this task's explicitly isolated exports may be edited.
        self.assertIn(ROOT.parent, [Path('/var/lib/wkb-remote/gor-m105-verifier-20261011-work'),
                                   Path('/var/lib/wkb-remote/gor-m105-strategy-20261012-work'),
                                   Path('/var/lib/wkb-remote/gor-m105-performance-20261012-work'),
                                   Path('/var/lib/wkb-remote/gor-m105-binance-20261012-work'),
                                   Path('/var/lib/wkb-remote/gor-m105-stream-20261012-work'),
                                   Path('/var/lib/wkb-remote/gor-m105-simulation-20261012-work'),
                                   Path('/workspace/scratch/7cb6e8befa3b')])
        self.path=ROOT/'config/verification_inputs.json'
        self.original=self.path.read_bytes() if self.path.exists() else None
        self.addCleanup(self.restore)
    def restore(self):
        if self.original is None:self.path.unlink(missing_ok=True)
        else:self.path.write_bytes(self.original)
    def test_reserve_override_rejected_by_coordinator(self):
        x=evidence();x['policy']['min_cash_reserve_usd']='0'
        self.path.write_text(canonical_json(x))
        with self.assertRaises(VerificationIntegrityError):verification_context(ROOT)
    def test_participation_override_rejected_by_coordinator(self):
        x=evidence();x['policy']['participation_cap']='1'
        self.path.write_text(canonical_json(x))
        with self.assertRaises(VerificationIntegrityError):verification_context(ROOT)
    def test_unconfigured_project_kyc_rejected(self):
        self.path.write_text(canonical_json(evidence()))
        with self.assertRaises(VerificationIntegrityError):verification_context(ROOT)
    def test_policy_aba_cannot_validate_unpinned_kyc(self):
        self.path.write_text(canonical_json(evidence()))
        context=runtime_context(ROOT)
        riskpath=ROOT/'config/risk.yaml'
        alternate=yaml.safe_load(riskpath.read_text())
        alternate['kyc_level']={'bybit':'synthetic-verified'}
        original_read=Path.read_text
        def changed_read(path,*args,**kwargs):
            if path==riskpath:return yaml.safe_dump(alternate)
            return original_read(path,*args,**kwargs)
        # Context hashes A, old validation sees B, final bytes read sees A.
        with patch('gor.verification.frozen.runtime_context',return_value=context),patch.object(Path,'read_text',changed_read):
            with self.assertRaises(VerificationIntegrityError):verification_context(ROOT)

if __name__=='__main__':unittest.main(verbosity=2)
