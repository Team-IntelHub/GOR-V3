"""Pure integrity tests. PostgreSQL lifecycle coverage is a separate runner."""
import importlib.util
import json
import unittest

from gor.core.canonical import canonical_json
from gor.storage.historical import CONTRACT as SELECTOR


class ManifestTests(unittest.TestCase):
    def setUp(self):
        self.assertIsNotNone(importlib.util.find_spec('gor.storage.input_manifest'),
                             'immutable input manifest API is not implemented')
        from gor.storage import input_manifest
        self.m = input_manifest
        self.context = dict(code_identity='source-sha256:'+'1'*64,
                            dependency_identity='installed-distributions-sha256:'+'2'*64,
                            config_hashes={'sources':'3'*64}, schema_revision='0004_input_manifests',
                            seed=0, fee_schedule_ids=[])
        self.body = dict(contract='gor-frozen-input-manifest-v1', context=self.context,
                         source_priorities={'bybit':0}, canonical_input=canonical_json(dict(
                             contract=SELECTOR, as_of='2026-10-11T12:00:00.000000Z', records=[])))

    def test_empty_capture_is_valid_and_hashes_exact_bytes(self):
        from hashlib import sha256
        draft = self.m.InputDraft(canonical_json(self.body))
        self.m.validate_draft(draft)
        self.assertEqual(draft.manifest_sha256, sha256(draft.canonical_manifest.encode()).hexdigest())

    def test_whitespace_tamper_is_rejected(self):
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(json.dumps(self.body)))

    def test_duplicate_json_keys_rejected(self):
        raw=canonical_json(self.body)
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(raw[:-1]+',"source_priorities":{"bybit":0}}'))

    def test_missing_context_rejected(self):
        del self.body['context']['code_identity']
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(canonical_json(self.body)))

    def test_wrong_selector_contract_rejected(self):
        inner=json.loads(self.body['canonical_input']);inner['contract']='unknown'
        self.body['canonical_input']=canonical_json(inner)
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(canonical_json(self.body)))

    def test_bad_config_digest_rejected(self):
        self.body['context']['config_hashes']['sources']='wrong'
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(canonical_json(self.body)))

    def test_naive_cutoff_rejected(self):
        inner=json.loads(self.body['canonical_input']);inner['as_of']='2026-10-11T12:00:00'
        self.body['canonical_input']=canonical_json(inner)
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(canonical_json(self.body)))

    def test_unknown_envelope_field_rejected(self):
        self.body['published_at']='fictional'
        with self.assertRaises(self.m.ManifestError):
            self.m.validate_draft(self.m.InputDraft(canonical_json(self.body)))

    def test_selected_correction_forks_rejected(self):
        from gor.storage.historical import _prepare, select_inputs, SelectionError
        from tests.m1_05_fixtures import fixture, PRIORITIES, CORRECTION
        for table in ('market_snapshots','klines'):
            with self.subTest(table=table):
                parent=fixture('B',table)
                tips=[fixture('B2',table,supersedes='B'),fixture('fork',table,supersedes='B')]
                with self.assertRaises(SelectionError):
                    select_inputs([parent,*tips],as_of=CORRECTION,source_priorities=PRIORITIES)
                prepared=sorted((_prepare(row,PRIORITIES) for row in tips),key=lambda item:item[1])
                body={**self.body,'source_priorities':PRIORITIES,'canonical_input':canonical_json(dict(
                    contract=SELECTOR,as_of=CORRECTION,records=[r[0] for r in prepared]))}
                with self.assertRaises(self.m.ManifestError):
                    self.m.validate_draft(self.m.InputDraft(canonical_json(body)))


if __name__=='__main__':unittest.main(verbosity=2)
