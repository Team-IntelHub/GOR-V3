"""Exercise the actual repository scanner and GOR verifier/PAPER while offline."""
from dataclasses import replace
from datetime import timedelta
import importlib.util
import json
from hashlib import sha256
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from gor.collectors.binance_stream import body_bytes, receipt
from gor.core.canonical import canonical_json
from gor.discovery.scanner_bridge import run_offline
from gor.normalization.binance_stream import records
from gor.paper.simulation import DEFAULT_PROFILE
from gor.storage.historical import InputRow, COLUMNS, RAW_COLUMNS
from tests.test_rlc_paper_path import AT, packet_for

PAPER_ROOT = Path(__file__).resolve().parents[1]
SCANNER = PAPER_ROOT.parent / "scanner7h" / "scanner7h.py"
SYMBOL = "RLCUSDT"


def fixture(seconds):
    p = packet_for(SYMBOL, 0)
    at = AT + timedelta(seconds=seconds)
    frames = []
    for i, original in enumerate(p["frames"]):
        msg = json.loads(body_bytes(original))
        msg["E"] = int(at.timestamp()*1000)
        if i == len(p["frames"])-1:
            msg["b"].append(["99.95", "20"])
            msg["a"].append(["100.05", "20"])
        frames.append(receipt(json.dumps(msg, separators=(",", ":")).encode(), at))
    p["frames"] = frames
    p["snapshot"]["requested_at"] = p["snapshot"]["received_at"] = p["processed_at"] = at
    ev, snap = records(p, processed_at=at)
    ev["supersedes_event_id"] = None
    key = canonical_json(dict(venue="binance", symbol=SYMBOL, type="spot"))
    return InputRow("market_snapshots", {k: snap[k] for k in COLUMNS["market_snapshots"]},
                    {k: ev[k] for k in RAW_COLUMNS}, key)


class ScannerBridgeTests(unittest.TestCase):
    def setUp(self):
        def forbidden(*args, **kwargs):
            self.fail("offline bridge attempted network access")
        for name in ("socket.socket.connect", "socket.socket.connect_ex", "socket.getaddrinfo"):
            guard = patch(name, side_effect=forbidden)
            guard.start()
            self.addCleanup(guard.stop)
        spec = importlib.util.spec_from_file_location("repo_scanner7h", SCANNER)
        self.scanner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.scanner)
        t = tempfile.TemporaryDirectory()
        self.addCleanup(t.cleanup)
        self.root = Path(t.name)
        config = self.root / "config"
        config.mkdir()
        for name in ("risk.yaml", "execution.yaml"):
            (config/name).write_bytes((PAPER_ROOT/"config"/name).read_bytes())
        (config/"paper_simulation.json").write_text(canonical_json({**DEFAULT_PROFILE,"symbol":SYMBOL}))
        self.hashes = {p.name:sha256(p.read_bytes()).hexdigest() for p in config.iterdir()}
        self.history = [(AT.timestamp()-i*60, 101.5) for i in range(20,0,-1)]
        self.decision = fixture(0)
        self.later = fixture(1)

    def invoke(self, later, *, history=None, decision=True):
        return run_offline(self.scanner, symbol=SYMBOL, history=self.history if history is None else history,
            rule={"step":".001","min_qty":.001,"max_qty":1000,"min_notional":5,"max_notional":10000},
            decision=self.decision if decision else None, later=later,
            root=self.root, config_hashes=self.hashes)

    def test_scanner_candidate_links_to_verifier_order_fill_and_ledger(self):
        r = self.invoke(self.later)
        self.assertEqual(r["status"],"PASS",r)
        self.assertEqual(r["verification_status"],"PASS")
        self.assertEqual(r["paper_outcome"],"FILLED")
        p = json.loads(r["paper_stream"])
        signal, check = p["signals"][0],p["verifications"][0]
        self.assertEqual(signal["features"]["request_signal_id"],r["candidate_id"])
        self.assertEqual(check["verification_id"],r["verification_id"])
        d, o, f = p["decisions"][0],p["paper_orders"][0],p["paper_fills"][0]
        self.assertEqual(d["signal_id"],check["signal_id"])
        self.assertEqual(o["decision_id"],d["decision_id"])
        self.assertEqual(f["order_id"],o["order_id"])
        self.assertEqual(f["quote_snapshot_id"],str(self.later.normalized["snapshot_id"]))
        self.assertEqual(r["paper_counts"],{"orders":1,"fills":1,"ledger":11})
        self.assertTrue(all(x["source_ref"].startswith("paper-order:"+o["order_id"]) for x in p["ledger_entries"]))
        self.assertEqual(r,self.invoke(self.later))

    def test_missing_later_snapshot_refuses_without_paper(self):
        r = self.invoke(None)
        self.assertEqual(r["status"],"REFUSED")
        self.assertEqual(r["reason"],"MISSING_LATER_EXECUTION_SNAPSHOT")
        yes = self.invoke(self.later)
        self.assertEqual(r["candidate_id"],yes["candidate_id"])
        self.assertEqual(r["verified_sha256"],yes["verified_sha256"])
        self.assertEqual(r["paper_counts"],{"orders":0,"fills":0,"ledger":0})
        self.assertNotIn("paper_stream",r)
        self.assertEqual(r["paper_outcome"],"NOT_RUN")

    def test_flat_history_has_no_candidate(self):
        r = self.invoke(self.later,history=[(t,100.0) for t,_ in self.history])
        self.assertEqual((r["status"],r["reason"]),("SKIPPED","no_initial_signal"))
        self.assertNotIn("verification_id",r)

    def test_rejects_missing_decision_and_future_history(self):
        no = self.invoke(self.later,decision=False)
        future = self.invoke(self.later,history=[*self.history,(AT.timestamp()+1,100.0)])
        self.assertEqual(no["reason"],"MISSING_DECISION_SNAPSHOT")
        self.assertEqual(future["reason"],"NON_HISTORICAL_SCANNER_INPUT")

    def test_stale_snapshot_cannot_be_substituted_for_execution(self):
        late = self.invoke(self.decision)
        self.assertEqual(late["reason"],"INVALID_LATER_EXECUTION_TIME")
        self.assertEqual(late["paper_counts"],{"orders":0,"fills":0,"ledger":0})

    def test_one_shot_history_matches_list_including_candidate_id(self):
        expected = self.invoke(self.later)
        self.assertEqual(self.invoke(self.later, history=iter(self.history)), expected)

    def test_missing_bid_or_ask_has_typed_refusal(self):
        decision = self.decision
        for key in ("bid", "ask"):
            with self.subTest(key=key):
                self.decision = replace(decision, normalized={**decision.normalized, key: None})
                result = self.invoke(self.later)
                self.assertEqual((result["status"], result["reason"]), ("REFUSED", "MISSING_DECISION_QUOTE"))
                self.assertEqual(result["paper_outcome"], "NOT_RUN")
                self.assertEqual(result["paper_counts"], {"orders": 0, "fills": 0, "ledger": 0})

    def test_pass_verification_can_end_with_no_fill_before_latency(self):
        r = self.invoke(fixture(0.1))
        self.assertEqual((r["status"], r["verification_status"]), ("PASS", "PASS"))
        self.assertEqual(r["paper_outcome"], "NO_FILL")
        self.assertEqual(r["paper_terminal_status"], "NO_FILL")
        self.assertEqual((r["paper_counts"]["orders"], r["paper_counts"]["fills"]), (1, 0))
        self.assertIn("NO_FILL", {e["status"] for e in json.loads(r["paper_stream"])["order_events"]})
