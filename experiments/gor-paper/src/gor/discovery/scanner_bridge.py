"""Offline-only composition of scanner, spot verifier and PAPER engine.

This is not a service, detector publication, or authorization boundary.
The scanner is a trusted repository module supplied by the offline runner.
Inputs must already be normalized, provenance-bearing order-book rows.
No venue calls or database writes are performed here.
"""
from datetime import timedelta
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path

from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.core.ids import deterministic_id
from gor.core.instruments import instrument
from gor.paper.entry import build_paper_stream
from gor.paper.simulation import entry_evidence, load_settings
from gor.storage.historical import select_inputs
from gor.storage.input_manifest import FrozenInputs
from gor.verification.frozen import _project_policy
from gor.verification.persistence import build_verified_stream

VERSION = "offline-scanner-paper-bridge-v1"


def _hash(text: str) -> str:
    return sha256(text.encode("utf-8")).hexdigest()


def _freeze(rows, at, purpose):
    selection = select_inputs(rows, as_of=at, source_priorities={"binance": 50})
    # Explicitly local replay identity; no persisted manifest is claimed.
    key = f"{VERSION}:{purpose}"
    manifest = _hash(canonical_json({"run": key, "input": selection.input_sha256}))
    return FrozenInputs(key, manifest, selection)


def _belongs(row, identity, instrument_id):
    n = row.normalized
    return (row.table == "market_snapshots" and n["kind"] == "orderbook"
            and n["instrument_id"] == instrument_id
            and n["attributes"]["base_asset"] == identity["base_asset"]
            and n["attributes"]["quote_ccy"] == identity["quote_asset"])


def run_offline(scanner, *, symbol, history, rule, decision, later, root, config_hashes):
    """Run the actual scanner first; the caller cannot supply a ready candidate.

    history contains preceding quote midpoints as (Unix seconds, price) pairs.
    The current midpoint comes from the same decision row used by the verifier.
    The profile/config hashes pin the virtual capital and risk policy.
    """
    def stop(status, reason, **detail):
        return dict(status=status, reason=reason, paper_outcome="NOT_RUN",
                    paper_counts={"orders": 0, "fills": 0, "ledger": 0}, **detail)

    risk, execution, profile = load_settings(root, config_hashes)
    if not profile or profile["mode"] != "PAPER_ONLY" or profile["real_orders_enabled"] is not False:
        return stop("REFUSED", "PAPER_ONLY_PROFILE_REQUIRED")
    if profile["symbol"] != symbol:
        return stop("REFUSED", "PROFILE_SYMBOL_MISMATCH")
    identity = instrument(symbol)
    iid = deterministic_id("instrument", dict(venue=identity["venue"], symbol=symbol, type=identity["instrument_type"]))
    if decision is None:
        return stop("REFUSED", "MISSING_DECISION_SNAPSHOT")
    if not _belongs(decision, identity, iid):
        return stop("REFUSED", "DECISION_INSTRUMENT_MISMATCH")
    n = decision.normalized
    at = n["available_at"]
    if n["source_event_at"] is None or n["source_event_at"] > at:
        return stop("REFUSED", "INVALID_DECISION_EVENT_TIME")
    now = at.timestamp()
    # Materialize once: validation must not consume a one-shot iterator.
    try:
        preceding = []
        for epoch, price in history:
            if isinstance(epoch, bool) or isinstance(price, bool):
                raise ValueError("boolean history")
            if not (isfinite(epoch) and isfinite(price) and price > 0):
                raise ValueError("invalid history")
            preceding.append((float(epoch), float(price)))
    except (TypeError, ValueError, OverflowError):
        return stop("REFUSED", "INVALID_SCANNER_HISTORY")
    if any(epoch >= now for epoch, _ in preceding):
        return stop("REFUSED", "NON_HISTORICAL_SCANNER_INPUT")
    if n.get("bid") is None or n.get("ask") is None:
        return stop("REFUSED", "MISSING_DECISION_QUOTE")
    try:
        bid, ask = Decimal(n["bid"]), Decimal(n["ask"])
    except (TypeError, ValueError, InvalidOperation):
        return stop("REFUSED", "INVALID_DECISION_QUOTE")
    if not (bid.is_finite() and ask.is_finite() and 0 < bid < ask):
        return stop("REFUSED", "INVALID_DECISION_QUOTE")
    scan_history = [*preceding, (now, float((bid + ask) / 2))]
    quote = {"bidPrice": str(bid), "askPrice": str(ask)}
    # Fixed allocation/fees are simulation assumptions, not a trading instruction.
    capital = Decimal(profile["initial_cash_usd"])
    result = scanner.evaluate(symbol, scan_history, quote, rule, now, float(capital))
    if result["reason"] != "net_candidate":
        return stop("SKIPPED", result["reason"])
    if result.get("symbol") != symbol or result.get("epoch") != now:
        return stop("REFUSED", "SCANNER_IDENTITY_MISMATCH")

    origin = dict(version=VERSION, scanner_sha256=sha256(Path(scanner.__file__).read_bytes()).hexdigest(),
                  symbol=symbol, observed_at=at, event_id=str(n["event_id"]), snapshot_id=str(n["snapshot_id"]),
                  history_sha256=_hash(canonical_json([[repr(t), repr(p)] for t, p in scan_history])),
                  scanner_config_sha256=_hash(canonical_json({k: str(v) for k, v in scanner.CONFIG.items()})),
                  profile_sha256=config_hashes["paper_simulation.json"],
                  rule={k: str(v) for k, v in rule.items()})
    candidate_id = str(deterministic_id("signal", origin))
    trace = dict(candidate_id=candidate_id, origin=json.loads(canonical_json(origin)))
    notional = str(capital * Decimal(str(scanner.CONFIG["order_share"])))
    obj = entry_evidence(root, config_hashes, n, at=at, notional_usd=notional)
    obj["request"]["signal_id"] = candidate_id
    _project_policy(root, obj, config_hashes)
    raw = canonical_json(obj)
    decision_inputs = _freeze([decision], at, "decision")
    verified = build_verified_stream(decision_inputs, evidence_json=raw,
                                    expected_evidence_sha256=_hash(raw), clock=SimulationClock(at))
    rows = json.loads(verified)
    signal, check = rows["signals"][0], rows["verifications"][0]
    if signal["features"]["request_signal_id"] != candidate_id or check["signal_id"] != signal["signal_id"]:
        raise ValueError("verifier output lost candidate identity")
    trace.update(core_signal_id=signal["signal_id"], verification_id=check["verification_id"],
                 verification_status=check["status"], verified_sha256=_hash(verified))
    if check["status"] != "PASS":
        return stop("REFUSED", "VERIFIER_" + check["status"], **trace)
    if later is None:
        return stop("REFUSED", "MISSING_LATER_EXECUTION_SNAPSHOT", **trace)
    cutoff = at + timedelta(seconds=execution["order_ttl_seconds"])
    if not _belongs(later, identity, iid):
        return stop("REFUSED", "EXECUTION_INSTRUMENT_MISMATCH", **trace)
    m = later.normalized
    if not (m["source_event_at"] and at < m["source_event_at"] <= m["available_at"] <= cutoff):
        return stop("REFUSED", "INVALID_LATER_EXECUTION_TIME", **trace)
    paper = build_paper_stream(verified, _freeze([decision, later], cutoff, "execution"),
                               verified_inputs=decision_inputs, execution_config=execution,
                               initial_cash_usd=profile["initial_cash_usd"])
    p = json.loads(paper)
    if any(d["signal_id"] != signal["signal_id"] for d in p["decisions"]):
        raise ValueError("PAPER decision lost verifier identity")
    terminals = [e["status"] for e in p["order_events"] if e["status"] in {"FILLED", "NO_FILL", "EXPIRED"}]
    if len(terminals) != 1:
        raise ValueError("PAPER did not return one terminal order outcome")
    terminal = terminals[0]
    outcome = "PARTIAL_FILL" if terminal == "EXPIRED" and p["paper_fills"] else terminal
    return dict(status="PASS", reason=None, **trace, paper_outcome=outcome, paper_terminal_status=terminal,
                paper_sha256=_hash(paper), paper_stream=paper,
                paper_counts=dict(orders=len(p["paper_orders"]), fills=len(p["paper_fills"]), ledger=len(p["ledger_entries"])))
