import copy
from datetime import timedelta, timezone
from decimal import Decimal, localcontext
import itertools
import unittest
from uuid import uuid5

from gor.storage.historical import SelectionError, select_inputs, read_inputs
from tests.m1_05_fixtures import (ARRIVAL, CORRECTION, CUT, NS, PRIORITIES, fixture, reference)

TABLES = ("market_snapshots", "klines")


def select(rows, at=CUT):
    return select_inputs(rows, as_of=at, source_priorities=PRIORITIES)


def ids(result):
    return [r["normalized"]["event_id"] for r in result.records]


class HistoricalTests(unittest.TestCase):
    def test_LA01_LA02_late_stored_but_old_selected_input_unchanged(self):
        for table in TABLES:
            with self.subTest(table=table):
                a, c, b, correction = reference(table)
                rows = [a, c, b, correction]
                before = copy.deepcopy(rows)
                self.assertEqual(select([a, c]).canonical_input, select(rows).canonical_input)
                self.assertEqual(ids(select(rows)), [str(a.raw["event_id"]), str(c.raw["event_id"])])
                self.assertEqual(rows, before)

    def test_LA03_exact_visibility_boundary(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = reference(table)
                late = str(rows[2].raw["event_id"])
                self.assertNotIn(late, ids(select(rows, ARRIVAL - timedelta(microseconds=1))))
                self.assertIn(late, ids(select(rows, ARRIVAL)))

    def test_LA04_delayed_correction_preserves_old_hash(self):
        for table in TABLES:
            with self.subTest(table=table):
                a, c, b, correction = reference(table)
                for at in [CUT, ARRIVAL, CORRECTION - timedelta(microseconds=1)]:
                    self.assertEqual(select([a, c, b], at).input_sha256,
                                     select([a, c, b, correction], at).input_sha256)
                after = ids(select([a, c, b, correction], CORRECTION))
                self.assertNotIn(str(b.raw["event_id"]), after)
                self.assertIn(str(correction.raw["event_id"]), after)

    def test_MUT01_source_time_leakage_negative_control(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = reference(table)[:3]
                wrong = {str(r.raw["event_id"]) for r in rows if r.raw["source_event_at"] <= CUT}
                actual = set(ids(select(rows)))
                self.assertIn(str(rows[2].raw["event_id"]), wrong - actual)

    def test_each_visibility_clock_is_required(self):
        for table, field in itertools.product(TABLES, ["normalized", "raw_available", "received"]):
            with self.subTest(table=table, field=field):
                row = fixture("A", table)
                if field == "normalized":
                    row.normalized["available_at"] = ARRIVAL
                elif field == "raw_available":
                    row.raw["available_at"] = ARRIVAL
                else:
                    row.raw.update(received_at=ARRIVAL, available_at=ARRIVAL)
                self.assertEqual(ids(select([row])), [])
                self.assertEqual(len(ids(select([row], ARRIVAL))), 1)

    def test_normalizer_processing_lag_delays_correction(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = reference(table)
                later = CORRECTION + timedelta(minutes=3)
                rows[3].normalized["available_at"] = later
                self.assertIn(str(rows[2].raw["event_id"]), ids(select(rows, CORRECTION)))
                self.assertNotIn(str(rows[2].raw["event_id"]), ids(select(rows, later)))

    def test_kline_closure_boundary(self):
        row = fixture("A", "klines")
        row.normalized.update(open_time=CUT - timedelta(minutes=1), close_time=CUT, available_at=CUT)
        self.assertEqual(ids(select([row], CUT - timedelta(microseconds=1))), [])
        self.assertEqual(len(ids(select([row], CUT))), 1)
        row.normalized["available_at"] = CUT - timedelta(seconds=1)
        with self.assertRaisesRegex(SelectionError, "closure"):
            select([row])

    def test_all_arrival_permutations_have_same_input_hash(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = reference(table)
                for at in [CUT, ARRIVAL, CORRECTION]:
                    hashes = {select(order, at).input_sha256 for order in itertools.permutations(rows)}
                    self.assertEqual(len(hashes), 1)

    def test_equivalent_timezone_cutoffs(self):
        shifted = CUT.astimezone(timezone(timedelta(hours=3)))
        self.assertEqual(select(reference(TABLES[0])).canonical_input,
                         select(reference(TABLES[0]), shifted).canonical_input)

    def test_invalid_cutoffs(self):
        for bad in [CUT.replace(tzinfo=None), "2026-10-09T12:02:00Z", None, 1.0]:
            with self.subTest(cutoff=bad), self.assertRaises(SelectionError):
                select([], bad)

    def test_invalid_record_timestamps(self):
        for table in TABLES:
            for owner, key in [("raw", "received_at"), ("raw", "available_at"),
                               ("raw", "source_event_at"), ("normalized", "available_at")]:
                row = fixture("A", table)
                getattr(row, owner)[key] = CUT.replace(tzinfo=None)
                with self.subTest(table=table, owner=owner, key=key), self.assertRaises(SelectionError):
                    select([row])
        row = fixture("A", "klines")
        row.normalized["open_time"] = CUT.replace(tzinfo=None)
        with self.assertRaises(SelectionError):
            select([row])

    def test_no_inferred_same_instrument_or_same_bar_correction(self):
        for table in TABLES:
            with self.subTest(table=table):
                rows = reference(table)[:3]
                self.assertEqual(len(ids(select(rows, ARRIVAL))), 3)

    def test_broken_chain_fails_only_once_correction_eligible(self):
        for table in TABLES:
            row = fixture("B2", table, supersedes="missing")
            with self.subTest(table=table):
                self.assertEqual(ids(select([row])), [])
                with self.assertRaisesRegex(SelectionError, "predecessor missing"):
                    select([row], CORRECTION)

    def test_fork_rejected_at_eligibility_boundary(self):
        for table in TABLES:
            rows = reference(table) + [fixture("fork", table, supersedes="B")]
            with self.subTest(table=table):
                self.assertEqual(len(ids(select(rows, ARRIVAL))), 3)
                with self.assertRaisesRegex(SelectionError, "fork"):
                    select(rows, CORRECTION)

    def test_cycle_and_self_link_rejected(self):
        for table in TABLES:
            a, b = fixture("B2", table), fixture("cycle", table)
            a.raw["supersedes_event_id"] = b.raw["event_id"]
            b.raw["supersedes_event_id"] = a.raw["event_id"]
            with self.subTest(table=table), self.assertRaisesRegex(SelectionError, "cyclic"):
                select([a, b], CORRECTION)
            a.raw["supersedes_event_id"] = a.raw["event_id"]
            with self.assertRaisesRegex(SelectionError, "cyclic"):
                select([a], CORRECTION)

    def test_transitive_chain_removes_all_ancestors(self):
        for table in TABLES:
            rows = reference(table)
            last = fixture("B3", table, supersedes="B2")
            rows.append(last)
            with self.subTest(table=table):
                self.assertEqual(ids(select(rows, CORRECTION)),
                                 [str(r.raw["event_id"]) for r in [rows[0], rows[1], last]])

    def test_incompatible_correction_identity_rejected(self):
        for table, mismatch in itertools.product(TABLES, ["instrument", "provider", "kind_or_bar"]):
            b, correction = reference(table)[2:]
            if mismatch == "instrument":
                correction.raw["instrument_id"] = correction.normalized["instrument_id"] = uuid5(NS, "other")
            elif mismatch == "provider":
                correction.raw["provider"] = "other"
            elif table == "klines":
                correction.normalized["open_time"] -= timedelta(minutes=1)
                correction.normalized["close_time"] -= timedelta(minutes=1)
            else:
                correction.raw["event_kind"] = correction.normalized["kind"] = "orderbook"
            with self.subTest(table=table, mismatch=mismatch), self.assertRaisesRegex(SelectionError, "identity"):
                select_inputs([b, correction], as_of=CORRECTION, source_priorities={"bybit": 10, "other": 20})

    def test_backwards_correction_visibility_rejected(self):
        b, correction = reference("market_snapshots")[2:]
        b.normalized["available_at"] = CORRECTION + timedelta(seconds=1)
        with self.assertRaisesRegex(SelectionError, "precedes predecessor"):
            select([b, correction], CORRECTION + timedelta(seconds=1))

    def test_ambiguous_normalized_versions_rejected(self):
        for table in TABLES:
            a = fixture("A", table)
            duplicate = copy.deepcopy(a)
            key = "snapshot_id" if table == "market_snapshots" else "kline_id"
            duplicate.normalized[key] = uuid5(NS, "another-normalizer-version")
            with self.subTest(table=table), self.assertRaisesRegex(SelectionError, "normalized versions"):
                select([a, duplicate])

    def test_exact_duplicate_is_idempotent_but_ordering_collision_rejected(self):
        a = fixture("A")
        self.assertEqual(select([a]).canonical_input, select([a, copy.deepcopy(a)]).canonical_input)
        other = copy.deepcopy(a)
        other.raw["event_id"] = other.normalized["event_id"] = uuid5(NS, "collision")
        other.normalized["snapshot_id"] = uuid5(NS, "collision-snapshot")
        with self.assertRaisesRegex(SelectionError, "ordering tie"):
            select([a, other])

    def test_ties_use_spec_payload_hash_not_arrival_order(self):
        a, c = fixture("A"), fixture("C")
        a.normalized["available_at"] = c.normalized["available_at"]
        expected = [str(r.raw["event_id"]) for r in sorted([a, c], key=lambda r: r.raw["payload_sha256"])]
        self.assertEqual(ids(select([c, a])), expected)

    def test_float_nested_float_and_precision_loss_rejected(self):
        for value in [1.2, Decimal("1.0000000000001"), Decimal("NaN"), Decimal("1e18")]:
            a = fixture("A")
            a.normalized["bid"] = value
            with self.subTest(value=value), self.assertRaises(SelectionError):
                select([a])
        a = fixture("A")
        a.normalized["attributes"] = {"nested": [1.2]}
        with self.assertRaises(SelectionError):
            select([a])

    def test_fixed_scale_full_numeric_range_and_context_independence(self):
        a = fixture("A")
        a.normalized["bid"] = a.normalized["ask"] = Decimal("999999999999999999.123456789012")
        normal = select([a])
        with localcontext() as context:
            context.prec = 6
            self.assertEqual(normal.canonical_input, select([a]).canonical_input)
        self.assertIn('"bid":"999999999999999999.123456789012"', normal.canonical_input)
        self.assertIn('"volume_24h":"3.000000000000"', normal.canonical_input)

    def test_technical_ingestion_time_excluded_and_result_is_immutable(self):
        a = fixture("A")
        before = select([a])
        a.raw["ingested_at"] = CORRECTION
        a.raw["linked_at"] = CORRECTION
        self.assertEqual(before.input_sha256, select([a]).input_sha256)
        view = before.records
        view.clear()
        self.assertEqual(len(before.records), 1)
        self.assertNotIn("decision", before.canonical_input)

    def test_explicit_priority_and_raw_identity_required(self):
        a = fixture("A")
        with self.assertRaises(SelectionError):
            select_inputs([a], as_of=CUT, source_priorities={})
        a.raw["instrument_id"] = uuid5(NS, "wrong")
        with self.assertRaisesRegex(SelectionError, "identity"):
            select([a])

    def test_adapter_rejects_read_committed_before_reading_tables(self):
        class Connection:
            autocommit = False
            def execute(self, statement):
                self.statement = statement
                return self
            def fetchone(self):
                return ("read committed",)
        connection = Connection()
        with self.assertRaisesRegex(SelectionError, "REPEATABLE READ"):
            read_inputs(connection, as_of=CUT, source_priorities=PRIORITIES)
        self.assertEqual(connection.statement, "SHOW transaction_isolation")


if __name__ == "__main__":
    unittest.main(verbosity=2)

