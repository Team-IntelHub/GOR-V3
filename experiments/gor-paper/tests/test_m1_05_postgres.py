"""Opt-in integration tests for an EXISTING, dedicated gor_m1_05_test database.

No migrations, DDL, services, grants, commits or operational gor access. Every
fixture transaction rolls back. Tests require the actual 0001+0002 schema already
installed by its owner, psycopg3, a DSN and an explicit fixture opt-in. A configured
connection is never used for fixtures until its actual database name is checked.
"""
from datetime import timedelta
from decimal import Decimal
import json
import os
import unittest

from gor.storage.historical import COLUMNS, SelectionError, read_inputs, select_inputs
from tests.m1_05_fixtures import (ARRIVAL, CORRECTION, CUT, IID, PRIORITIES, fixture, reference)

try:
    import psycopg
    from psycopg import IsolationLevel
    from psycopg.types.json import Jsonb, set_json_loads
except ImportError:
    psycopg = None

ENABLED = (psycopg is not None and bool(os.environ.get("GOR_M105_TEST_DSN"))
           and os.environ.get("GOR_M105_TEST_ALLOW_FIXTURES") == "isolated-gor-m1-05-fixtures")


@unittest.skipUnless(ENABLED, "NOT_RUN: psycopg3 + dedicated test DSN + explicit fixture opt-in required")
class PostgreSQLHistoricalTests(unittest.TestCase):
    def setUp(self):
        try:
            self.conn = psycopg.connect(os.environ["GOR_M105_TEST_DSN"], connect_timeout=5)
        except Exception:
            raise AssertionError("dedicated PostgreSQL connection failed; connection details suppressed") from None
        self.addCleanup(self.conn.close)
        self.addCleanup(self.conn.rollback)
        self.conn.isolation_level = IsolationLevel.REPEATABLE_READ
        set_json_loads(lambda data: json.loads(data, parse_float=Decimal), self.conn)
        name, schema = self.conn.execute("SELECT current_database(), current_schema()").fetchone()
        self.assertEqual(name, "gor_m1_05_test", "refusing fixtures outside dedicated database")
        self.assertEqual(schema, "public")
        version = self.conn.execute("SELECT version_num FROM public.alembic_version").fetchall()
        self.assertEqual(version, [("0002_raw_observations",)])
        for table, columns in COLUMNS.items():
            actual = self.conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name=%s",
                (table,)).fetchall()
            self.assertEqual({r[0] for r in actual}, set(columns))
        raw_columns = self.conn.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='public' AND table_name='raw_events'"
        ).fetchall()
        self.assertTrue({"available_at", "supersedes_event_id", "content_sha256", "first_observation_id"}
                        <= {r[0] for r in raw_columns})
        # Tests assume an empty dedicated input dataset; preserve any existing work.
        counts = self.conn.execute("SELECT (SELECT count(*) FROM public.instruments), "
                                   "(SELECT count(*) FROM public.raw_events), "
                                   "(SELECT count(*) FROM public.market_snapshots), "
                                   "(SELECT count(*) FROM public.klines)").fetchone()
        self.assertEqual(counts, (0, 0, 0, 0), "refusing nonempty dedicated test input tables")
        self.conn.execute("INSERT INTO public.instruments "
                          "(instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) "
                          "VALUES (%s,'bybit','BTCUSDT','spot','BTC','USDT')", (IID,))

    def insert(self, row, name, *, raw=True, normalized=True):
        if raw:
            record = dict(row.raw, payload=Jsonb({"fixture": name, "table": row.table}),
                          schema_version="synthetic-m1-05", collector_version="candidate-test-1",
                          market_type="spot", symbol="BTCUSDT", content_sha256=row.raw["payload_sha256"])
            self._insert("raw_events", record)
        if normalized:
            record = {k: Jsonb(v) if k in {"depth", "attributes"} and v is not None else v
                      for k, v in row.normalized.items()}
            self._insert(row.table, record)

    def _insert(self, table, record):
        self.assertIn(table, {"raw_events", "market_snapshots", "klines"})
        # Identifiers are internal fixture/schema constants, never a DSN or user text.
        columns = ",".join(record)
        placeholders = ",".join(["%s"] * len(record))
        self.conn.execute(f"INSERT INTO public.{table} ({columns}) VALUES ({placeholders})", tuple(record.values()))

    def read(self, at):
        return read_inputs(self.conn, as_of=at, source_priorities=PRIORITIES)

    def exercise(self, table, scenario):
        a, c, b, correction = reference(table)
        self.insert(a, "A")
        self.insert(c, "C")
        baseline = self.read(CUT)
        if scenario == "late_and_correction":
            self.insert(b, "B")
            self.assertEqual(baseline.input_sha256, self.read(CUT).input_sha256)
            arrived = self.read(ARRIVAL)
            self.assertEqual(len(arrived.records), 3)
            self.assertEqual(len(self.read(ARRIVAL - timedelta(microseconds=1)).records), 2)
            self.insert(correction, "B2")
            self.assertEqual(baseline.input_sha256, self.read(CUT).input_sha256)
            self.assertEqual(arrived.input_sha256, self.read(ARRIVAL).input_sha256)
            ids = [r["raw"]["event_id"] for r in self.read(CORRECTION).records]
            self.assertNotIn(str(b.raw["event_id"]), ids)
            self.assertIn(str(correction.raw["event_id"]), ids)
            count = self.conn.execute(f"SELECT count(*) FROM public.{table}").fetchone()[0]
            self.assertEqual(count, 4)  # no original was overwritten
        elif scenario in {"normalization_lag", "raw_lag"}:
            if scenario == "normalization_lag":
                b.normalized["available_at"] = CORRECTION
            else:
                b.raw["available_at"] = CORRECTION
            self.insert(b, "B")
            self.assertEqual(len(self.read(ARRIVAL).records), 2)
            self.assertEqual(len(self.read(CORRECTION).records), 3)
        elif scenario == "correction_normalization_lag":
            self.insert(b, "B")
            correction.normalized["available_at"] = CORRECTION + timedelta(minutes=1)
            self.insert(correction, "B2")
            self.assertIn(str(b.raw["event_id"]), [r["raw"]["event_id"] for r in self.read(CORRECTION).records])
            self.assertNotIn(str(b.raw["event_id"]), [r["raw"]["event_id"] for r in self.read(correction.normalized["available_at"]).records])
        elif scenario == "fork":
            self.insert(b, "B")
            self.insert(correction, "B2")
            fork = fixture("fork", table, supersedes="B")
            self.insert(fork, "fork")
            self.assertEqual(baseline.input_sha256, self.read(CUT).input_sha256)
            with self.assertRaisesRegex(SelectionError, "fork"):
                self.read(CORRECTION)
        elif scenario == "missing_normalized_predecessor":
            self.insert(b, "B", normalized=False)
            self.insert(correction, "B2")
            self.assertEqual(baseline.input_sha256, self.read(CUT).input_sha256)
            with self.assertRaisesRegex(SelectionError, "predecessor missing"):
                self.read(CORRECTION)
        elif scenario == "sql_source_time_negative_control":
            self.insert(b, "B")
            wrong = self.conn.execute(f"SELECT n.event_id FROM public.{table} n "
                                      "JOIN public.raw_events r USING (event_id) WHERE r.source_event_at <= %s", (CUT,)).fetchall()
            self.assertIn(b.raw["event_id"], {r[0] for r in wrong})
            self.assertNotIn(str(b.raw["event_id"]), [r["raw"]["event_id"] for r in self.read(CUT).records])
        elif scenario == "mixed_tables_and_reverse_normalization":
            self.insert(b, "B", normalized=False)
            self.insert(correction, "B2", normalized=False)
            self.insert(correction, "B2", raw=False)
            self.insert(b, "B", raw=False)
            other_table = "klines" if table == "market_snapshots" else "market_snapshots"
            other = fixture("A", other_table)
            self.insert(other, "A")
            expected = select_inputs([other, correction, b, c, a], as_of=CORRECTION, source_priorities=PRIORITIES)
            self.assertEqual(self.read(CORRECTION).canonical_input, expected.canonical_input)
        else:
            self.fail("unknown scenario")


def _case(table, scenario):
    def test(self):
        self.exercise(table, scenario)
    return test


for _table in ("market_snapshots", "klines"):
    for _scenario in ("late_and_correction", "normalization_lag", "raw_lag", "correction_normalization_lag",
                      "fork", "missing_normalized_predecessor", "sql_source_time_negative_control",
                      "mixed_tables_and_reverse_normalization"):
        setattr(PostgreSQLHistoricalTests, "test_" + _table + "_" + _scenario, _case(_table, _scenario))


if __name__ == "__main__":
    unittest.main(verbosity=2)
