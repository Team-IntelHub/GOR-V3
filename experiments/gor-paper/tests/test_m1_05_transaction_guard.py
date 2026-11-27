"""Review regression: isolation setting alone is insufficient in autocommit.

Connection double is deliberately transport-only; this is not PostgreSQL evidence.
"""
import unittest
from gor.storage.historical import SelectionError, read_inputs
from tests.m1_05_fixtures import CUT, PRIORITIES


class EmptyCursor:
    description = []

    def fetchone(self):
        return ('repeatable read',)

    def fetchall(self):
        return []


class Connection:
    def __init__(self, autocommit):
        self.autocommit = autocommit
        self.statements = []

    def execute(self, statement, *args):
        self.statements.append(statement)
        return EmptyCursor()


class TransactionGuardTests(unittest.TestCase):
    def test_autocommit_rejected_before_any_sql(self):
        conn = Connection(autocommit=True)
        with self.assertRaisesRegex(SelectionError, 'autocommit'):
            read_inputs(conn, as_of=CUT, source_priorities=PRIORITIES)
        self.assertEqual(conn.statements, [])

    def test_explicit_transaction_can_read_empty_snapshot(self):
        conn = Connection(autocommit=False)
        result = read_inputs(conn, as_of=CUT, source_priorities=PRIORITIES)
        self.assertEqual(result.records, [])


if __name__ == '__main__':
    unittest.main()
