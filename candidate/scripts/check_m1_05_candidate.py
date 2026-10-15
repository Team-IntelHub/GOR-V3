"""Run candidate/regression tests and save local review evidence (stdlib only)."""
import hashlib
import io
import json
from pathlib import Path
import platform
import sys
import unittest

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]
MODULES = ["tests.test_m1_05_historical", "tests.test_m1_05_transaction_guard", "scripts.test_m1_03_normalization", "tests.test_m1_05_postgres"]


class RecordedResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.success_ids = []

    def addSuccess(self, test):
        self.success_ids.append(test.id())
        super().addSuccess(test)


def main():
    provenance = json.loads((ROOT / "PROVENANCE.json").read_text())
    changed = [name for name, digest in provenance["source_files_sha256"].items()
               if hashlib.sha256((ROOT / name).read_bytes()).hexdigest() != digest]
    if changed:
        raise SystemExit("Original export was modified: " + ", ".join(changed))
    output = io.StringIO()
    suite = unittest.defaultTestLoader.loadTestsFromNames(MODULES)
    result = unittest.TextTestRunner(stream=output, verbosity=2, resultclass=RecordedResult).run(suite)
    pg_skips = sum("PostgreSQLHistoricalTests" in test.id() for test, _ in result.skipped)
    pg_passes = sum("PostgreSQLHistoricalTests" in name for name in result.success_ids)
    pg_failures = sum("PostgreSQLHistoricalTests" in test.id() for test, _ in result.failures + result.errors)
    report = {
        "task_id": "GOR-CODEX-20261011-03", "candidate_status": "PASS" if result.wasSuccessful() else "FAIL",
        "operational_m1_05_acceptance": "NOT_RUN", "detector_decision_replay": "NOT_RUN",
        "durable_publication_availability": "NOT_PROVEN", "canonical_git_head": None,
        "declared_export_revision": provenance["declared_revision"], "python_version": platform.python_version(),
        "command": "PYTHONDONTWRITEBYTECODE=1 python3 scripts/check_m1_05_candidate.py",
        "working_directory": str(ROOT), "modules": MODULES,
        "tests_run_including_skips": result.testsRun,
        "passed": len(result.success_ids),
        "skipped": len(result.skipped), "failures": len(result.failures), "errors": len(result.errors),
        "postgres_integration": "PASS" if pg_passes == 16 and not pg_skips and not pg_failures else ("FAIL" if pg_failures else "NOT_RUN"),
        "postgres_tests_passed": pg_passes,
        "postgres_tests_skipped": pg_skips, "unchanged_original_files": len(provenance["source_files_sha256"]),
        "exit_code": 0 if result.wasSuccessful() else 1,
    }
    folder = ROOT / "evidence" / "M1-05-candidate"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "validation.log").write_text(output.getvalue())
    (folder / "validation.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return report["exit_code"]


if __name__ == "__main__":
    raise SystemExit(main())

