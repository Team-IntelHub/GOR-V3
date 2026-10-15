"""Verify imported bytes and run bounded offline regressions, with no services."""
import hashlib
import json
from pathlib import Path, PurePosixPath
import sys
import unittest

ROOT = Path(__file__).resolve().parent
sys.dont_write_bytecode = True
sys.path[:0] = [str(ROOT / "src"), str(ROOT)]
manifest = json.loads((ROOT / "IMPORT_MANIFEST.json").read_text())
errors = []
for item in manifest["files"]:
    relative = PurePosixPath(item["path"])
    if relative.is_absolute() or ".." in relative.parts:
        errors.append(f"Unsafe manifest path: {relative}")
        continue
    path = ROOT / relative
    if path.is_symlink() or not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != item["sha256"]:
        errors.append(f"Imported file mismatch: {relative}")
if errors:
    raise SystemExit("\n".join(errors))
print(f"PASS: {len(manifest['files'])} imported file SHA256 matches", flush=True)
print("Historical check_m1_05_candidate.py targets an earlier checkpoint; see README_IMPORT_BG.md.", flush=True)
modules = ["tests.test_m1_05_historical", "tests.test_m1_05_transaction_guard", "scripts.test_m1_03_normalization"]
result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromNames(modules))
print("Scope: offline regressions only; PostgreSQL/live integration and Verified Core acceptance NOT_RUN.")
raise SystemExit(0 if result.wasSuccessful() and not result.skipped else 1)
