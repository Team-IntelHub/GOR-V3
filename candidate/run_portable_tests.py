"""Run an explicit test-only portability patch in an owned disposable source copy."""
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
manifest = json.loads((ROOT / 'IMPORT_MANIFEST.json').read_text())
for item in manifest['files']:
    p = ROOT / item['path']
    if p.is_symlink() or hashlib.sha256(p.read_bytes()).hexdigest() != item['sha256']:
        raise SystemExit('Original source mismatch: ' + item['path'])

with tempfile.TemporaryDirectory(prefix='gor-portable-tests-') as temporary:
    isolated = Path(temporary) / 'project'
    shutil.copytree(ROOT, isolated, ignore=shutil.ignore_patterns('.venv', '__pycache__', '.pytest_cache'))
    token = secrets.token_hex(32)
    marker = isolated / '.owned-test-copy'
    marker.write_text(token)
    marker.chmod(0o600)
    test = isolated / 'tests/test_verifier_policy_binding.py'
    content = test.read_text()
    start = content.index('        # Only the original')
    end = content.index("        self.path=ROOT/'config/verification_inputs.json'", start)
    guard = '''        # Explicit disposable copy created by run_portable_tests.py only.
        import os
        marker = ROOT / '.owned-test-copy'
        self.assertEqual(ROOT, Path(os.environ.get('GOR_PORTABLE_TEST_ROOT', '/nonexistent')))
        self.assertFalse(marker.is_symlink())
        self.assertEqual(marker.stat().st_uid, os.getuid())
        self.assertEqual(marker.stat().st_mode & 0o777, 0o600)
        expected = os.environ.get('GOR_PORTABLE_TEST_TOKEN', '')
        self.assertTrue(len(expected) == 64)
        self.assertEqual(marker.read_text(), expected)
'''
    test.write_text(content[:start] + guard + content[end:])
    env = {k:v for k,v in os.environ.items() if not k.startswith('GOR_')}
    env.update(PYTHONDONTWRITEBYTECODE='1', PYTHONPATH=str(isolated / 'src'),
               GOR_PORTABLE_TEST_ROOT=str(isolated), GOR_PORTABLE_TEST_TOKEN=token)
    negative = sys.argv[1:] == ['--negative-control']
    args = sys.argv[1:] or ['-q', '-p', 'no:cacheprovider']
    if negative:
        args = ['-q', '-p', 'no:cacheprovider', 'tests/test_verifier_policy_binding.py::ProjectPolicyTests::test_reserve_override_rejected_by_coordinator']
        env['GOR_PORTABLE_TEST_TOKEN'] = '0' * 64
        config = isolated / 'config/verification_inputs.json'
        before = config.read_bytes()
    result = subprocess.run([sys.executable, '-m', 'pytest', *args], cwd=isolated, env=env)
    if negative:
        if result.returncode == 1 and config.read_bytes() == before:
            print('PASS negative control: mismatched ownership token rejected; config bytes unchanged.')
            raise SystemExit(0)
        raise SystemExit('FAIL negative control')
    raise SystemExit(result.returncode)
