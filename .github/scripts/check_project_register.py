"""Validate documentation structure and imported bytes; no runtime/core audit."""
import csv
import hashlib
import io
from pathlib import Path, PurePosixPath
import re
import sys
import unicodedata

root = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(__file__).resolve().parents[2]
register = root / 'docs/project-register'
errors = []


def check(condition, message):
    if not condition:
        errors.append(message)


files = sorted(p for p in register.rglob('*') if p.is_file())
check(bool(files), 'Project register is missing or empty')
seen = set()
for path in files:
    relative = path.relative_to(register).as_posix()
    key = unicodedata.normalize('NFC', relative).casefold()
    check(key not in seen, f'Duplicate normalized path: {relative}')
    seen.add(key)
    check(not path.is_symlink(), f'Symlink is not permitted: {relative}')
    check(path.suffix in {'.md', '.csv'}, f'Unexpected file type: {relative}')
    try:
        content = path.read_text(encoding='utf-8-sig')
        check('\x00' not in content, f'NUL byte: {relative}')
        if path.suffix == '.csv':
            rows = list(csv.reader(io.StringIO(content, newline=''), strict=True))
            check(len(rows) > 1, f'CSV has no data: {relative}')
            if rows:
                check(len(set(rows[0])) == len(rows[0]), f'Duplicate CSV header: {relative}')
                check(all(len(row) == len(rows[0]) for row in rows), f'CSV row width: {relative}')
                keys = [row[0] for row in rows[1:] if row]
                check(all(keys) and len(keys) == len(set(keys)), f'Duplicate/empty CSV key: {relative}')
        for pattern in [r'-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----',
                        r'\bgh[pousr]_[A-Za-z0-9]{36,}\b', r'\bgithub_pat_[A-Za-z0-9_]{40,}\b',
                        r'\bAKIA[A-Z0-9]{16}\b']:
            check(not re.search(pattern, content), f'Potential credential: {relative}')
    except (UnicodeError, csv.Error) as exc:
        errors.append(f'{relative}: {exc}')

manifest = register / '07_EVIDENCE/import_manifest.csv'
try:
    rows = list(csv.DictReader(manifest.open(encoding='utf-8', newline='')))
    check(len(rows) == 14, 'Expected 14 historical files in import manifest')
    for row in rows:
        relative = PurePosixPath(row['path'])
        if relative.is_absolute() or '..' in relative.parts:
            errors.append(f'Unsafe manifest path: {relative}')
            continue
        path = register / relative
        check(path.is_file(), f'Missing historical file: {relative}')
        if path.is_file():
            check(hashlib.sha256(path.read_bytes()).hexdigest() == row['sha256'],
                  f'Historical bytes changed: {relative}')
    components = list(csv.DictReader((register / '04_COMPONENTS/component_register.csv').open(encoding='utf-8-sig', newline='')))
    check(len(components) == 58, 'Expected 58 historical component rows')
except (OSError, KeyError, UnicodeError, csv.Error) as exc:
    errors.append(f'Required register data: {exc}')

readme = root / 'README.md'
try:
    content = readme.read_text(encoding='utf-8')
    target = 'docs/project-register/00_START/README.md'
    check(f']({target})' in content and (root / target).is_file(), 'README must link to register')
    for link in re.findall(r'\]\(([^)]+)\)', content):
        if '://' not in link and not link.startswith('#'):
            check((root / link.split('#', 1)[0]).is_file(), f'Broken README link: {link}')
except (OSError, UnicodeError) as exc:
    errors.append(f'Root README: {exc}')

if errors:
    print('\n'.join(f'FAIL: {message}' for message in errors))
    sys.exit(1)
print(f'PASS: {len(files)} register documents; 14 historical SHA256 matches; UTF-8/CSV/paths/README checks')
print('Scope: documentation only. Credential patterns are heuristic; no Verified Core acceptance.')
