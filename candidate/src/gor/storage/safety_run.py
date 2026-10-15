"""Publish one rejection-only offline run in an EMPTY isolated output database.

This is not a live portfolio writer. A second different run is refused; same
exact run retries safely. Core schema0004 stays unchanged. All downstream tables
are locked and compared, preventing duplicate opening capital or partial writes.
"""
from dataclasses import dataclass
from hashlib import sha256
import importlib.metadata
import json
from pathlib import Path
import re

import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb

from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.replay.safety import TABLES, SafetyError, canonical_stream, build_safety_stream, _time
from gor.storage.input_manifest import load_manifest, _idle, _reader


class SafetyConflict(SafetyError):pass
class SafetyPublicationUnknown(SafetyError):pass


@dataclass(frozen=True)
class SafetyReceipt:
    replay_sha256: str
    created: bool
    decision_count: int
    ledger_entry_count: int


def runtime_context(root):
    """Actual source/config bytes + full installed distribution version inventory.

    The inventory is not a dependency lock or a binary/software attestation.
    """
    root=Path(root).resolve()
    if root!=Path(__file__).resolve().parents[3]:raise SafetyError('root must match loaded package')
    files={str(p.relative_to(root)):sha256(p.read_bytes()).hexdigest() for p in sorted((root/'src').rglob('*.py'))}
    configs={p.name:sha256(p.read_bytes()).hexdigest() for p in sorted((root/'config').iterdir()) if p.is_file() and p.suffix in ('.yaml','.json')}
    if 'safety_replay.json' not in configs:raise SafetyError('pinned safety request missing')
    deps=sorted((d.metadata['Name'],d.version) for d in importlib.metadata.distributions())
    return dict(code_identity='source-export-sha256:'+sha256(canonical_json(files).encode()).hexdigest(),
        dependency_identity='installed-versions-sha256:'+sha256(canonical_json(deps).encode()).hexdigest(),
        config_hashes=configs,schema_revision='0004_input_manifests',seed=0,fee_schedule_ids=[])


def replay_safety_run(reader, *, root, publication_key, expected_manifest_sha256):
    context=runtime_context(root)
    frozen=load_manifest(reader,publication_key=publication_key,
                         expected_manifest_sha256=expected_manifest_sha256,expected_context=context)
    request=(Path(root)/'config/safety_replay.json').read_text()
    return build_safety_stream(frozen,request_json=request,
        expected_request_sha256=context['config_hashes']['safety_replay.json'],
        clock=SimulationClock(_time(json.loads(request)['at'])))


def _read(cur):
    rows={}
    for table in TABLES:
        cur.execute(sql.SQL('SELECT * FROM public.{}').format(sql.Identifier(table)))
        rows[table]=[dict(row) for row in cur.fetchall()]
    return canonical_stream(rows)


def readback_safety_run(reader, *, expected_replay_sha256):
    _idle(reader)
    if not isinstance(expected_replay_sha256,str) or not re.fullmatch('[0-9a-f]{64}',expected_replay_sha256):raise SafetyError('expected replay hash required')
    with reader.transaction():
        with reader.cursor(row_factory=tuple_row) as cur:_reader(cur)
        with reader.cursor(row_factory=dict_row) as cur:stream=_read(cur)
        if sha256(stream.encode()).hexdigest()!=expected_replay_sha256:raise SafetyConflict('stored stream mismatch')
    return stream


def publish_safety_run(reader, writer, *, root, publication_key, expected_manifest_sha256):
    """Fresh manifest read precedes writing. Receipt returned after commit only."""
    if reader is writer:raise SafetyError('separate reader and writer required')
    _idle(writer)
    stream=replay_safety_run(reader,root=root,publication_key=publication_key,
                             expected_manifest_sha256=expected_manifest_sha256)
    rows=json.loads(stream)
    try:
        with writer.transaction():
            with writer.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone()!=('read committed','off','on','on','on'):raise SafetyError('fresh synchronous READ COMMITTED writer required')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone()!=('0004_input_manifests',):raise SafetyError('schema mismatch')
                cur.execute('SELECT manifest_sha256 FROM public.input_manifests WHERE publication_key=%s',(publication_key,))
                if cur.fetchone()!=(expected_manifest_sha256,):raise SafetyConflict('writer does not contain the same published input')
                cur.execute(sql.SQL('LOCK TABLE {} IN EXCLUSIVE MODE').format(sql.SQL(',').join(sql.Identifier('public',t) for t in TABLES)))
            with writer.cursor(row_factory=dict_row) as cur:
                existing=_read(cur)
                nonempty=any(json.loads(existing).values())
                if nonempty and existing!=stream:raise SafetyConflict('isolated output is occupied by a different/partial run')
                if not nonempty:
                    for table in TABLES:
                        for row in rows[table]:
                            values=[Jsonb(v) if isinstance(v,dict) else v for v in row.values()]
                            # UUID[] requires explicit array type for string UUID values.
                            placeholders=[sql.SQL('%s::uuid[]') if k=='input_event_ids' else sql.Placeholder() for k in row]
                            cur.execute(sql.SQL('INSERT INTO public.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,row)),sql.SQL(',').join(placeholders)),values)
                    if _read(cur)!=stream:raise SafetyConflict('database coercion changed canonical result')
        return SafetyReceipt(sha256(stream.encode()).hexdigest(),not nonempty,len(rows['decisions']),len(rows['ledger_entries']))
    except (psycopg.OperationalError,psycopg.InterfaceError) as exc:
        raise SafetyPublicationUnknown('commit outcome unresolved; probe exact stream using a fresh reader') from exc
