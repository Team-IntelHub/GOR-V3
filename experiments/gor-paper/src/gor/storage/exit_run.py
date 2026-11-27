"""Atomic exact paper-entry -> one exit attempt; no operational deployment."""
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row
from psycopg.types.json import Jsonb
import yaml
from gor.storage.input_manifest import _idle, load_manifest
from gor.storage.verified_run import _read, _check_writer_inputs, readback_verified_run
from gor.storage.paper_run import _prepare_paper
from gor.verification.frozen import verification_context
from gor.verification.persistence import TABLES
from gor.paper.exit import build_exit_stream, ExitError

class ExitConflict(ExitError): pass
class ExitPublicationUnknown(ExitError): pass
@dataclass(frozen=True)
class ExitReceipt:
    stream_sha256: str
    verification_id: str
    status: str
    created: bool


def _prepare_exit(reader, *, root, publication_key, expected_manifest_sha256,
                  execution_key, expected_execution_sha256, expected_verified_sha256,
                  expected_paper_sha256, exit_key, expected_exit_sha256,
                  exit_execution_key, expected_exit_execution_sha256):
    entry, entry_execution, _, base = _prepare_paper(reader,root=root,publication_key=publication_key,
        expected_manifest_sha256=expected_manifest_sha256,execution_key=execution_key,
        expected_execution_sha256=expected_execution_sha256,expected_verified_sha256=expected_verified_sha256)
    if sha256(base.encode()).hexdigest()!=expected_paper_sha256:raise ExitConflict('expected paper entry differs')
    context=verification_context(root)
    # All four views must bind the same source/config context, including close evidence.
    for frozen in (entry,entry_execution):
        load_manifest(reader,publication_key=frozen.publication_key,expected_manifest_sha256=frozen.manifest_sha256,expected_context=context)
    decision=load_manifest(reader,publication_key=exit_key,expected_manifest_sha256=expected_exit_sha256,expected_context=context)
    execution=load_manifest(reader,publication_key=exit_execution_key,expected_manifest_sha256=expected_exit_execution_sha256,expected_context=context)
    raw=(Path(root)/'config/exit_inputs.json').read_text()
    config=(Path(root)/'config/execution.yaml').read_bytes()
    if sha256(config).hexdigest()!=context['config_hashes']['execution.yaml']:raise ExitConflict('execution config changed')
    result=build_exit_stream(base,decision,execution,evidence_json=raw,expected_evidence_sha256=context['config_hashes']['exit_inputs.json'],execution_config=yaml.safe_load(config))
    return (entry,entry_execution,decision,execution),base,result


def replay_exit_run(reader,**kwargs):return _prepare_exit(reader,**kwargs)[2]


def readback_exit_run(reader,*,expected_stream_sha256):
    return readback_verified_run(reader,expected_stream_sha256=expected_stream_sha256)


def publish_exit_run(reader,writer,**kwargs):
    if reader is writer:raise ExitError('separate idle reader and writer required')
    _idle(writer)
    inputs,base,result=_prepare_exit(reader,**kwargs)
    before=json.loads(base);after=json.loads(result)
    entry=next(v for v in before['verifications'] if v['purpose']=='ENTRY')
    evidence=json.loads(entry['assumptions']['evidence_json'])
    verification=next(v for v in after['verifications'] if v['purpose']=='EXIT')
    try:
        with writer.transaction():
            with writer.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone()!=('read committed','off','on','on','on'):raise ExitError('fresh synchronous READ COMMITTED writer required')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone()!=('0004_input_manifests',):raise ExitError('schema mismatch')
                cur.execute(sql.SQL('LOCK TABLE {} IN EXCLUSIVE MODE').format(sql.SQL(',').join(sql.Identifier('public',t) for t in TABLES)))
                cur.execute('LOCK TABLE public.instruments,public.raw_events,public.market_snapshots,public.klines,public.input_manifests IN SHARE MODE')
            with writer.cursor(row_factory=dict_row) as cur:
                for frozen in inputs:_check_writer_inputs(cur,frozen,evidence)
                existing=_read(cur)
                if existing not in (base,result):raise ExitConflict('exact persisted entry or exact completed exit required')
                created=existing==base
                if created:
                    for table in TABLES:
                        for row in after[table]:
                            if row in before[table]:continue
                            placeholders=[sql.SQL('%s::uuid[]') if k=='input_event_ids' else sql.Placeholder() for k in row]
                            cur.execute(sql.SQL('INSERT INTO public.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,row)),sql.SQL(',').join(placeholders)),[Jsonb(v) if isinstance(v,dict) else v for v in row.values()])
                    if _read(cur)!=result:raise ExitConflict('database coercion changed exit output')
        return ExitReceipt(sha256(result.encode()).hexdigest(),verification['verification_id'],verification['status'],created)
    except (psycopg.OperationalError,psycopg.InterfaceError) as exc:
        raise ExitPublicationUnknown('commit outcome unresolved; use fresh exact readback before retry') from exc
