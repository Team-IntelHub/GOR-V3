"""Atomic extension of one exact persisted verification to a paper-entry run."""
from dataclasses import dataclass
from hashlib import sha256
import json
from pathlib import Path
import psycopg
from psycopg import sql
from psycopg.rows import dict_row,tuple_row
from psycopg.types.json import Jsonb
import yaml
from gor.storage.input_manifest import _idle,load_manifest
from gor.storage.verified_run import _prepare,_read,_check_writer_inputs,readback_verified_run
from gor.verification.frozen import verification_context
from gor.verification.persistence import TABLES
from gor.paper.entry import build_paper_stream,PaperError
from gor.paper.simulation import load_settings

class PaperConflict(PaperError):pass
class PaperPublicationUnknown(PaperError):pass
@dataclass(frozen=True)
class PaperReceipt:
    stream_sha256:str
    order_id:str
    fills:int
    created:bool


def _prepare_paper(reader,*,root,publication_key,expected_manifest_sha256,execution_key,expected_execution_sha256,expected_verified_sha256):
    frozen,base=_prepare(reader,root,publication_key,expected_manifest_sha256)
    if sha256(base.encode()).hexdigest()!=expected_verified_sha256:raise PaperConflict('expected verification stream differs')
    context=verification_context(root)
    # Reject any config/code change between the verified and execution contexts.
    load_manifest(reader,publication_key=publication_key,expected_manifest_sha256=expected_manifest_sha256,expected_context=context)
    execution=load_manifest(reader,publication_key=execution_key,expected_manifest_sha256=expected_execution_sha256,expected_context=context)
    risk,model,_=load_settings(root,context['config_hashes'])
    result=build_paper_stream(base,execution,verified_inputs=frozen,execution_config=model,initial_cash_usd=risk['capital']['virtual_starting_cash_usd'])
    return frozen,execution,base,result


def replay_paper_run(reader,**kwargs):return _prepare_paper(reader,**kwargs)[3]


def readback_paper_run(reader,*,expected_stream_sha256):
    return readback_verified_run(reader,expected_stream_sha256=expected_stream_sha256)


def publish_paper_run(reader,writer,**kwargs):
    if reader is writer:raise PaperError('separate idle reader and writer required')
    _idle(writer)
    frozen,execution,base,result=_prepare_paper(reader,**kwargs)
    before=json.loads(base);after=json.loads(result);evidence=json.loads(before['verifications'][0]['assumptions']['evidence_json'])
    try:
        with writer.transaction():
            with writer.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone()!=('read committed','off','on','on','on'):raise PaperError('fresh synchronous READ COMMITTED writer required')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone()!=('0004_input_manifests',):raise PaperError('schema mismatch')
                cur.execute(sql.SQL('LOCK TABLE {} IN EXCLUSIVE MODE').format(sql.SQL(',').join(sql.Identifier('public',t) for t in TABLES)))
                cur.execute('LOCK TABLE public.instruments,public.raw_events,public.market_snapshots,public.klines,public.input_manifests IN SHARE MODE')
            with writer.cursor(row_factory=dict_row) as cur:
                _check_writer_inputs(cur,frozen,evidence);_check_writer_inputs(cur,execution,evidence)
                existing=_read(cur)
                if existing not in (base,result):raise PaperConflict('exact persisted verification or exact completed paper run required')
                created=existing==base
                if created:
                    for table in TABLES:
                        for row in after[table]:
                            if row in before[table]:continue
                            placeholders=[sql.SQL('%s::uuid[]') if k=='input_event_ids' else sql.Placeholder() for k in row]
                            cur.execute(sql.SQL('INSERT INTO public.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,row)),sql.SQL(',').join(placeholders)),[Jsonb(v) if isinstance(v,dict) else v for v in row.values()])
                    if _read(cur)!=result:raise PaperConflict('database coercion changed paper output')
        return PaperReceipt(sha256(result.encode()).hexdigest(),after['paper_orders'][0]['order_id'],len(after['paper_fills']),created)
    except (psycopg.OperationalError,psycopg.InterfaceError) as exc:
        raise PaperPublicationUnknown('commit outcome unresolved; use fresh exact readback before retry') from exc
