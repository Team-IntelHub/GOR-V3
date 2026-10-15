"""Atomic publication of ONE verification in an isolated empty output database.

No orders, allocation or ledger writes. Exact full-stream retries only. Do not
use as a multi-run portfolio service. Reader and writer own fresh transactions.
"""
from dataclasses import dataclass
from decimal import localcontext
from hashlib import sha256
import json
from pathlib import Path
import re
import psycopg
from psycopg import sql
from psycopg.rows import dict_row,tuple_row
from psycopg.types.json import Jsonb
from gor.core.canonical import canonical_json
from gor.core.clock import SimulationClock
from gor.storage.historical import COLUMNS,RAW_COLUMNS,IDS
from gor.storage.input_manifest import _idle,_reader,load_manifest
from gor.verification.frozen import verification_context
from gor.verification.spot import _time
from gor.verification.persistence import TABLES,VerifiedRunError,build_verified_stream,canonical_verified_stream

class VerifiedRunConflict(VerifiedRunError):pass
class VerifiedPublicationUnknown(VerifiedRunError):pass
@dataclass(frozen=True)
class VerifiedReceipt:
    stream_sha256:str
    verification_id:str
    status:str
    created:bool


def _read(cur):
    rows={}
    for table in TABLES:
        cur.execute(sql.SQL('SELECT * FROM public.{}').format(sql.Identifier(table)))
        rows[table]=[dict(r) for r in cur.fetchall()]
    return canonical_verified_stream(rows)


def _prepare(reader,root,key,digest):
    context=verification_context(root)
    frozen=load_manifest(reader,publication_key=key,expected_manifest_sha256=digest,expected_context=context)
    raw=(Path(root)/'config/verification_inputs.json').read_text()
    stream=build_verified_stream(frozen,evidence_json=raw,expected_evidence_sha256=context['config_hashes']['verification_inputs.json'],clock=SimulationClock(_time(json.loads(raw)['evaluated_at'])))
    return frozen,stream


def replay_verified_run(reader,*,root,publication_key,expected_manifest_sha256):
    return _prepare(reader,root,publication_key,expected_manifest_sha256)[1]


def readback_verified_run(reader,*,expected_stream_sha256):
    _idle(reader)
    if not isinstance(expected_stream_sha256,str) or not re.fullmatch('[0-9a-f]{64}',expected_stream_sha256):raise VerifiedRunError('exact stream digest required')
    with reader.transaction():
        with reader.cursor(row_factory=tuple_row) as cur:_reader(cur)
        with reader.cursor(row_factory=dict_row) as cur:stream=_read(cur)
        if sha256(stream.encode()).hexdigest()!=expected_stream_sha256:raise VerifiedRunConflict('stored output differs')
    return stream


def _check_writer_inputs(cur,frozen,evidence):
    cur.execute('SELECT manifest_sha256,input_sha256,canonical_manifest FROM public.input_manifests WHERE publication_key=%s',(frozen.publication_key,))
    row=cur.fetchone()
    if not row or row['manifest_sha256']!=frozen.manifest_sha256 or row['input_sha256']!=frozen.selection.input_sha256 or sha256(row['canonical_manifest'].encode()).hexdigest()!=frozen.manifest_sha256:
        raise VerifiedRunConflict('writer does not contain exact frozen manifest')
    req=evidence['request']
    cur.execute('SELECT venue,symbol,instrument_type,base_asset,quote_asset FROM public.instruments WHERE instrument_id=%s',(req['instrument_id'],))
    row=cur.fetchone()
    if row!=dict(venue=req['venue'],symbol=req['symbol'],instrument_type=req['instrument_type'],base_asset=req['base_asset'],quote_asset=req['quote_ccy']):
        raise VerifiedRunConflict('writer instrument identity differs')
    # A manifest copied into another DB does not prove its FK rows match.
    with localcontext() as ctx:
        ctx.prec=60
        for record in frozen.selection.records:
            for table,columns,key,expected in [(record['table'],COLUMNS[record['table']],IDS[record['table']],record['normalized']),('raw_events',RAW_COLUMNS,'event_id',record['raw'])]:
                cur.execute(sql.SQL('SELECT {} FROM public.{} WHERE {}=%s').format(sql.SQL(',').join(map(sql.Identifier,columns)),sql.Identifier(table),sql.Identifier(key)),(expected[key],))
                row=cur.fetchone()
                if row is None or canonical_json(dict(row))!=canonical_json(expected):raise VerifiedRunConflict('writer input rows differ from frozen evidence')


def publish_verified_run(reader,writer,*,root,publication_key,expected_manifest_sha256):
    if reader is writer:raise VerifiedRunError('separate reader and writer required')
    _idle(writer)
    frozen,stream=_prepare(reader,root,publication_key,expected_manifest_sha256)
    rows=json.loads(stream);verification=rows['verifications'][0];evidence=json.loads(verification['assumptions']['evidence_json'])
    try:
        with writer.transaction():
            with writer.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone()!=('read committed','off','on','on','on'):raise VerifiedRunError('fresh synchronous READ COMMITTED writer required')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone()!=('0004_input_manifests',):raise VerifiedRunError('schema mismatch')
                cur.execute(sql.SQL('LOCK TABLE {} IN EXCLUSIVE MODE').format(sql.SQL(',').join(sql.Identifier('public',t) for t in TABLES)))
                cur.execute('LOCK TABLE public.instruments,public.raw_events,public.market_snapshots,public.klines,public.input_manifests IN SHARE MODE')
            with writer.cursor(row_factory=dict_row) as cur:
                _check_writer_inputs(cur,frozen,evidence)
                existing=_read(cur);occupied=any(json.loads(existing).values())
                if occupied and existing!=stream:raise VerifiedRunConflict('different or partial isolated output already exists')
                if not occupied:
                    for table in TABLES:
                        for row in rows[table]:
                            placeholders=[sql.SQL('%s::uuid[]') if k=='input_event_ids' else sql.Placeholder() for k in row]
                            cur.execute(sql.SQL('INSERT INTO public.{} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,row)),sql.SQL(',').join(placeholders)),[Jsonb(v) if isinstance(v,dict) else v for v in row.values()])
                    if _read(cur)!=stream:raise VerifiedRunConflict('database coercion changed output')
        return VerifiedReceipt(sha256(stream.encode()).hexdigest(),verification['verification_id'],verification['status'],not occupied)
    except (psycopg.OperationalError,psycopg.InterfaceError) as exc:
        raise VerifiedPublicationUnknown('commit outcome unresolved; probe exact expected stream on a fresh connection') from exc
