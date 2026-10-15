"""Frozen decision-input candidate. No detector, decision or ledger implementation.

Capture owns a fresh read-only snapshot. Publication owns one fresh synchronous
transaction and returns only after commit. Load owns a separate fresh read-only
snapshot and validates exact bytes/context; it never queries current market data.
Context identities are caller assertions, not authentication or a proven Git HEAD.
"""
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, localcontext
from hashlib import sha256
import json
import re

import psycopg
from psycopg.rows import tuple_row
from psycopg.pq import TransactionStatus

from gor.core.canonical import canonical_json
from gor.storage.historical import (
    CONTRACT as SELECTOR_CONTRACT, COLUMNS, RAW_COLUMNS, NUMBERS, InputRow,
    Selection, read_inputs, _prepare, _time as selector_time, SelectionError,
)

CONTRACT = 'gor-frozen-input-manifest-v1'
SCHEMA = '0004_input_manifests'
MAX_BYTES = 16 * 1024 * 1024


class ManifestError(ValueError): pass
class ManifestConflict(ManifestError): pass
class ManifestNotFound(ManifestError): pass
class PublicationUnknown(ManifestError):
    """Do not assume rollback: resolve same key/hash on a fresh connection."""


@dataclass(frozen=True)
class InputDraft:
    canonical_manifest: str

    @property
    def manifest_sha256(self):
        return sha256(self.canonical_manifest.encode('utf-8')).hexdigest()


@dataclass(frozen=True)
class PublicationReceipt:
    publication_key: str
    manifest_sha256: str
    input_sha256: str
    created: bool


@dataclass(frozen=True)
class FrozenInputs:
    publication_key: str
    manifest_sha256: str
    selection: Selection


def _digest(value):
    return isinstance(value, str) and re.fullmatch('[0-9a-f]{64}', value) is not None


def _key(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 200:
        raise ManifestError('publication key must be a nonempty string <=200 characters')


def _context(value):
    required = {'code_identity', 'dependency_identity', 'config_hashes',
                'schema_revision', 'seed', 'fee_schedule_ids'}
    if not isinstance(value, dict) or set(value) != required:
        raise ManifestError('exact version/config context is required')
    for field in ('code_identity', 'dependency_identity'):
        if not isinstance(value[field], str) or not value[field].strip() or len(value[field]) > 500:
            raise ManifestError('explicit '+field+' required')
    if value['schema_revision'] != SCHEMA or type(value['seed']) is not int:
        raise ManifestError('unsupported schema or seed')
    hashes = value['config_hashes']
    if not isinstance(hashes, dict) or not hashes or any(
        not isinstance(k, str) or not k or not _digest(v) for k,v in hashes.items()
    ):
        raise ManifestError('named configuration digests required')
    fees = value['fee_schedule_ids']
    if not isinstance(fees, list) or any(not isinstance(x,str) or not x for x in fees) or len(fees)!=len(set(fees)):
        raise ManifestError('unique fee references required; empty is explicit no-fee-input')
    canonical_json(value)


def _pairs(pairs):
    result = {}
    for k,v in pairs:
        if k in result: raise ManifestError('duplicate JSON key')
        result[k] = v
    return result


def _json(text):
    obj = json.loads(text, object_pairs_hook=_pairs)
    if canonical_json(obj) != text:
        raise ManifestError('noncanonical JSON bytes')
    return obj


def _time(value):
    if not isinstance(value, str): raise ManifestError('canonical UTC time required')
    return datetime.fromisoformat(value.replace('Z', '+00:00'))


def validate_draft(draft):
    """Validate hashes' source bytes AND reconstruct selector semantics, no database."""
    try:
        if not isinstance(draft, InputDraft) or not isinstance(draft.canonical_manifest,str):
            raise ManifestError('InputDraft required')
        if len(draft.canonical_manifest.encode()) > MAX_BYTES:
            raise ManifestError('manifest exceeds bounded 16MiB limit')
        envelope = _json(draft.canonical_manifest)
        if not isinstance(envelope,dict) or set(envelope) != {'contract','context','source_priorities','canonical_input'} or envelope['contract'] != CONTRACT:
            raise ManifestError('unsupported manifest envelope')
        _context(envelope['context'])
        priorities = envelope['source_priorities']
        if not isinstance(priorities,dict) or not priorities or any(
            not isinstance(k,str) or not k or type(v) is not int for k,v in priorities.items()
        ): raise ManifestError('explicit integer source priorities required')
        payload = _json(envelope['canonical_input'])
        if not isinstance(payload,dict) or set(payload) != {'contract','as_of','records'} or payload['contract'] != SELECTOR_CONTRACT or not isinstance(payload['records'],list):
            raise ManifestError('unsupported selected input')
        rows = []
        for record in payload['records']:
            if not isinstance(record,dict) or set(record) != {'table','normalized','raw','instrument_key','source_priority','effective_available_at'}:
                raise ManifestError('invalid selected record')
            table = record['table']; n = dict(record['normalized']); r = dict(record['raw'])
            if table not in COLUMNS or set(n)!=set(COLUMNS[table]) or set(r)!=set(RAW_COLUMNS):
                raise ManifestError('invalid input projection')
            for item in (n,r):
                for key in ('available_at','received_at','source_event_at','open_time','close_time'):
                    if key in item and item[key] is not None: item[key] = _time(item[key])
            for key in NUMBERS[table]:
                if n[key] is not None:
                    if not isinstance(n[key],str): raise ManifestError('fixed-scale numeric string required')
                    n[key] = Decimal(n[key])
            rows.append(InputRow(table, n, r, record['instrument_key']))
        cutoff = selector_time(_time(payload['as_of']), 'as_of')
        previous_order = None
        ids = set()
        with localcontext() as precision:
            precision.prec = 60
            for row, stored in zip(rows, payload['records']):
                rebuilt, order, _ = _prepare(row, priorities)
                if canonical_json(rebuilt) != canonical_json(stored):
                    raise ManifestError('selected record metadata mismatch')
                if rebuilt['effective_available_at'] > cutoff or (row.table=='klines' and row.normalized['close_time']>cutoff):
                    raise ManifestError('future input in manifest')
                if previous_order is not None and order <= previous_order:
                    raise ManifestError('noncanonical selected order or ambiguous tie')
                eid = rebuilt['normalized']['event_id']
                if eid in ids: raise ManifestError('duplicate selected event')
                ids.add(eid); previous_order = order
            selected_ids = {str(x) for x in ids}
            corrected_parents = set()
            for row in rows:
                # A selected view contains only effective tips; ancestors are not
                # duplicated here. Capture's SQL selector validated full ancestry.
                parent = row.raw['supersedes_event_id']
                if parent is not None:
                    parent = str(parent)
                    if parent in selected_ids:
                        raise ManifestError('selected view includes superseded ancestor')
                    if parent in corrected_parents:
                        raise ManifestError('ambiguous selected correction fork')
                    corrected_parents.add(parent)
        if canonical_json(dict(contract=SELECTOR_CONTRACT,as_of=cutoff,records=payload['records'])) != envelope['canonical_input']:
            raise ManifestError('noncanonical cutoff')
        return envelope, Selection(envelope['canonical_input'])
    except ManifestError:
        raise
    except (ValueError, TypeError, KeyError, AttributeError, ArithmeticError, SelectionError) as exc:
        raise ManifestError('invalid manifest content') from exc


def _idle(conn):
    if conn.autocommit is not False or conn.info.transaction_status != TransactionStatus.IDLE:
        raise ManifestError('dedicated idle connection with autocommit=False required')


def _reader(cur):
    cur.execute("SELECT current_setting('transaction_read_only'),current_setting('transaction_isolation')")
    readonly,isolation = cur.fetchone()
    if readonly!='on' or isolation not in ('repeatable read','serializable'):
        raise ManifestError('fresh READ ONLY REPEATABLE READ/SERIALIZABLE connection required')


def capture_inputs(conn, *, as_of, source_priorities, context):
    """Return an unpublished draft; owns/closes a fresh read-only transaction."""
    _idle(conn); _context(context)
    with conn.transaction():
        with conn.cursor(row_factory=tuple_row) as cur:
            _reader(cur)
            cur.execute('SELECT version_num FROM public.alembic_version')
            if cur.fetchone() != (SCHEMA,): raise ManifestError('schema/context mismatch')
        selection = read_inputs(conn, as_of=as_of, source_priorities=source_priorities)
        draft = InputDraft(canonical_json(dict(contract=CONTRACT, context=context,
                    source_priorities=source_priorities, canonical_input=selection.canonical_input)))
        validate_draft(draft)
    return draft


def publish_manifest(conn, *, publication_key, draft):
    """Own one synchronous transaction; never commit a caller's existing work.

    Receipt after commit acknowledgement only. A connection/commit failure yields
    PublicationUnknown, no automatic retry and no usable receipt. Retry identity
    is publication_key + exact draft bytes, never a fresh capture under the old key.
    """
    _key(publication_key); _idle(conn)
    _, selection = validate_draft(draft)
    try:
        with conn.transaction():
            with conn.cursor(row_factory=tuple_row) as cur:
                cur.execute("SELECT current_setting('transaction_isolation'),current_setting('transaction_read_only'),current_setting('synchronous_commit'),current_setting('fsync'),current_setting('full_page_writes')")
                if cur.fetchone() != ('read committed','off','on','on','on'):
                    raise ManifestError('publisher requires read-write READ COMMITTED and synchronous durability settings ON')
                cur.execute('SELECT version_num FROM public.alembic_version')
                if cur.fetchone() != (SCHEMA,): raise ManifestError('publication schema mismatch')
                cur.execute('''INSERT INTO public.input_manifests
                    (publication_key,manifest_sha256,input_sha256,canonical_manifest)
                    VALUES (%s,%s,%s,%s) ON CONFLICT (publication_key) DO NOTHING
                    RETURNING publication_key''',
                    (publication_key,draft.manifest_sha256,selection.input_sha256,draft.canonical_manifest))
                created = cur.fetchone() is not None
                cur.execute('SELECT manifest_sha256,input_sha256,canonical_manifest FROM public.input_manifests WHERE publication_key=%s', (publication_key,))
                if cur.fetchone() != (draft.manifest_sha256,selection.input_sha256,draft.canonical_manifest):
                    raise ManifestConflict('key already bound to different input/context')
        return PublicationReceipt(publication_key,draft.manifest_sha256,selection.input_sha256,created)
    except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
        raise PublicationUnknown('publication outcome unresolved; probe same key/hash on a fresh connection') from exc


def load_manifest(conn, *, publication_key, expected_manifest_sha256, expected_context):
    """Resolve committed immutable bytes on a fresh separate reader; no DB fallback."""
    _key(publication_key); _idle(conn); _context(expected_context)
    if not _digest(expected_manifest_sha256): raise ManifestError('expected manifest SHA-256 required')
    with conn.transaction():
        with conn.cursor(row_factory=tuple_row) as cur:
            _reader(cur)
            cur.execute('SELECT manifest_sha256,input_sha256,canonical_manifest FROM public.input_manifests WHERE publication_key=%s', (publication_key,))
            row = cur.fetchone()
            if row is None: raise ManifestNotFound('no committed manifest visible; not proof that an unresolved writer rolled back')
        stored_hash,input_hash,text = row
        draft = InputDraft(text)
        envelope, selection = validate_draft(draft)
        if stored_hash != draft.manifest_sha256 or stored_hash != expected_manifest_sha256 or input_hash != selection.input_sha256:
            raise ManifestConflict('manifest/input hash mismatch')
        if canonical_json(envelope['context']) != canonical_json(expected_context):
            raise ManifestConflict('replay context mismatch')
    return FrozenInputs(publication_key,stored_hash,selection)
