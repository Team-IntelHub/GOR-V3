"""Explicit, caller-asserted Bybit quote/kline corrections; candidate schema0003.

No automatic detection, network, commit, migration or operational configuration.
The caller owns a READ COMMITTED transaction. A savepoint makes each request atomic.
Provenance records what the caller asserts; it is not external authentication.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256
import json
from uuid import UUID

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from gor.collectors.bybit_spot import parse, safe_headers, COLLECTOR_VERSION, PARSER_VERSION
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.normalization.bybit_spot import normalize


class CorrectionError(ValueError):
    pass


@dataclass(frozen=True)
class CorrectionResult:
    event_id: UUID
    created: bool


def _time(t):
    if not isinstance(t,datetime) or t.tzinfo is None or t.utcoffset() is None:
        raise CorrectionError('timezone-aware time required')
    return t.astimezone(timezone.utc)


def _insert(cur,table,record):
    values=[Jsonb(v) if isinstance(v,dict) else v for v in record.values()]
    cur.execute(sql.SQL('INSERT INTO {} ({}) VALUES ({})').format(sql.Identifier(table),sql.SQL(',').join(map(sql.Identifier,record)),sql.SQL(',').join(sql.Placeholder() for _ in values)),values)


def append_correction(conn, *, predecessor_id, correction_key, provenance, run_id,
                      seq, res, content_sha256, processed_at):
    if getattr(conn,'autocommit',None) is not False:
        raise CorrectionError('autocommit must be False')
    try:
        parent_id=UUID(str(predecessor_id));run_id=UUID(str(run_id))
        processed=_time(processed_at);received=_time(res.received_at);requested=_time(res.requested_at)
        if processed<received or requested>received:
            raise CorrectionError('backdated processing/receipt')
        if not isinstance(correction_key,str) or not correction_key.strip() or len(correction_key)>200:
            raise CorrectionError('stable correction_key required')
        fields={'authority','reference','reason','evidence_sha256'}
        if not isinstance(provenance,dict) or set(provenance)!=fields or any(not isinstance(v,str) or not v.strip() or len(v)>2000 for v in provenance.values()):
            raise CorrectionError('explicit provenance required')
        digest=provenance['evidence_sha256']
        if len(digest)!=64 or any(c not in '0123456789abcdef' for c in digest):
            raise CorrectionError('invalid provenance evidence hash')
        if type(seq) is not int or seq<0 or not isinstance(res.body,bytes) or res.http_status!=200:
            raise CorrectionError('invalid observation')
        if sha256(res.body).hexdigest()!=res.sha256_at_receipt:
            raise CorrectionError('observation bytes/hash mismatch')
        latency=Decimal(str(res.latency_ms))
        if not latency.is_finite() or latency<0 or latency>=Decimal('1e9') or latency.quantize(Decimal('.001'))!=latency:
            raise CorrectionError('invalid latency')
        parsed=parse(res.endpoint,'BTCUSDT',res.http_status,res.body)
        events=[e for e in parsed.events if e.content_sha256==content_sha256]
        if parsed.status!='VALID' or len(events)!=1 or events[0].event_kind not in {'quote','kline'}:
            raise CorrectionError('one explicit parsed quote/kline content required')
        ev=events[0]
        payload=json.loads(ev.content_json)
        obs_id=deterministic_id('observation',{'run':run_id,'seq':seq})
        request={'contract':'gor-explicit-correction-v1','predecessor':parent_id,'key':correction_key,
                 'provenance':provenance,'observation_id':obs_id,'body_sha256':res.sha256_at_receipt,
                 'endpoint':res.endpoint,'request_url':res.request_url,'requested_at':requested,
                 'received_at':received,'latency_ms':latency,'headers':safe_headers(res.headers),'content_sha256':content_sha256}
        request_hash=sha256(canonical_json(request).encode()).hexdigest()
        # Start the normal implicit outer transaction before entering a savepoint.
        # On an idle connection conn.transaction() alone would commit on success.
        # The caller must explicitly commit or roll back this outer transaction.
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute('SHOW transaction_isolation')
            if cur.fetchone()['transaction_isolation']!='read committed':
                raise CorrectionError('writer requires READ COMMITTED; reader uses a separate REPEATABLE READ transaction')
        with conn.transaction():
            with conn.cursor(row_factory=dict_row) as cur:
                # Serialize operation identity, then its predecessor. Hash collisions
                # only cause extra waiting; immutable uniqueness remains in the DB.
                cur.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",('gor-correction:'+canonical_json([provenance['authority'],correction_key]),))
                cur.execute('SELECT event_id,request_sha256 FROM raw_correction_assertions WHERE authority=%s AND correction_key=%s',(provenance['authority'],correction_key))
                old=cur.fetchone()
                if old:
                    if old['request_sha256']!=request_hash:raise CorrectionError('conflicting correction retry')
                    return CorrectionResult(old['event_id'],False)
                cur.execute('SELECT * FROM raw_events WHERE event_id=%s FOR UPDATE',(parent_id,))
                parent=cur.fetchone()
                if parent is None:raise CorrectionError('predecessor missing')
                if (parent['provider'],parent['market_type'],parent['symbol'],parent['event_kind'])!=('bybit','spot','BTCUSDT',ev.event_kind):
                    raise CorrectionError('predecessor identity mismatch')
                if received<parent['received_at'] or processed<parent['available_at']:
                    raise CorrectionError('correction visibility precedes predecessor')
                if ev.event_kind=='kline' and (parent['payload'].get('interval'),parent['payload'].get('bar',[None])[0])!=(payload.get('interval'),payload.get('bar',[None])[0]):
                    raise CorrectionError('predecessor bar mismatch')
                table='klines' if ev.event_kind=='kline' else 'market_snapshots'
                cur.execute(sql.SQL('SELECT available_at FROM {} WHERE event_id=%s').format(sql.Identifier(table)),(parent_id,))
                normalized_parent=cur.fetchall()
                if len(normalized_parent)!=1 or processed<normalized_parent[0]['available_at']:
                    raise CorrectionError('normalized predecessor missing, ambiguous or unavailable')
                cur.execute('SELECT event_id FROM raw_events WHERE supersedes_event_id=%s',(parent_id,))
                if cur.fetchone():raise CorrectionError('predecessor already corrected')
                cur.execute('SELECT * FROM instruments WHERE instrument_id=%s',(parent['instrument_id'],))
                instrument=cur.fetchone()
                eid=deterministic_id('raw_event',{'contract':'gor-explicit-correction-v1','provider':'bybit',
                    'instrument':parent['instrument_id'],'kind':ev.event_kind,'predecessor':parent_id,
                    'authority':provenance['authority'],'correction_key':correction_key,'content_sha256':content_sha256})
                if eid==parent_id:raise CorrectionError('self correction')
                raw=dict(event_id=eid,provider='bybit',instrument_id=parent['instrument_id'],source_event_at=ev.source_event_at,
                    received_at=received,available_at=processed,event_kind=ev.event_kind,payload=payload,
                    payload_sha256=content_sha256,content_sha256=content_sha256,schema_version='raw-bybit-v5-1',
                    collector_version=COLLECTOR_VERSION,market_type='spot',symbol='BTCUSDT',
                    first_observation_id=obs_id,supersedes_event_id=parent_id)
                norm=normalize(raw,instrument,source_response_at=parsed.source_response_at,processed_at=processed)
                if norm.table!=table:raise CorrectionError('correction cannot be normalized as closed data')
                _insert(cur,'http_observations',dict(observation_id=obs_id,run_id=run_id,seq=seq,source='bybit',market_type='spot',symbol='BTCUSDT',
                    endpoint=res.endpoint,request_url=res.request_url,http_status=res.http_status,response_headers=safe_headers(res.headers),
                    requested_at=requested,received_at=received,latency_ms=latency,source_response_at=parsed.source_response_at,
                    raw_payload=res.body,payload_sha256=res.sha256_at_receipt,payload_bytes=len(res.body),collector_version=COLLECTOR_VERSION))
                _insert(cur,'observation_parse_events',dict(parse_event_id=deterministic_id('parse_event',{'observation':obs_id,'parser':PARSER_VERSION}),
                    observation_id=obs_id,parser_version=PARSER_VERSION,status='VALID',parsed_at=processed,reason_codes=[],event_count=len(parsed.events)))
                _insert(cur,'raw_events',raw)
                _insert(cur,'raw_correction_assertions',dict(event_id=eid,authority=provenance['authority'],correction_key=correction_key,
                    observation_id=obs_id,request_sha256=request_hash,provenance=provenance))
                _insert(cur,table,norm.record)
                _insert(cur,'observation_events',dict(observation_id=obs_id,event_id=eid))
                return CorrectionResult(eid,True)
    except CorrectionError:
        raise
    except (ValueError,TypeError,KeyError,IndexError,InvalidOperation,psycopg.Error) as exc:
        raise CorrectionError('correction rejected: '+type(exc).__name__) from exc
