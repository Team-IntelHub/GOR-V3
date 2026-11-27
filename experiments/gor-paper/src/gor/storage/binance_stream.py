"""Append one replay-verified composite session and snapshot; caller owns transaction.

No operational connection or implicit publication. Re-import preserves first
availability. Requires a psycopg connection with dict_row row factory.
"""
from psycopg import sql
from psycopg.types.json import Jsonb
from gor.core.canonical import canonical_json
from gor.normalization.binance_stream import records
from gor.collectors.binance_stream import timestamp, StreamError
from gor.normalization.m1_03 import insert
from gor.core.instruments import instrument


def store_session(conn, packet, *, clock):
    raw,normal=records(packet,processed_at=clock.now())
    completed=timestamp(clock.now())
    if completed<raw['available_at'] or completed<raw['received_at']:
        raise StreamError('IMPORT_COMPLETION_TIME_REGRESSION')
    raw['available_at']=normal['available_at']=completed
    iid=raw['instrument_id']
    identity=instrument(raw['symbol'])
    conn.execute("INSERT INTO instruments (instrument_id,venue,symbol,instrument_type,base_asset,quote_asset) VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",(iid,identity['venue'],identity['symbol'],identity['instrument_type'],identity['base_asset'],identity['quote_asset']))
    stored_identity=conn.execute('SELECT venue,symbol,instrument_type,base_asset,quote_asset FROM instruments WHERE instrument_id=%s',(iid,)).fetchone()
    if stored_identity!=identity:raise StreamError('STORED_INSTRUMENT_CONFLICT')
    fields=list(raw)
    conn.execute(sql.SQL('INSERT INTO raw_events ({}) VALUES ({}) ON CONFLICT (event_id) DO NOTHING').format(
        sql.SQL(',').join(map(sql.Identifier,fields)),sql.SQL(',').join(sql.Placeholder() for _ in fields)),
        [Jsonb(v) if isinstance(v,dict) else v for v in raw.values()])
    stored=conn.execute('SELECT * FROM raw_events WHERE event_id=%s',(raw['event_id'],)).fetchone()
    for key,value in raw.items():
        if key=='available_at':
            if stored[key]>value:raise ValueError('EXISTING_EVENT_NOT_YET_AVAILABLE')
        elif canonical_json(stored[key])!=canonical_json(value):raise ValueError('RAW_SESSION_CONFLICT:'+key)
    added,snapshot=insert(conn,'market_snapshots',normal)
    return dict(raw=stored,snapshot=snapshot,added=added)
