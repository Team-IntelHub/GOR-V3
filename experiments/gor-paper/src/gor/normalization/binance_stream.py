"""Replay a captured stream before producing a historical, timestamped snapshot."""
from hashlib import sha256
import json
from gor.collectors.binance_stream import replay, timestamp, StreamError, VERSION
from gor.core.canonical import canonical_json
from gor.core.ids import deterministic_id
from gor.core.instruments import instrument, symbol_from_url, stream_version
from gor.normalization.bybit_spot import decimal


def records(packet, *, processed_at):
    # A session is a composite source observation. Keep exact REST/message bytes
    # and their clocks in raw_events.payload, not a fabricated HTTP observation.
    payload={k:packet[k] for k in ('contract','url','status','snapshot','frames','processed_at')}
    payload=json.loads(canonical_json(payload))
    book=replay(payload);at=timestamp(processed_at)
    symbol=symbol_from_url(payload['url']);identity=instrument(symbol);version=stream_version(symbol)
    if at<book['available_at']:raise StreamError('IMPORT_BEFORE_CAPTURE')
    iid=deterministic_id('instrument',dict(venue='binance',symbol=symbol,type='spot'))
    digest=sha256(canonical_json(payload).encode()).hexdigest()
    eid=deterministic_id('raw_event',dict(provider='binance',kind='orderbook',instrument=iid,content_sha256=digest))
    raw=dict(event_id=eid,provider='binance',instrument_id=iid,source_event_at=book['source_event_at'],
             received_at=max(timestamp(payload['snapshot']['received_at']),*(timestamp(x['received_at']) for x in payload['frames'])),
             available_at=at,event_kind='orderbook',payload=payload,payload_sha256=digest,
             content_sha256=digest,schema_version='raw-binance-stream-session-1',collector_version=version,
             market_type='spot',symbol=symbol,first_observation_id=None)
    n=dict(snapshot_id=deterministic_id('snapshot',dict(event_id=eid,normalizer_version=version)),
           event_id=eid,instrument_id=iid,kind='orderbook',available_at=at,source_event_at=book['source_event_at'],
           bid=decimal(book['depth']['bids'][0][0]),ask=decimal(book['depth']['asks'][0][0]),
           bid_size=decimal(book['depth']['bids'][0][1]),ask_size=decimal(book['depth']['asks'][0][1]),
           depth=book['depth'],last=None,volume_24h=None,quality_flags=[],
           attributes=dict(normalizer_version=version,quote_ccy=identity['quote_asset'],base_asset=identity['base_asset'],update_id=book['update_id'],
                           depth_scope=book['depth_scope'],coverage=book['coverage'],stream_url=payload['url'],
                           time_basis='BINANCE_DEPTH_EVENT_E',capture_processed_at=payload['processed_at'],
                           raw_session_sha256=digest,usage='HISTORICAL_CAPTURE_NOT_RUNNING_FEED'))
    return raw,n
