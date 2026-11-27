"""BTCUSDT REST normalization. Unknown event time remains unknown forever."""
from hashlib import sha256
from gor.collectors.binance_spot import validate_content
from gor.core.canonical import canonical_json
from gor.core.clock import ensure_utc
from gor.core.ids import deterministic_id
from gor.normalization.bybit_spot import Result, decimal

VERSION = 'binance-spot-normalizer-0.1.0'
POLICY = {'source':'binance','market_type':'spot','symbol':'BTCUSDT',
          'missing_source_time':'PRESERVE_NULL','visibility':'PROCESSING_TIME',
          'universe_scope':'SINGLE_INSTRUMENT','decimal_scale':12}
CONFIG_HASH = sha256(canonical_json(POLICY).encode()).hexdigest()


def normalize(event, instrument, *, source_response_at, processed_at):
    processed_at=ensure_utc(processed_at)
    received=ensure_utc(event['received_at']);available=ensure_utc(event['available_at'])
    if received>available or available>processed_at:
        raise ValueError('FUTURE_OR_BACKDATED_INPUT')
    if (event['provider'],event['market_type'],event['symbol'])!=('binance','spot','BTCUSDT'):
        raise ValueError('OUT_OF_SCOPE')
    if (instrument['venue'],instrument['symbol'],instrument['instrument_type'],instrument['base_asset'],instrument['quote_asset'])!=('binance','BTCUSDT','spot','BTC','USDT') or instrument['instrument_id']!=event['instrument_id']:
        raise ValueError('INSTRUMENT_MISMATCH')
    if event['source_event_at'] is not None:
        raise ValueError('REST_EVENT_TIME_NOT_PROVIDED')
    payload=event['payload']
    if sha256(canonical_json(payload).encode()).hexdigest()!=event['content_sha256']:
        raise ValueError('CONTENT_HASH_MISMATCH')
    kind=event['event_kind'];validate_content(kind,payload)
    identity={'event_id':event['event_id'],'kind':kind,'normalizer_version':VERSION,'config_hash':CONFIG_HASH}
    base={'event_id':event['event_id'],'instrument_id':event['instrument_id'],'available_at':processed_at}
    if kind=='universe':
        return Result('universe_snapshots',{'universe_snapshot_id':deterministic_id('universe_snapshot',identity),
                      'event_id':event['event_id'],'venue':'binance','available_at':processed_at,
                      'member_count':1,'payload_sha256':event['content_sha256']})
    attributes={'normalizer_version':VERSION,'config_hash':CONFIG_HASH,'quote_ccy':'USDT','base_asset':'BTC',
                'time_basis':'RECEIPT_ONLY_NOT_MARKET_EVENT','universe_scope':'SINGLE_INSTRUMENT'}
    n=base|{'snapshot_id':deterministic_id('snapshot',identity),'kind':kind,'source_event_at':None,
            'last':None,'volume_24h':None,'depth':None,'attributes':attributes,
            'quality_flags':['SOURCE_TIME_UNAVAILABLE']}
    if kind=='orderbook':
        sides={s:[[str(decimal(p)),str(decimal(q))] for p,q in payload[s]] for s in ('bids','asks')}
        n.update(depth=sides,bid=decimal(sides['bids'][0][0]),ask=decimal(sides['asks'][0][0]),
                 bid_size=decimal(sides['bids'][0][1]),ask_size=decimal(sides['asks'][0][1]))
        attributes['update_id']=payload['lastUpdateId']
    else:
        n.update(bid=decimal(payload['bidPrice']),ask=decimal(payload['askPrice']),
                 bid_size=decimal(payload['bidQty']),ask_size=decimal(payload['askQty']))
        n['quality_flags'].append('NO_ORDERBOOK_DEPTH')
    return Result('market_snapshots',n)
