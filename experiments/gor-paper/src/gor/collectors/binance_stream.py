"""Bounded allowlisted diff-depth reconstruction and offline receipt replay.

Only the price interval covered by the initial REST snapshot is exposed. Bytes
are WebSocket message payloads (after protocol deframing), not TCP wire frames.
"""
import base64
from datetime import datetime
from hashlib import sha256
import json
from gor.collectors.binance_spot import parse, _pairs, _bad_number, BASE_URL, endpoints
from gor.core.clock import ensure_utc, ClockError
from gor.core.instruments import instrument, stream_url, symbol_from_url
from gor.normalization.bybit_spot import decimal, millis

VERSION = 'binance-stream-0.1.0'
WS_URL = stream_url()
MAX_FRAME_BYTES = 65536
MAX_MESSAGES = 256
MAX_TOTAL_BYTES = 2_000_000
MAX_LEVELS = 1000
MAX_AGE_MS = 5000

class StreamError(ValueError): pass

def timestamp(value):
    try:
        return ensure_utc(datetime.fromisoformat(value.replace('Z','+00:00')) if isinstance(value,str) else value)
    except (ValueError,TypeError,AttributeError,ClockError) as exc:
        raise StreamError('INVALID_TIME') from exc

def receipt(body, received_at):
    if not isinstance(body,bytes) or not 0<len(body)<=MAX_FRAME_BYTES:
        raise StreamError('MESSAGE_SIZE_LIMIT')
    return dict(body_b64=base64.b64encode(body).decode('ascii'),sha256=sha256(body).hexdigest(),received_at=timestamp(received_at))

def body_bytes(item):
    try:
        encoded=item['body_b64']
        if not isinstance(encoded,str) or len(encoded)>4*((MAX_FRAME_BYTES+2)//3):
            raise StreamError('MESSAGE_SIZE_LIMIT')
        body=base64.b64decode(encoded,validate=True)
        if not 0<len(body)<=MAX_FRAME_BYTES or sha256(body).hexdigest()!=item['sha256']:
            raise StreamError('RECEIPT_HASH_OR_SIZE')
        timestamp(item['received_at'])
        return body
    except (ValueError,KeyError,TypeError) as exc:
        raise StreamError('INVALID_RECEIPT:'+str(exc)) from exc

def decode_frame(item, symbol='BTCUSDT'):
    try:
        doc=json.loads(body_bytes(item).decode('utf8'),object_pairs_hook=_pairs,parse_constant=_bad_number,parse_float=_bad_number)
        instrument(symbol)
        if not isinstance(doc,dict) or doc.get('e')!='depthUpdate' or doc.get('s')!=symbol:
            raise StreamError('WRONG_STREAM_EVENT')
        for key in ('U','u','E'):
            if type(doc.get(key)) is not int or not 0<=doc[key]<2**63:
                raise StreamError('INVALID_SEQUENCE_OR_TIME')
        if doc['U']>doc['u']:raise StreamError('INVALID_SEQUENCE_RANGE')
        doc['at']=millis(doc['E'])
        for side in ('b','a'):
            levels=doc.get(side)
            if not isinstance(levels,list) or len(levels)>MAX_LEVELS:raise StreamError('LEVEL_LIMIT')
            result={}
            for level in levels:
                if not isinstance(level,list) or len(level)!=2 or any(not isinstance(x,str) or len(x)>60 for x in level):
                    raise StreamError('INVALID_LEVEL')
                p,q=decimal(level[0]),decimal(level[1],zero=True)
                if p in result:raise StreamError('DUPLICATE_LEVEL')
                result[p]=q
            doc[side]=result
        return doc
    except (ValueError,TypeError,KeyError,ArithmeticError,RecursionError) as exc:
        raise StreamError('INVALID_FRAME:'+str(exc)) from exc

class Book:
    def __init__(self,snapshot_body,snapshot_received_at,symbol='BTCUSDT'):
        instrument(symbol);self.symbol=symbol
        result=parse('orderbook',symbol,200,snapshot_body)
        if result.status!='VALID':raise StreamError('INVALID_SNAPSHOT')
        payload=result.events[0].content
        self.update_id=payload['lastUpdateId']
        self.sides={s:{decimal(p):decimal(q) for p,q in payload[s]} for s in ('bids','asks')}
        self.bounds={'bids':min(self.sides['bids']),'asks':max(self.sides['asks'])}
        self.snapshot_received_at=timestamp(snapshot_received_at)
        self.source_at=self.received_at=self.processed_at=None
        self.last_observed_at=self.last_checked_at=None
        self.state='BRIDGING'
    def invalidate(self):
        self.state='INVALIDATED';self.sides={}
    def apply(self,item,processed_at):
        try:
            if self.state=='INVALIDATED':raise StreamError('INVALIDATED')
            at=timestamp(processed_at);rcv=timestamp(item['received_at']);d=decode_frame(item,self.symbol)
            if rcv>at or self.snapshot_received_at>at:raise StreamError('FUTURE_RECEIPT')
            if self.last_checked_at and at<self.last_checked_at:raise StreamError('PROCESSING_TIME_REGRESSION')
            if self.last_observed_at and rcv<self.last_observed_at:raise StreamError('RECEIPT_TIME_REGRESSION')
            self.last_checked_at=at;self.last_observed_at=rcv
            if d['u']<=self.update_id:return False
            if d['U']>self.update_id+1:raise StreamError('SEQUENCE_GAP')
            if d['at']>rcv:raise StreamError('FUTURE_SOURCE_TIME')
            if (at-d['at']).total_seconds()*1000>MAX_AGE_MS:raise StreamError('STALE_SOURCE_TIME')
            if self.source_at and d['at']<self.source_at:raise StreamError('SOURCE_TIME_REGRESSION')
            sides={s:dict(v) for s,v in self.sides.items()}
            for side,key in (('bids','b'),('asks','a')):
                for p,q in d[key].items():
                    if (side=='bids' and p<self.bounds[side]) or (side=='asks' and p>self.bounds[side]):continue
                    if q:sides[side][p]=q
                    else:sides[side].pop(p,None)
                if not sides[side]:raise StreamError('COVERAGE_EXHAUSTED')
                if len(sides[side])>MAX_LEVELS:raise StreamError('BOOK_LEVEL_LIMIT')
            if max(sides['bids'])>=min(sides['asks']):raise StreamError('CROSSED_BOOK')
            self.sides=sides;self.update_id=d['u'];self.source_at=d['at'];self.received_at=rcv;self.processed_at=at;self.state='SYNCED'
            return True
        except (ValueError,TypeError,KeyError,ArithmeticError,ClockError) as exc:
            self.invalidate()
            raise StreamError(str(exc)) from exc
    def view(self,at):
        if self.state!='SYNCED':raise StreamError(self.state if self.state=='INVALIDATED' else 'NOT_SYNCED')
        at=timestamp(at)
        if at<self.last_checked_at or (at-self.source_at).total_seconds()*1000>MAX_AGE_MS:
            self.invalidate();raise StreamError('STALE_OR_BACKDATED_VIEW')
        return dict(depth={s:[[str(p),str(self.sides[s][p])] for p in sorted(self.sides[s],reverse=s=='bids')] for s in ('bids','asks')},
                    update_id=self.update_id,source_event_at=self.source_at,received_at=self.received_at,
                    available_at=at,coverage={s:str(p) for s,p in self.bounds.items()},depth_scope='VERIFIED_INITIAL_PRICE_INTERVAL')

def replay(packet):
    """Reconstruct the terminal book solely from hash-checked original messages."""
    try:
        symbol=symbol_from_url(packet['url'])
        if packet['contract']!='gor-binance-stream-session-v1' or packet['status']!='SYNCED':
            raise StreamError('UNUSABLE_SESSION')
        frames=packet['frames'];snap=packet['snapshot'];at=timestamp(packet['processed_at'])
        # Legacy BTC sessions predate URL receipts. Every new RLC snapshot must
        # retain its instrument-specific REST request scope as well as bytes.
        if (symbol!='BTCUSDT' or 'request_url' in snap) and snap.get('request_url')!=BASE_URL+endpoints(symbol)['orderbook']:
            raise StreamError('SNAPSHOT_SCOPE_MISMATCH')
        if not isinstance(frames,list) or not 1<=len(frames)<=MAX_MESSAGES:raise StreamError('MESSAGE_COUNT_LIMIT')
        if snap['http_status']!=200:raise StreamError('SNAPSHOT_HTTP_ERROR')
        raw=body_bytes(snap);sr=timestamp(snap['received_at']);rq=timestamp(snap['requested_at'])
        if not timestamp(frames[0]['received_at'])<=rq<=sr<=at:raise StreamError('SNAPSHOT_ORDER')
        b=Book(raw,sr,symbol)
        if b.update_id<decode_frame(frames[0],symbol)['U']:raise StreamError('SNAPSHOT_TOO_OLD')
        total=len(raw);previous=None
        for item in frames:
            total+=len(body_bytes(item))
            if total>MAX_TOTAL_BYTES:raise StreamError('TOTAL_BYTES_LIMIT')
            rcv=timestamp(item['received_at'])
            if rcv>at:raise StreamError('RECEIPT_AFTER_TERMINAL_TIME')
            if previous and rcv<previous:raise StreamError('RECEIPT_TIME_REGRESSION')
            previous=rcv
            # Receipt during initialization becomes usable only after the snapshot.
            b.apply(item,max(sr,rcv))
        return b.view(at)
    except (ValueError,KeyError,TypeError,ArithmeticError,ClockError) as exc:
        raise StreamError('REPLAY:'+str(exc)) from exc
