"""Bounded public Binance Spot REST reads. No keys, orders, retries or redirects.

REST depth/bookTicker have NO market event timestamp. Preserve NULL; serverTime
and HTTP Date are diagnostics only. A valid parse is not execution eligibility.
"""
from __future__ import annotations
import base64
import io
import os
from pathlib import Path
import subprocess
import sys
import hashlib
import json
import urllib.error
import urllib.request
from decimal import Decimal
from gor.collectors.bybit_spot import HttpResult, ParseResult, _event
from gor.core.clock import Clock, Stopwatch, ensure_utc
from gor.core.instruments import INSTRUMENTS, instrument
from gor.normalization.bybit_spot import decimal, millis, NormalizationError

COLLECTOR_VERSION = 'binance-spot-collector-0.1.0'
PARSER_VERSION = 'binance-spot-parser-0.1.0'
BASE_URL = 'https://data-api.binance.vision'
MAX_BYTES = 1_000_000
TIMEOUT_S = 10
def endpoints(symbol='BTCUSDT'):
    instrument(symbol)
    return {
        'server_time': '/api/v3/time',
        'exchange_info': '/api/v3/exchangeInfo?symbol='+symbol,
        'orderbook': '/api/v3/depth?symbol='+symbol+'&limit=100',
        'book_ticker': '/api/v3/ticker/bookTicker?symbol='+symbol,
    }

ENDPOINTS = endpoints()
SAFE_HEADERS = {'content-type','content-length','date','content-encoding','retry-after'}

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _run_worker(command, *, timeout):
    env = dict(os.environ)
    env['PYTHONPATH'] = str(Path(__file__).resolve().parents[2]) + os.pathsep + env.get('PYTHONPATH','')
    try:
        return subprocess.run(command, capture_output=True, check=True, timeout=timeout, env=env).stdout
    except subprocess.TimeoutExpired as exc:
        # subprocess.run kills and waits for its child, closing the network socket.
        raise TimeoutError('TOTAL_REQUEST_DEADLINE') from exc


class TransportResponse(io.BytesIO):
    def __init__(self, result):
        super().__init__(base64.b64decode(result['body']))
        self.status = result['status']
        self.headers = result['headers']
        self.transport_error = result['error']


def _open(request, timeout):
    scope = next(((k,symbol) for symbol in INSTRUMENTS for k,v in endpoints(symbol).items() if BASE_URL+v == request.full_url),None)
    if scope is None or request.get_method()!='GET':
        raise ValueError('OUT_OF_SCOPE')
    endpoint,symbol=scope
    output = _run_worker([sys.executable,'-B','-m','gor.collectors.binance_http',endpoint,symbol],timeout=timeout)
    return TransportResponse(json.loads(output))


def _scope(endpoint, symbol):
    instrument(symbol)
    if endpoint not in ENDPOINTS:
        raise ValueError('Only declared public instrument endpoints are supported')


def fetch(endpoint: str, symbol: str, clock: Clock) -> HttpResult:
    _scope(endpoint, symbol)
    url = BASE_URL + endpoints(symbol)[endpoint]
    request = urllib.request.Request(url, method='GET', headers={
        'User-Agent':'gor-binance/0.1 (read-only public data)',
        'Accept':'application/json', 'Accept-Encoding':'identity'})
    started = ensure_utc(clock.now())
    timer = Stopwatch()
    body, headers, status, received = b'', {}, None, None
    try:
        try:
            response = _open(request, timeout=TIMEOUT_S)
        except urllib.error.HTTPError as exc:
            response = exc
        with response:
            status = response.status
            headers = {k.lower():str(v) for k,v in response.headers.items()
                       if k.lower() in SAFE_HEADERS or k.lower().startswith('x-mbx-used-weight')}
            body = response.read(MAX_BYTES + 1)
            received = ensure_utc(clock.now())
            transport_error = getattr(response,'transport_error',None)
        length = headers.get('content-length')
        if transport_error:
            error = transport_error
        elif len(body) > MAX_BYTES:
            error = 'BODY_TOO_LARGE'
        elif length is not None and (not length.isdigit() or int(length)!=len(body)):
            error = 'INCOMPLETE_BODY'
        elif received < started:
            error = 'CLOCK_REGRESSION'
        elif headers.get('content-encoding','identity').lower() not in ('identity',''):
            error = 'UNSUPPORTED_ENCODING'
        else:
            error = None
        if error:
            # The payload is incomplete/unusable: never enter received-observation storage.
            return HttpResult(endpoint,url,started,None,round(timer.elapsed_ms(),3),status,
                              headers,b'',None,error)
    except Exception as exc:
        return HttpResult(endpoint,url,started,None,round(timer.elapsed_ms(),3),status,headers,b'',None,
                          type(exc).__name__)
    return HttpResult(endpoint,url,started,received,round(timer.elapsed_ms(),3),status,
                      dict(sorted(headers.items())),body,hashlib.sha256(body).hexdigest())


def _pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError('DUPLICATE_JSON_KEY')
        result[key] = value
    return result


def _bad_number(value):
    raise ValueError('NONSTANDARD_JSON_NUMBER')


def _positive(value):
    if not isinstance(value,str) or len(value)>60:
        raise ValueError('DECIMAL_STRING_REQUIRED')
    return decimal(value)


def validate_content(kind: str, content: dict, symbol='BTCUSDT') -> None:
    """Used at parse AND normalization; rehashed malformed payloads are rejected."""
    identity=instrument(symbol)
    if not isinstance(content,dict) or content.get('symbol')!=symbol:
        raise ValueError('SYMBOL_MISMATCH')
    if kind=='orderbook':
        update = content.get('lastUpdateId')
        if type(update) is not int or not 0<=update<2**63:
            raise ValueError('INVALID_UPDATE_ID')
        tops = []
        for side in ('bids','asks'):
            levels = content.get(side)
            if not isinstance(levels,list) or not 1<=len(levels)<=100:
                raise ValueError('INVALID_DEPTH')
            prices=[]
            for level in levels:
                if not isinstance(level,list) or len(level)!=2:
                    raise ValueError('INVALID_LEVEL')
                price, _ = map(_positive,level)
                if prices and (price>=prices[-1] if side=='bids' else price<=prices[-1]):
                    raise ValueError('UNSORTED_OR_DUPLICATE_DEPTH')
                prices.append(price)
            tops.append(prices[0])
        if tops[0]>=tops[1]:
            raise ValueError('CROSSED_OR_LOCKED_BOOK')
    elif kind=='quote':
        values = [_positive(content[k]) for k in ('bidPrice','bidQty','askPrice','askQty')]
        if values[0]>=values[2]:
            raise ValueError('CROSSED_OR_LOCKED_BOOK')
    elif kind=='universe':
        if (content.get('baseAsset'),content.get('quoteAsset'),content.get('status'))!=(identity['base_asset'],identity['quote_asset'],'TRADING') or content.get('isSpotTradingAllowed') is not True:
            raise ValueError('INSTRUMENT_NOT_TRADING_SPOT')
        if not isinstance(content.get('filters'),list):
            raise ValueError('INVALID_FILTERS')
    else:
        raise ValueError('UNSUPPORTED_KIND')


def parse(endpoint: str, symbol: str, http_status: int, body: bytes) -> ParseResult:
    _scope(endpoint,symbol)
    if http_status!=200:
        return ParseResult('INVALID',[f'HTTP_{http_status}'],None)
    if not isinstance(body,bytes) or len(body)>MAX_BYTES:
        return ParseResult('INVALID',['BODY_TOO_LARGE_OR_INVALID'],None)
    try:
        doc = json.loads(body.decode('utf-8'),object_pairs_hook=_pairs,parse_constant=_bad_number,parse_float=_bad_number)
        if not isinstance(doc,dict):
            raise ValueError('UNEXPECTED_SHAPE')
        if 'code' in doc:
            raise ValueError('BINANCE_ERROR_RESPONSE')
        if endpoint=='server_time':
            if type(doc.get('serverTime')) is not int or doc['serverTime']<0:
                raise ValueError('INVALID_SERVER_TIME')
            return ParseResult('NO_EVENT',['SERVER_CLOCK_DIAGNOSTIC_ONLY'],millis(doc['serverTime']))
        if endpoint=='orderbook':
            if 'symbol' in doc and doc['symbol']!=symbol:
                raise ValueError('SYMBOL_MISMATCH')
            kind, content = 'orderbook',dict(doc,symbol=symbol)
        elif endpoint=='book_ticker':
            kind, content = 'quote',doc
        else:
            items=doc.get('symbols')
            if not isinstance(items,list) or len(items)!=1:
                raise ValueError('SINGLE_PAIR_REQUIRED')
            kind, content = 'universe',items[0]
        validate_content(kind,content,symbol)
        return ParseResult('VALID',[],None,[_event(kind,content)])
    except (ValueError,KeyError,TypeError,ArithmeticError,RecursionError) as exc:
        reason = str(exc) if isinstance(exc,NormalizationError) else type(exc).__name__
        return ParseResult('INVALID',['INVALID_BINANCE_PAYLOAD:'+reason],None)
