"""Bybit Spot public REST collector + parser (M1-02). Read-only, no keys, stdlib HTTP.

fetch()  — performs one HTTPS GET and fixes `received_at` at the moment the body is fully read.
parse()  — turns an observation's original bytes into zero or more market events. Pure function,
           versioned by PARSER_VERSION; re-parsing never changes the stored observation.

Time semantics (contract M1-02):
  source_event_at    — only when Bybit states the time of the economic data itself
                       (orderbook `result.ts`). Otherwise NULL — never inferred.
  source_response_at — Bybit envelope field `time` (response time). Recorded, never used as event time.
"""
from __future__ import annotations

import hashlib
import json
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone

from gor.core.clock import Clock, Stopwatch

COLLECTOR_VERSION = "bybit-spot-collector-1.0.0"
PARSER_VERSION = "bybit-spot-parser-1.0.0"
BASE_URL = "https://api.bybit.com"
USER_AGENT = "gor-collector/1.0 (+read-only public market data)"
TIMEOUT_S = 10

# endpoint name -> (path template, event_kind)
ENDPOINTS = {
    "orderbook": ("/v5/market/orderbook?category=spot&symbol={symbol}&limit=50", "orderbook"),
    "tickers": ("/v5/market/tickers?category=spot&symbol={symbol}", "quote"),
    "kline_1m": ("/v5/market/kline?category=spot&symbol={symbol}&interval=1&limit=5", "kline"),
    "instruments_info": ("/v5/market/instruments-info?category=spot&symbol={symbol}", "universe"),
}

SAFE_HEADER_EXACT = {"content-type", "content-length", "date", "content-encoding"}
SAFE_HEADER_PREFIX = ("x-bapi-limit",)


def safe_headers(headers: dict) -> dict:
    """Allow-list: never persist cookies, auth or tracing headers."""
    out = {}
    for k, v in headers.items():
        lk = k.lower()
        if lk in SAFE_HEADER_EXACT or lk.startswith(SAFE_HEADER_PREFIX):
            out[lk] = v
    return dict(sorted(out.items()))


@dataclass
class HttpResult:
    endpoint: str
    request_url: str
    requested_at: datetime
    received_at: datetime | None
    latency_ms: float
    http_status: int | None
    headers: dict
    body: bytes
    sha256_at_receipt: str | None
    error: str | None = None

    @property
    def ok_transport(self) -> bool:
        return self.received_at is not None and self.http_status is not None


def fetch(endpoint: str, symbol: str, clock: Clock) -> HttpResult:
    path, _ = ENDPOINTS[endpoint]
    url = BASE_URL + path.format(symbol=symbol)
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json",
                                               "Accept-Encoding": "identity"})
    requested_at = clock.now()
    sw = Stopwatch()
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as r:
            body = r.read()
            received_at = clock.now()                    # fixed at actual receipt
            status, headers = r.status, dict(r.headers.items())
    except urllib.error.HTTPError as e:
        body = e.read() or b""
        received_at = clock.now()
        status, headers = e.code, dict((e.headers or {}).items())
    except Exception as e:  # transport failure: nothing was received
        return HttpResult(endpoint, url, requested_at, None, round(sw.elapsed_ms(), 3), None, {}, b"", None,
                          error=f"{type(e).__name__}: {e}")
    return HttpResult(endpoint, url, requested_at, received_at, round(sw.elapsed_ms(), 3), status,
                      safe_headers(headers), body, hashlib.sha256(body).hexdigest())


@dataclass
class ParsedEvent:
    event_kind: str
    content: dict
    content_json: str           # canonical text of the economic content
    content_sha256: str
    source_event_at: datetime | None
    source_time_field: str | None


@dataclass
class ParseResult:
    status: str                 # VALID | INVALID | NO_EVENT
    reason_codes: list[str]
    source_response_at: datetime | None
    events: list[ParsedEvent] = field(default_factory=list)


def _ms(v) -> datetime | None:
    try:
        return datetime.fromtimestamp(int(v) / 1000, tz=timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None


def _event(kind: str, content: dict, ts: datetime | None = None, ts_field: str | None = None) -> ParsedEvent:
    text = json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return ParsedEvent(kind, content, text, hashlib.sha256(text.encode("utf-8")).hexdigest(), ts, ts_field)


def _no_float(s: str):
    return s  # keep the source's numeric text; floats never enter content identity


def parse(endpoint: str, symbol: str, http_status: int, body: bytes) -> ParseResult:
    if http_status != 200:
        return ParseResult("INVALID", [f"HTTP_{http_status}"], None)
    try:
        doc = json.loads(body.decode("utf-8"), parse_float=_no_float)
    except Exception:
        return ParseResult("INVALID", ["INVALID_JSON"], None)
    if not isinstance(doc, dict):
        return ParseResult("INVALID", ["UNEXPECTED_SHAPE"], None)
    response_at = _ms(doc.get("time"))
    if doc.get("retCode") != 0:
        return ParseResult("INVALID", [f"RETCODE_{doc.get('retCode')}"], response_at)
    result = doc.get("result")
    if not isinstance(result, dict):
        return ParseResult("INVALID", ["MISSING_RESULT"], response_at)
    kind = ENDPOINTS[endpoint][1]
    events: list[ParsedEvent] = []
    if endpoint == "orderbook":
        if not {"b", "a", "ts"} <= set(result) or result.get("s") != symbol:
            return ParseResult("INVALID", ["ORDERBOOK_SHAPE"], response_at)
        ts = _ms(result["ts"])
        if ts is None:
            return ParseResult("INVALID", ["ORDERBOOK_TS_INVALID"], response_at)
        events.append(_event(kind, result, ts, "result.ts"))
    else:
        items = result.get("list")
        if not isinstance(items, list):
            return ParseResult("INVALID", ["MISSING_LIST"], response_at)
        for item in items:
            if endpoint == "kline_1m":
                if not (isinstance(item, list) and len(item) >= 7):
                    return ParseResult("INVALID", ["KLINE_SHAPE"], response_at)
                events.append(_event(kind, {"symbol": result.get("symbol", symbol), "interval": "1", "bar": item}))
            else:
                if not isinstance(item, dict) or item.get("symbol") != symbol:
                    return ParseResult("INVALID", ["ITEM_SHAPE"], response_at)
                events.append(_event(kind, item))
    if not events:
        return ParseResult("NO_EVENT", ["EMPTY_RESULT"], response_at)
    return ParseResult("VALID", [], response_at, events)
