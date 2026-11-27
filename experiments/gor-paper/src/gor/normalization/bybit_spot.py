"""M1-03 normalization of accepted Bybit raw events; no network or trading.

An old partial bar never becomes final just because normalization runs later.
Closed-bar evidence uses the ORIGINAL response time and receipt, not current time.
"""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from hashlib import sha256

from gor.core.canonical import canonical_json
from gor.core.clock import ensure_utc
from gor.core.ids import deterministic_id

VERSION = "bybit-spot-normalizer-1.0.0"
POLICY = {"source": "bybit", "market_type": "spot", "symbol": "BTCUSDT",
          "interval": "1m", "closure_grace_ms": 1000,
          "universe_scope": "SINGLE_INSTRUMENT", "decimal_scale": 12,
          "missing_source_time": "PRESERVE_NULL", "visibility": "PROCESSING_TIME"}
CONFIG_HASH = sha256(canonical_json(POLICY).encode()).hexdigest()
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


class NormalizationError(ValueError):
    pass


@dataclass
class Result:
    table: str | None
    record: dict | None
    reason: str | None = None


def decimal(value, *, zero=False):
    if isinstance(value, (float, bool)):
        raise NormalizationError("FLOAT_OR_BOOL")
    try:
        d = Decimal(str(value))
        exact = d.quantize(Decimal("0.000000000001"))
    except (InvalidOperation, ValueError):
        raise NormalizationError("INVALID_DECIMAL")
    if not d.is_finite() or d < 0 or (d == 0 and not zero):
        raise NormalizationError("NONPOSITIVE_OR_NONFINITE")
    if exact != d or d >= Decimal("1000000000000000000"):
        raise NormalizationError("NUMERIC_30_12_OVERFLOW_OR_ROUNDING")
    return exact


def millis(value):
    if isinstance(value, bool) or not str(value).isdigit():
        raise NormalizationError("INVALID_MILLISECONDS")
    try:
        return EPOCH + timedelta(milliseconds=int(value))
    except OverflowError:
        raise NormalizationError("INVALID_MILLISECONDS")


def normalize(event, instrument, *, source_response_at, processed_at):
    processed_at = ensure_utc(processed_at)
    received = ensure_utc(event["received_at"])
    raw_available = ensure_utc(event["available_at"])
    if raw_available < received or processed_at < raw_available:
        raise NormalizationError("FUTURE_OR_BACKDATED_INPUT")
    if (event["provider"], event["market_type"], event["symbol"]) != ("bybit", "spot", "BTCUSDT"):
        raise NormalizationError("OUT_OF_SCOPE")
    if (instrument["instrument_id"] != event["instrument_id"] or
        (instrument["venue"], instrument["symbol"], instrument["instrument_type"], instrument["base_asset"], instrument["quote_asset"]) !=
        ("bybit", "BTCUSDT", "spot", "BTC", "USDT")):
        raise NormalizationError("INSTRUMENT_MISMATCH")
    payload = event["payload"]
    if sha256(canonical_json(payload).encode()).hexdigest() != event["content_sha256"]:
        raise NormalizationError("CONTENT_HASH_MISMATCH")
    kind = event["event_kind"]
    if payload.get("s" if kind == "orderbook" else "symbol") != event["symbol"]:
        raise NormalizationError("PAYLOAD_SYMBOL_MISMATCH")
    sea = event["source_event_at"]
    if sea is not None:
        sea = ensure_utc(sea)
        if sea > received:
            raise NormalizationError("FUTURE_SOURCE_TIME")
    identity = {"event_id": event["event_id"], "kind": kind,
                "normalizer_version": VERSION, "config_hash": CONFIG_HASH}
    base = {"event_id": event["event_id"], "instrument_id": event["instrument_id"],
            "available_at": processed_at}
    if kind in ("quote", "orderbook"):
        record = base | {"snapshot_id": deterministic_id("snapshot", identity), "kind": kind,
                         "source_event_at": sea, "last": None, "volume_24h": None,
                         "depth": None, "attributes": {"normalizer_version": VERSION,
                         "config_hash": CONFIG_HASH, "quote_currency": "USDT", "size_unit": "BTC"},
                         "quality_flags": ["BATCH_NORMALIZED"]}
        if kind == "quote":
            if sea is not None:
                raise NormalizationError("QUOTE_SOURCE_TIME_NOT_PROVIDED")
            record.update(bid=decimal(payload["bid1Price"]), ask=decimal(payload["ask1Price"]),
                          bid_size=decimal(payload["bid1Size"]), ask_size=decimal(payload["ask1Size"]),
                          last=decimal(payload["lastPrice"]), volume_24h=decimal(payload["volume24h"], zero=True))
            record["attributes"].update(volume_24h_unit="BTC", turnover_24h_usdt=str(decimal(payload["turnover24h"], zero=True)))
            record["quality_flags"] += ["SOURCE_TIME_UNAVAILABLE", "NO_ORDERBOOK_DEPTH"]
        else:
            if sea is None or millis(payload["ts"]) != sea:
                raise NormalizationError("ORDERBOOK_SOURCE_TIME_MISMATCH")
            sides = {}
            for side, field in (("bids", "b"), ("asks", "a")):
                levels = payload[field]
                if not levels or any(len(level) != 2 for level in levels):
                    raise NormalizationError("INVALID_DEPTH")
                values = [(decimal(p), decimal(q)) for p, q in levels]
                prices = [p for p, q in values]
                if any((a <= b if side == "bids" else a >= b) for a, b in zip(prices, prices[1:])):
                    raise NormalizationError("UNSORTED_OR_DUPLICATE_DEPTH")
                sides[side] = [[str(p), str(q)] for p, q in values]
            record.update(bid=Decimal(sides["bids"][0][0]), ask=Decimal(sides["asks"][0][0]),
                          bid_size=Decimal(sides["bids"][0][1]), ask_size=Decimal(sides["asks"][0][1]), depth=sides)
            record["attributes"].update(update_id=payload.get("u"), sequence=payload.get("seq"),
                                         source_time_field="result.ts", matching_engine_time_ms=payload.get("cts"))
        if record["bid"] > record["ask"]:
            raise NormalizationError("CROSSED_MARKET")
        return Result("market_snapshots", record)
    if kind == "kline":
        if sea is not None:
            raise NormalizationError("KLINE_SOURCE_TIME_NOT_PROVIDED")
        bar = payload["bar"]
        if payload["interval"] != "1" or len(bar) != 7:
            raise NormalizationError("UNSUPPORTED_BAR")
        opened = millis(bar[0])
        if int(bar[0]) % 60000:
            raise NormalizationError("UNALIGNED_BAR")
        closed = opened + timedelta(minutes=1)  # exclusive period end
        if source_response_at is None:
            return Result(None, None, "CLOSURE_UNVERIFIABLE")
        response_at = ensure_utc(source_response_at)
        if response_at > received:
            raise NormalizationError("FUTURE_RESPONSE_TIME")
        if min(response_at, received) < closed + timedelta(milliseconds=POLICY["closure_grace_ms"]):
            return Result(None, None, "OPEN_AT_OBSERVATION")
        op, hi, lo, cl = [decimal(v) for v in bar[1:5]]
        if not lo <= min(op, cl) <= max(op, cl) <= hi:
            raise NormalizationError("INVALID_OHLC")
        return Result("klines", base | {"kline_id": deterministic_id("kline", identity), "interval": "1m",
                      "open_time": opened, "close_time": closed, "open": op, "high": hi,
                      "low": lo, "close": cl, "volume_base": decimal(bar[5], zero=True),
                      "volume_quote": decimal(bar[6], zero=True), "trades": None})
    if kind == "universe":
        if sea is not None or (payload.get("baseCoin"), payload.get("quoteCoin")) != ("BTC", "USDT"):
            raise NormalizationError("UNIVERSE_IDENTITY_MISMATCH")
        if payload.get("status") != "Trading":
            raise NormalizationError("UNSUPPORTED_INSTRUMENT_STATUS")
        # Single-pair observation, never a claim of full-venue coverage.
        return Result("universe_snapshots", {"universe_snapshot_id": deterministic_id("universe_snapshot", identity),
                      "event_id": event["event_id"], "venue": "bybit", "available_at": processed_at,
                      "member_count": 1, "payload_sha256": event["content_sha256"]})
    raise NormalizationError("UNSUPPORTED_EVENT_KIND")
