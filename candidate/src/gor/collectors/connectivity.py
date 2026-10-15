"""M1-01 — VPS connectivity probe (read-only, public endpoints only, stdlib only).

For each source it checks five capabilities — server time, best quote, orderbook, klines,
instrument universe — and records HTTP status, latency, the timestamp field that can serve as
`source_event_at`, rate-limit headers and clock skew. No keys, no private endpoints, no orders.

Status contract (per check, per source, overall):
  PASS    — executed and the evidence satisfies the criterion
  FAIL    — executed, but the result does not satisfy the criterion
  BLOCKED — could not be executed because of an infrastructure restriction
            (DNS, refused/timeout, proxy/policy denial, HTTP 403/451 geo-restriction)
BLOCKED is never PASS.

Usage:  python3 -m gor.collectors.connectivity --out connectivity_report.json
"""
from __future__ import annotations

import argparse
import json
import platform
import socket
import statistics
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from gor.core.canonical import canonical_json
from gor.core.clock import Stopwatch, SystemClock
from gor.core.hashing import sha256_hex

PROBE_VERSION = "m1-01-probe-1.1.1"
USER_AGENT = "gor-connectivity-probe/1.0 (+read-only public market data)"
TIMEOUT_S = 10
MAX_BYTES = 2_000_000
CAPABILITIES = ("time", "quote", "orderbook", "klines", "universe")
CLOCK = SystemClock()


# ------------------------------------------------------------------ helpers
def _ms_to_iso(ms) -> str | None:
    try:
        return datetime.fromtimestamp(int(ms) / 1000, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    except (TypeError, ValueError, OverflowError):
        return None


def _s_to_iso(s) -> str | None:
    try:
        return datetime.fromtimestamp(float(Decimal(str(s))), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    except Exception:
        return None


def _iso(s) -> str | None:
    try:
        return datetime.fromisoformat(str(s).replace("Z", "+00:00")).astimezone(timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ")
    except Exception:
        return None


def classify_error(exc: BaseException | None, http_status: int | None) -> tuple[str, str]:
    """Map a transport outcome to (status, reason)."""
    if http_status is not None:
        if http_status in (403, 451):
            return "BLOCKED", f"HTTP_{http_status}_ACCESS_RESTRICTED"
        if http_status == 407:
            return "BLOCKED", "HTTP_407_PROXY_DENIED"
        if http_status == 429:
            return "FAIL", "HTTP_429_RATE_LIMITED"
        if http_status >= 400:
            return "FAIL", f"HTTP_{http_status}"
        return "PASS", "OK"
    if exc is None:
        return "FAIL", "NO_RESPONSE"
    text = repr(exc).lower()
    if isinstance(exc, socket.gaierror) or "name or service not known" in text or "temporary failure in name" in text:
        return "BLOCKED", "DNS_RESOLUTION_FAILED"
    if isinstance(exc, (TimeoutError, socket.timeout)) or "timed out" in text:
        return "BLOCKED", "TIMEOUT"
    if "refused" in text or "unreachable" in text or "tunnel" in text or "proxy" in text or "reset" in text:
        return "BLOCKED", "CONNECTION_REFUSED_OR_POLICY"
    if "certificate" in text or "ssl" in text:
        return "FAIL", "TLS_ERROR"
    return "BLOCKED", "NETWORK_ERROR"


def fetch(url: str, max_bytes: int = MAX_BYTES) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    sw = Stopwatch()
    received_at = None
    status = None
    headers = {}
    body = b""
    exc = None
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as r:
            body = r.read(max_bytes + 1)
            received_at = CLOCK.now()
            status = r.status
            headers = {k.lower(): v for k, v in r.headers.items()}
    except urllib.error.HTTPError as e:
        received_at = CLOCK.now()
        status = e.code
        headers = {k.lower(): v for k, v in (e.headers or {}).items()}
        try:
            body = e.read(4096)
        except Exception:
            body = b""
    except Exception as e:  # noqa: BLE001 — classified below
        exc = e
    latency = round(sw.elapsed_ms(), 1)
    st, reason = classify_error(exc, status)
    data = None
    truncated = len(body) > max_bytes
    if st == "PASS" and truncated:
        st, reason = "FAIL", "PAYLOAD_EXCEEDS_PROBE_CAP"
    elif st == "PASS":
        try:
            data = json.loads(body)
        except Exception:
            st, reason = "FAIL", "INVALID_JSON"
    rate = {k: v for k, v in headers.items()
            if any(t in k for t in ("limit", "weight", "remaining", "retry-after"))}
    return {
        "url": url, "status": st, "reason": reason, "http_status": status, "latency_ms": latency,
        "bytes": len(body), "truncated": truncated,
        "received_at": received_at.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if received_at else None,
        "rate_limit_headers": rate, "body_excerpt": None if st == "PASS" else body[:300].decode("utf-8", "replace"),
        "_data": data,
    }


# ------------------------------------------------------------------ source definitions
# Each check: (capability, url, validator(data) -> (ok, source_event_at_field, sample_iso, notes))
def _v(ok, field=None, sample=None, notes=""):
    return bool(ok), field, sample, notes


SOURCES = {
    "binance_spot": {
        "base": "https://api.binance.com",
        "checks": [
            ("time", "/api/v3/time", lambda d: _v("serverTime" in d, "serverTime", _ms_to_iso(d.get("serverTime")))),
            ("quote", "/api/v3/ticker/bookTicker?symbol=BTCUSDT",
             lambda d: _v({"bidPrice", "askPrice"} <= set(d), None, None, "REST bookTicker has no event timestamp")),
            ("orderbook", "/api/v3/depth?symbol=BTCUSDT&limit=20",
             lambda d: _v(d.get("bids") and d.get("asks"), None, None,
                          "REST depth has lastUpdateId but no timestamp; WS depth stream carries event time E")),
            ("klines", "/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=5",
             lambda d: _v(isinstance(d, list) and len(d) > 0 and len(d[0]) >= 7, "openTime(+interval); closeTime",
                          _ms_to_iso(d[-1][0]), "last bar may be open: closeTime > received_at")),
            ("universe", "/api/v3/exchangeInfo?symbol=BTCUSDT",
             lambda d: _v(d.get("symbols"), "serverTime", _ms_to_iso(d.get("serverTime")))),
        ],
        "server_time": lambda d: int(d["serverTime"]),
    },
    "binance_data_mirror": {
        "base": "https://data-api.binance.vision",
        "checks": [
            ("time", "/api/v3/time", lambda d: _v("serverTime" in d, "serverTime", _ms_to_iso(d.get("serverTime")))),
            ("quote", "/api/v3/ticker/bookTicker?symbol=BTCUSDT",
             lambda d: _v({"bidPrice", "askPrice"} <= set(d), None, None, "no event timestamp")),
            ("orderbook", "/api/v3/depth?symbol=BTCUSDT&limit=20",
             lambda d: _v(d.get("bids") and d.get("asks"), None, None, "no timestamp in REST depth")),
            ("klines", "/api/v3/klines?symbol=BTCUSDT&interval=1m&limit=5",
             lambda d: _v(isinstance(d, list) and len(d) > 0, "openTime(+interval); closeTime", _ms_to_iso(d[-1][0]))),
            ("universe", "/api/v3/exchangeInfo?symbol=BTCUSDT",
             lambda d: _v(d.get("symbols"), "serverTime", _ms_to_iso(d.get("serverTime")))),
        ],
        "server_time": lambda d: int(d["serverTime"]),
    },
    "bybit_spot": {
        "base": "https://api.bybit.com",
        "checks": [
            ("time", "/v5/market/time", lambda d: _v(d.get("retCode") == 0, "time", _ms_to_iso(d.get("time")))),
            ("quote", "/v5/market/tickers?category=spot&symbol=BTCUSDT",
             lambda d: _v(d.get("retCode") == 0 and d["result"]["list"], "time", _ms_to_iso(d.get("time")))),
            ("orderbook", "/v5/market/orderbook?category=spot&symbol=BTCUSDT&limit=50",
             lambda d: _v(d.get("retCode") == 0 and d["result"].get("b") and d["result"].get("a"),
                          "result.ts", _ms_to_iso(d["result"].get("ts")))),
            ("klines", "/v5/market/kline?category=spot&symbol=BTCUSDT&interval=1&limit=5",
             lambda d: _v(d.get("retCode") == 0 and d["result"]["list"], "startTime(+interval)",
                          _ms_to_iso(d["result"]["list"][0][0]))),
            ("universe", "/v5/market/instruments-info?category=spot&symbol=BTCUSDT",
             lambda d: _v(d.get("retCode") == 0 and d["result"]["list"], "time", _ms_to_iso(d.get("time")))),
        ],
        "server_time": lambda d: int(d["time"]),
    },
    "okx_spot": {
        "base": "https://www.okx.com",
        "checks": [
            ("time", "/api/v5/public/time", lambda d: _v(d.get("code") == "0", "ts", _ms_to_iso(d["data"][0]["ts"]))),
            ("quote", "/api/v5/market/ticker?instId=BTC-USDT",
             lambda d: _v(d.get("code") == "0" and d["data"], "ts", _ms_to_iso(d["data"][0]["ts"]))),
            ("orderbook", "/api/v5/market/books?instId=BTC-USDT&sz=20",
             lambda d: _v(d.get("code") == "0" and d["data"][0]["bids"], "ts", _ms_to_iso(d["data"][0]["ts"]))),
            ("klines", "/api/v5/market/candles?instId=BTC-USDT&bar=1m&limit=5",
             lambda d: _v(d.get("code") == "0" and d["data"], "ts(+bar), confirm flag", _ms_to_iso(d["data"][0][0]))),
            ("universe", "/api/v5/public/instruments?instType=SPOT&instId=BTC-USDT",
             lambda d: _v(d.get("code") == "0" and d["data"], None, None, "listTime per instrument")),
        ],
        "server_time": lambda d: int(d["data"][0]["ts"]),
    },
    "kraken_spot": {
        "base": "https://api.kraken.com",
        "checks": [
            ("time", "/0/public/Time", lambda d: _v(not d.get("error"), "unixtime", _s_to_iso(d["result"]["unixtime"]))),
            ("quote", "/0/public/Ticker?pair=XBTUSDT",
             lambda d: _v(not d.get("error") and d["result"], None, None, "Ticker has no timestamp")),
            ("orderbook", "/0/public/Depth?pair=XBTUSDT&count=20",
             lambda d: _v(not d.get("error") and d["result"], "per-level timestamp",
                          _s_to_iso(next(iter(d["result"].values()))["bids"][0][2]))),
            ("klines", "/0/public/OHLC?pair=XBTUSDT&interval=1",
             lambda d: _v(not d.get("error") and d["result"], "time(+interval)",
                          _s_to_iso(next(v for k, v in d["result"].items() if k != "last")[-1][0]))),
            ("universe", "/0/public/AssetPairs?pair=XBTUSDT", lambda d: _v(not d.get("error") and d["result"])),
        ],
        "server_time": lambda d: int(d["result"]["unixtime"]) * 1000,
        "server_time_resolution_ms": 1000,
    },
    "coinbase_exchange": {
        "base": "https://api.exchange.coinbase.com",
        "checks": [
            ("time", "/time", lambda d: _v("epoch" in d, "iso", _iso(d.get("iso")))),
            ("quote", "/products/BTC-USD/ticker", lambda d: _v("bid" in d and "ask" in d, "time", _iso(d.get("time")))),
            ("orderbook", "/products/BTC-USD/book?level=2",
             lambda d: _v(d.get("bids") and d.get("asks"), "time", _iso(d.get("time")))),
            ("klines", "/products/BTC-USD/candles?granularity=60",
             lambda d: _v(isinstance(d, list) and d, "time(+granularity)", _s_to_iso(d[0][0]))),
            ("universe", "/products/BTC-USD", lambda d: _v(d.get("id") == "BTC-USD", None, None, "status field")),
        ],
        "server_time": lambda d: int(Decimal(str(d["epoch"])) * 1000),
    },
    "defillama": {
        "base": "https://api.llama.fi",
        "checks": [
            ("universe", "/protocols", lambda d: _v(isinstance(d, list) and len(d) > 100, None, None,
                                                    "no per-row event time; snapshot semantics")),
        ],
        "max_bytes": 80_000_000,
        "optional_capabilities": ("time", "quote", "orderbook", "klines"),
    },
    "defillama_yields": {
        "base": "https://yields.llama.fi",
        "checks": [
            ("universe", "/pools", lambda d: _v(isinstance(d, dict) and d.get("data"), None, None,
                                                "large payload; no per-row event time")),
        ],
        "max_bytes": 80_000_000,
        "optional_capabilities": ("time", "quote", "orderbook", "klines"),
    },
}


# ------------------------------------------------------------------ probing
def probe_source(name: str, spec: dict, samples: int = 3) -> dict:
    checks = []
    skew = []
    for cap, path, validator in spec["checks"]:
        n = samples if cap == "time" else 1
        results = [fetch(spec["base"] + path, spec.get("max_bytes", MAX_BYTES)) for _ in range(n)]
        r = results[-1]
        lat = [x["latency_ms"] for x in results if x["status"] == "PASS"]
        check = {k: v for k, v in r.items() if k != "_data"}
        check["capability"] = cap
        check["latency_ms_samples"] = [x["latency_ms"] for x in results]
        check["latency_ms_median"] = statistics.median(lat) if lat else None
        if r["status"] == "PASS":
            try:
                ok, field, sample, notes = validator(r["_data"])
            except Exception as e:  # malformed payload
                ok, field, sample, notes = False, None, None, f"VALIDATION_ERROR {type(e).__name__}"
            check.update(status="PASS" if ok else "FAIL", reason="OK" if ok else "UNEXPECTED_PAYLOAD",
                         source_event_at_field=field, source_event_at_sample=sample, notes=notes)
            if cap == "klines" and ok and sample:
                recv = datetime.fromisoformat(r["received_at"].replace("Z", "+00:00"))
                latest = datetime.fromisoformat(sample.replace("Z", "+00:00"))
                # latest bar start (or close) vs receipt; >2 bars => stale kline feed
                check["latest_kline_lag_ms"] = round((recv - latest).total_seconds() * 1000, 1)
            if cap == "time" and ok and "server_time" in spec:
                for x in results:
                    if x["status"] == "PASS" and x["_data"] is not None:
                        recv = datetime.fromisoformat(x["received_at"].replace("Z", "+00:00"))
                        srv = spec["server_time"](x["_data"])
                        # positive => local clock ahead of server (upper bound includes one-way latency)
                        skew.append(round(recv.timestamp() * 1000 - srv, 1))
        checks.append(check)

    required = [c for c in CAPABILITIES if c not in spec.get("optional_capabilities", ())]
    by_cap = {c["capability"]: c["status"] for c in checks}
    statuses = [by_cap.get(c, "FAIL") for c in required]
    if all(s == "PASS" for s in statuses):
        status = "PASS"
    elif all(s == "BLOCKED" for s in statuses):
        status = "BLOCKED"
    elif any(s == "BLOCKED" for s in statuses) and not any(s == "FAIL" for s in statuses):
        status = "BLOCKED"
    else:
        status = "FAIL"
    event_time = {c["capability"]: c.get("source_event_at_field") for c in checks}
    return {
        "source": name, "base_url": spec["base"], "status": status,
        "required_capabilities": required, "capability_status": by_cap,
        "source_event_at_fields": event_time,
        "clock_skew_ms_samples": skew,
        "clock_skew_ms_median": statistics.median(skew) if skew else None,
        "server_time_resolution_ms": spec.get("server_time_resolution_ms", 1),
        "latest_kline_lag_ms": next((c.get("latest_kline_lag_ms") for c in checks if c["capability"] == "klines"), None),
        "checks": checks,
    }


def host_facts() -> dict:
    def run(cmd):
        try:
            return subprocess.run(cmd, capture_output=True, text=True, timeout=5).stdout.strip()
        except Exception:
            return None
    ntp = run(["timedatectl", "show", "-p", "NTPSynchronized", "--value"])
    egress = None
    r = fetch("https://ipinfo.io/json")
    if r["status"] == "PASS" and isinstance(r["_data"], dict):
        egress = {k: r["_data"].get(k) for k in ("ip", "city", "region", "country", "org")}
    return {
        "hostname": socket.gethostname(), "platform": platform.platform(),
        "python": sys.version.split()[0], "ntp_synchronized": ntp == "yes" if ntp else None,
        "egress": egress,
    }


def overall(sources: list[dict], host: dict) -> dict:
    passing = [s for s in sources if s["status"] == "PASS"]
    full_event_time = [s for s in passing if all(s["source_event_at_fields"].get(c)
                                                 for c in ("quote", "orderbook", "klines"))]
    reasons = []
    if not passing:
        status = "BLOCKED" if all(s["status"] == "BLOCKED" for s in sources) else "FAIL"
        reasons.append("NO_SOURCE_WITH_ALL_CAPABILITIES")
    else:
        status = "PASS"
    if host.get("ntp_synchronized") is False:
        status = "FAIL" if status == "PASS" else status
        reasons.append("NTP_NOT_SYNCHRONIZED")
    # skew is an upper bound (includes one-way latency); discount server-time resolution
    skews = [max(0.0, abs(s["clock_skew_ms_median"]) - s.get("server_time_resolution_ms", 1))
             for s in passing if s["clock_skew_ms_median"] is not None]
    if skews and min(skews) > 1000:
        status = "FAIL" if status == "PASS" else status
        reasons.append("CLOCK_SKEW_OVER_1000MS")
    fresh = [s for s in passing if s.get("latest_kline_lag_ms") is not None and s["latest_kline_lag_ms"] <= 120_000]
    ranked = sorted(passing, key=lambda s: (
        0 if s in full_event_time else 1,
        0 if s in fresh else 1,
        statistics.median([c["latency_ms_median"] for c in s["checks"] if c["latency_ms_median"] is not None])))
    return {
        "status": status, "reasons": reasons,
        "sources_pass": [s["source"] for s in passing],
        "sources_with_event_time_on_quote_orderbook_klines": [s["source"] for s in full_event_time],
        "sources_with_fresh_klines_le_2min": [s["source"] for s in fresh],
        "recommended_primary_source": ranked[0]["source"] if ranked else None,
        "criterion": "PASS iff >=1 source passes all five capabilities, NTP not unsynchronized, "
                     "and best clock skew (minus server-time resolution) <= 1000 ms",
        "ranking_rule": "event time on quote+orderbook+klines, then kline lag <= 2 min, then median latency",
    }


def build_report(only: list[str] | None = None) -> dict:
    started = CLOCK.now()
    host = host_facts()
    sources = [probe_source(n, s) for n, s in SOURCES.items() if not only or n in only]
    body = {
        "report_type": "M1-01_connectivity", "schema_version": "1.0", "probe_version": PROBE_VERSION,
        "probe_code_sha256": sha256_hex(Path(__file__).read_bytes()),
        "started_at": started.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "finished_at": CLOCK.now().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "host": host, "overall": overall(sources, host), "sources": sources,
    }
    body["report_sha256"] = sha256_hex(canonical_json(json.loads(json.dumps(body, default=str),
                                                                  parse_float=str)).encode())
    return body


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="connectivity_report.json")
    ap.add_argument("--only", nargs="*")
    a = ap.parse_args(argv)
    rep = build_report(a.only)
    Path(a.out).write_text(json.dumps(rep, indent=2, ensure_ascii=False, default=str), encoding="utf-8")
    print(json.dumps({"overall": rep["overall"],
                      "sources": {s["source"]: s["status"] for s in rep["sources"]},
                      "report_sha256": rep["report_sha256"]}, indent=2))
    return 0 if rep["overall"]["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
