"""Port of M1-05 reference A/C/B/B2, using actual 0001+0002 column names.

All events are synthetic. IDs and payload hashes are deterministic. A=10, C=20,
late B=99, B2=101 correcting B; reference cutoff is 12:02 UTC, arrival 12:05,
correction 12:07. Both tables intentionally retain same-instrument unlinked rows.
"""
from datetime import datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from uuid import UUID, uuid5

from gor.core.canonical import canonical_json
from gor.storage.historical import InputRow

NS = UUID("36f2e7ed-71df-4d7e-a080-5b8b2747921e")
IID = uuid5(NS, "synthetic-instrument")
PRIORITIES = {"bybit": 10}
INSTRUMENT_KEY = canonical_json({"venue": "bybit", "symbol": "BTCUSDT", "type": "spot"})


def utc(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


CUT = utc("2026-10-09T12:02:00Z")
ARRIVAL = utc("2026-10-09T12:05:00Z")
CORRECTION = utc("2026-10-09T12:07:00Z")


def fixture(name, table="market_snapshots", *, supersedes=None):
    values = {"A": ("12:00:00", "12:00:02", 10), "C": ("12:01:00", "12:01:02", 20),
              "B": ("11:59:58", "12:05:00", 99), "B2": ("11:59:58", "12:07:00", 101)}
    source, received, value = values.get(name, values["B2"])
    event_id = uuid5(NS, table + ":event:" + name)
    received = utc("2026-10-09T" + received + "Z")
    raw = dict(event_id=event_id, instrument_id=IID, provider="bybit",
               source_event_at=utc("2026-10-09T" + source + "Z"), received_at=received,
               available_at=received, event_kind="quote" if table == "market_snapshots" else "kline",
               payload_sha256=sha256(canonical_json({"fixture": name, "table": table}).encode()).hexdigest(),
               supersedes_event_id=uuid5(NS, table + ":event:" + supersedes) if supersedes else None)
    normalized = dict(event_id=event_id, instrument_id=IID, available_at=received)
    if table == "market_snapshots":
        normalized.update(snapshot_id=uuid5(NS, table + ":normalized:" + name), kind="quote",
                          source_event_at=raw["source_event_at"], bid=Decimal(value), ask=Decimal(value + 1),
                          bid_size=Decimal(1), ask_size=Decimal(2), last=Decimal(value),
                          volume_24h=Decimal(3), depth=None, attributes={}, quality_flags=[])
    else:
        opened = utc("2026-10-09T11:58:00Z")
        normalized.update(kline_id=uuid5(NS, table + ":normalized:" + name), interval="1m",
                          open_time=opened, close_time=opened + timedelta(minutes=1),
                          open=Decimal(value), high=Decimal(value + 1), low=Decimal(value - 1),
                          close=Decimal(value), volume_base=Decimal(2), volume_quote=Decimal(value * 2),
                          trades=None)
    return InputRow(table, normalized, raw, INSTRUMENT_KEY)


def reference(table):
    return [fixture("A", table), fixture("C", table), fixture("B", table),
            fixture("B2", table, supersedes="B")]
