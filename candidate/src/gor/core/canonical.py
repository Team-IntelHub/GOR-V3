"""Canonical serialization (spec v1.1 §10.5).

Rules:
- JSON, sorted keys, no whitespace, UTF-8.
- Decimal -> string with fixed scale (12 places, ROUND_HALF_EVEN), matching NUMERIC(30,12).
- datetime -> UTC ISO-8601 with microseconds and 'Z'; naive datetimes are rejected.
- UUID -> lowercase string.
- float is rejected (non-deterministic representation of money/time).
- list/tuple order is preserved (callers must order deterministically).
"""
from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Any
from uuid import UUID

SCALE = Decimal("0.000000000001")


class CanonicalError(TypeError):
    pass


def _normalize(value: Any) -> Any:
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        raise CanonicalError("float is not allowed in canonical data; use Decimal")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise CanonicalError("non-finite Decimal")
        q = value.quantize(SCALE, rounding=ROUND_HALF_EVEN)
        if q == 0:
            q = abs(q)  # normalize -0
        return format(q, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise CanonicalError("naive datetime is not allowed")
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise CanonicalError("dict keys must be str")
            out[k] = _normalize(v)
        return out
    if isinstance(value, (list, tuple)):
        return [_normalize(v) for v in value]
    raise CanonicalError(f"unsupported type: {type(value).__name__}")


def canonical_json(value: Any) -> str:
    return json.dumps(_normalize(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def canonical_bytes(value: Any) -> bytes:
    return canonical_json(value).encode("utf-8")
