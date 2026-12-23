"""Paginated public candle download. A short page is the end of history, not a success with a hole."""

from __future__ import annotations

from typing import Any

from nautilus_trader.adapters.bithumb.constants import CANDLE_PAGE_LIMIT
from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.parsing import candle_row
from nautilus_trader.adapters.bithumb.parsing import kst_timestamp


def minute_unit(step: int, aggregation: str) -> int | None:
    """The v1 minute unit for a UTC-aligned bar, or None when the venue has no such candle."""
    if aggregation == "MINUTE" and step in {1, 3, 5, 10, 15, 30}:
        return step
    if aggregation == "HOUR" and step == 1:
        return 60
    if aggregation == "HOUR" and step == 4:
        return 240
    return None


def closed_candles(
    client: BithumbHttpClient,
    market: str,
    unit_minutes: int,
    start_ms: int,
    end_ms: int,
    now_ms: int,
) -> list[tuple[int, str, str, str, str, str]]:
    """Closed candles whose close time is inside ``[start_ms, end_ms]``, oldest first.

    ``to`` is the oldest candle's KST open and is exclusive. The forming candle is omitted.
    If a page fails, the error propagates and nothing is treated as a complete result.
    """
    interval_ms = unit_minutes * 60_000
    first_open = start_ms - interval_ms
    last_open = end_ms - interval_ms
    if last_open < first_open:
        return []
    rows: dict[int, tuple[int, str, str, str, str, str]] = {}
    cursor: str | None = None
    for _ in range(500):
        params: dict[str, Any] = {"market": market, "count": CANDLE_PAGE_LIMIT}
        if cursor is not None:
            params["to"] = cursor
        payload = client.public_get_blocking(f"/v1/candles/minutes/{unit_minutes}", params)
        if isinstance(payload, dict) and payload.get("error"):
            error = payload.get("error") or {}
            raise ValueError(f"Bithumb candles for {market} failed: {error.get('name')} {error.get('message')}")
        if not isinstance(payload, list):
            raise ValueError(f"Bithumb candles for {market} were not a list")
        if not payload:
            break
        oldest_kst = None
        oldest_open = None
        for item in payload:
            if not isinstance(item, dict):
                raise ValueError(f"Bithumb candle row for {market} was not an object")
            parsed = candle_row(item, unit_minutes)
            if parsed is None:
                raise ValueError(f"Bithumb candle row for {market} has no UTC open")
            open_ms = parsed[0]
            oldest_kst = kst_timestamp(item)
            oldest_open = open_ms if oldest_open is None else min(oldest_open, open_ms)
            close_ms = open_ms + interval_ms
            if close_ms > now_ms:
                continue
            if start_ms <= close_ms <= end_ms:
                rows[open_ms] = parsed
        if oldest_open is None or oldest_kst is None:
            break
        if len(payload) < CANDLE_PAGE_LIMIT or oldest_open <= first_open:
            break
        if cursor == oldest_kst:
            raise ValueError(f"Bithumb candle page for {market} repeated cursor {cursor}")
        cursor = oldest_kst
    else:
        raise ValueError(f"Bithumb candle history for {market} did not finish within the page limit")
    return [rows[key] for key in sorted(rows)]
