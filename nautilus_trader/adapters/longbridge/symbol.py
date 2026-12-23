"""Longbridge symbol conversion helpers."""

from __future__ import annotations

from nautilus_trader.adapters.longbridge.constants import LONGBRIDGE_VENUE
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import Symbol


SUPPORTED_MARKETS = frozenset({"HK", "US"})


def parse_longbridge_symbol(symbol: str) -> tuple[str, str]:
    """Split a native Longbridge symbol such as ``700.HK`` or ``AAPL.US``."""
    code, separator, market = str(symbol).strip().upper().rpartition(".")
    if not separator or not code or market not in SUPPORTED_MARKETS:
        expected = ", ".join(sorted(SUPPORTED_MARKETS))
        raise ValueError(
            f"invalid Longbridge symbol {symbol!r}: expected '<code>.<market>' for {expected}",
        )
    return code, market


def longbridge_instrument_id(symbol: str) -> InstrumentId:
    """Return the canonical Nautilus instrument ID for a Longbridge symbol."""
    code, market = parse_longbridge_symbol(symbol)
    return InstrumentId(Symbol(f"{code}.{market}"), LONGBRIDGE_VENUE)


def parse_longbridge_instrument_id(instrument_id: InstrumentId) -> tuple[str, str]:
    """Validate and split a Longbridge instrument ID."""
    if instrument_id.venue != LONGBRIDGE_VENUE:
        raise ValueError(
            f"invalid venue for Longbridge instrument ID {instrument_id}: "
            f"expected {LONGBRIDGE_VENUE}, was {instrument_id.venue}",
        )
    return parse_longbridge_symbol(instrument_id.symbol.value)
