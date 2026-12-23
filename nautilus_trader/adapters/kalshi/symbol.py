"""Kalshi perpetual ticker and Nautilus instrument id conversion.

A perpetual ticker is ``KX{BASE}PERP`` on the live exchange. The demo exchange lists the same
contracts with a series digit appended (``KXBTCPERP1``) and some demo-only ones, so the
instrument id carries no environment: both resolve to ``{BASE}-USD-PERP.KALSHI``.
"""

from __future__ import annotations

import re

from nautilus_trader.adapters.kalshi.constants import KALSHI
from nautilus_trader.model.identifiers import InstrumentId


_TICKER = re.compile(r"KX(?P<base>[A-Z0-9]+?)PERP(?P<series>\d*)")
_INSTRUMENT = re.compile(rf"(?P<base>[A-Z0-9]+)-USD-PERP\.{KALSHI}")


def kalshi_base(ticker: str) -> str:
    """``BTC`` of ``KXBTCPERP`` or ``KXBTCPERP1``."""
    match = _TICKER.fullmatch(str(ticker).strip().upper())
    if match is None:
        raise ValueError(f"Not a Kalshi perpetual ticker: {ticker!r}")
    return match["base"]


def kalshi_instrument_id(ticker: str) -> InstrumentId:
    """``BTC-USD-PERP.KALSHI`` for a live or demo ticker."""
    return InstrumentId.from_str(f"{kalshi_base(ticker)}-USD-PERP.{KALSHI}")


def parse_kalshi_instrument_id(instrument_id: InstrumentId | str) -> str:
    """The base asset (``BTC``) of ``BTC-USD-PERP.KALSHI``."""
    match = _INSTRUMENT.fullmatch(str(instrument_id))
    if match is None:
        raise ValueError(f"Not a Kalshi perpetual instrument id: {instrument_id}")
    return match["base"]


def kalshi_live_ticker(instrument_id: InstrumentId | str) -> str:
    """The live-exchange ticker of an instrument id; demo tickers come from the demo market list."""
    return f"KX{parse_kalshi_instrument_id(instrument_id)}PERP"
