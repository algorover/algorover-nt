"""Alpaca venue constants."""

from __future__ import annotations

from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


ALPACA: Final[str] = "ALPACA"
ALPACA_VENUE: Final[Venue] = Venue(ALPACA)
ALPACA_CLIENT_ID: Final[ClientId] = ClientId(ALPACA)

ALPACA_PAPER_BASE_URL: Final[str] = "https://paper-api.alpaca.markets"
ALPACA_LIVE_BASE_URL: Final[str] = "https://api.alpaca.markets"
ALPACA_DATA_BASE_URL: Final[str] = "https://data.alpaca.markets"
