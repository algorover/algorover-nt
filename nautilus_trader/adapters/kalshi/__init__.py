"""Kalshi perpetual-futures (margin) integration adapter."""

from nautilus_trader.adapters.kalshi.config import KalshiDataClientConfig
from nautilus_trader.adapters.kalshi.config import KalshiExecClientConfig
from nautilus_trader.adapters.kalshi.constants import KALSHI
from nautilus_trader.adapters.kalshi.constants import KALSHI_CLIENT_ID
from nautilus_trader.adapters.kalshi.constants import KALSHI_VENUE
from nautilus_trader.adapters.kalshi.enums import KalshiEnvironment
from nautilus_trader.adapters.kalshi.factories import KalshiLiveDataClientFactory
from nautilus_trader.adapters.kalshi.factories import KalshiLiveExecClientFactory
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.adapters.kalshi.symbol import kalshi_instrument_id
from nautilus_trader.adapters.kalshi.symbol import parse_kalshi_instrument_id


__all__ = [
    "KALSHI",
    "KALSHI_CLIENT_ID",
    "KALSHI_VENUE",
    "KalshiDataClientConfig",
    "KalshiEnvironment",
    "KalshiExecClientConfig",
    "KalshiLiveDataClientFactory",
    "KalshiLiveExecClientFactory",
    "instrument_from_kalshi_market",
    "kalshi_instrument_id",
    "parse_kalshi_instrument_id",
]
