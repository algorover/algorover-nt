"""Constants for the Kalshi perpetual-futures (margin) adapter."""

from decimal import Decimal
from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


KALSHI: Final[str] = "KALSHI"
KALSHI_VENUE: Final[Venue] = Venue(KALSHI)
KALSHI_CLIENT_ID: Final[ClientId] = ClientId(KALSHI)

KALSHI_LIVE_HTTP_BASE_URL: Final[str] = "https://external-api.kalshi.com/trade-api/v2"
KALSHI_DEMO_HTTP_BASE_URL: Final[str] = "https://external-api.demo.kalshi.co/trade-api/v2"
KALSHI_LIVE_WS_URL: Final[str] = "wss://external-api-margin-ws.kalshi.com/trade-api/ws/v2/margin"
KALSHI_DEMO_WS_URL: Final[str] = "wss://external-api-margin-ws.demo.kalshi.co/trade-api/ws/v2/margin"

# Every perpetual quotes the price of one contract in dollars with four decimals (0.0001 tick).
KALSHI_PRICE_TICK: Final[Decimal] = Decimal("0.0001")
# ``period_interval`` values of ``GET /margin/markets/{ticker}/candlesticks`` and its page limit.
KALSHI_CANDLE_MINUTES: Final[tuple[int, ...]] = (1, 60, 1440)
KALSHI_MAX_CANDLES: Final[int] = 5000
KALSHI_CRYPTO_ASSET_CLASS: Final[str] = "Crypto"
