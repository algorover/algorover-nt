"""Constants for the Upbit spot adapter."""

from enum import Enum
from enum import unique
from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


@unique
class UpbitEnvironment(Enum):
    """Upbit has a live host only. Demo is not a second name for that host."""

    LIVE = "LIVE"


UPBIT: Final[str] = "UPBIT"
UPBIT_VENUE: Final[Venue] = Venue(UPBIT)
UPBIT_CLIENT_ID: Final[ClientId] = ClientId(UPBIT)

UPBIT_HTTP_URL: Final[str] = "https://api.upbit.com"
UPBIT_WS_URL: Final[str] = "wss://api.upbit.com/websocket/v1"
UPBIT_PRIVATE_WS_URL: Final[str] = "wss://api.upbit.com/websocket/v1/private"

# Public minute candles. 60 is one hour, 240 is four hours. The venue rejects 2, 120 and 360.
CANDLE_MINUTE_UNITS: Final[tuple[int, ...]] = (1, 3, 5, 10, 15, 30, 60, 240)
CANDLE_PAGE_LIMIT: Final[int] = 200
ORDER_PAGE_LIMIT: Final[int] = 100

# Published base schedule for KRW and USDT markets. Maker and taker are the same rate.
# Coupons are not the default. Confirmed on this account's chance API for KRW-BTC and USDT-BTC.
FEE_RATE: Final[str] = "0.0005"

# Price times base size must reach this notional. Confirmed on the chance API.
MIN_TOTAL_KRW: Final[str] = "5000"
MIN_TOTAL_USDT: Final[str] = "0.5"
