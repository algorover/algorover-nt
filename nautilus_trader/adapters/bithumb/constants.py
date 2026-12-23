"""Constants for the Bithumb spot adapter."""

from enum import Enum
from enum import unique
from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


@unique
class BithumbEnvironment(Enum):
    """Bithumb has a live host only. Demo is not a second name for that host."""

    LIVE = "LIVE"


BITHUMB: Final[str] = "BITHUMB"
BITHUMB_VENUE: Final[Venue] = Venue(BITHUMB)
BITHUMB_CLIENT_ID: Final[ClientId] = ClientId(BITHUMB)

BITHUMB_HTTP_URL: Final[str] = "https://api.bithumb.com"
BITHUMB_WS_URL: Final[str] = "wss://ws-api.bithumb.com/websocket/v1"

# Public v1 candles: minutes/{unit}, unit in this set. 60 is one hour, 240 is four hours.
CANDLE_MINUTE_UNITS: Final[tuple[int, ...]] = (1, 3, 5, 10, 15, 30, 60, 240)
CANDLE_PAGE_LIMIT: Final[int] = 200

# Legacy private API: no open orders is this status, not an empty list and not an auth failure.
NO_OPEN_ORDERS_STATUS: Final[str] = "5600"
OK_STATUS: Final[str] = "0000"

# Published KRW base schedule without the optional 30-day coupon. Maker and taker are the same rate.
FEE_RATE: Final[str] = "0.0025"

# Legacy client order ids are not a venue field. Nautilus ids are remembered only in this process.
CLIENT_ORDER_ID_PATTERN: Final[str] = r"^[A-Za-z0-9_-]{1,36}$"
