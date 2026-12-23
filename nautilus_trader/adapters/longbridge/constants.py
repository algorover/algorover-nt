"""Longbridge venue constants."""

from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


LONGBRIDGE: Final[str] = "LONGBRIDGE"
LONGBRIDGE_VENUE: Final[Venue] = Venue(LONGBRIDGE)
LONGBRIDGE_CLIENT_ID: Final[ClientId] = ClientId(LONGBRIDGE)

LONGBRIDGE_REMARK_PREFIX: Final[str] = "EP:"
LONGBRIDGE_REMARK_MAX_LENGTH: Final[int] = 255
