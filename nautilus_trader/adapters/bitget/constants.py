"""Constants for the Bitget adapter."""

from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


BITGET: Final[str] = "BITGET"
BITGET_VENUE: Final[Venue] = Venue(BITGET)
BITGET_CLIENT_ID: Final[ClientId] = ClientId(BITGET)
BITGET_WS_PUBLIC_URL: Final[str] = "wss://ws.bitget.com/v3/ws/public"
BITGET_WS_DEMO_PUBLIC_URL: Final[str] = "wss://wspap.bitget.com/v3/ws/public"


def bitget_public_ws_url(*, demo: bool, override: str | None = None) -> str:
    """Return the UTA public WebSocket URL for the selected environment."""
    if override:
        return override
    if demo:
        return BITGET_WS_DEMO_PUBLIC_URL
    return BITGET_WS_PUBLIC_URL
