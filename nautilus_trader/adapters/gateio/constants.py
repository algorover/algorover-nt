"""Constants for the Gate.io adapter."""

from typing import Final

from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue


GATEIO: Final[str] = "GATEIO"
GATEIO_VENUE: Final[Venue] = Venue(GATEIO)
GATEIO_CLIENT_ID: Final[ClientId] = ClientId(GATEIO)

# Classic USDT-margined futures. DEMO uses the working testnet host; the legacy
# fx-ws-testnet.gateio.ws endpoint answers 502.
GATEIO_WS_USDT_URL: Final[str] = "wss://fx-ws.gateio.ws/v4/ws/usdt"
GATEIO_WS_USDT_TESTNET_URL: Final[str] = "wss://ws-testnet.gate.com/v4/ws/futures/usdt"


def gateio_futures_ws_url(*, demo: bool, override: str | None = None) -> str:
    """Return the USDT futures public WebSocket URL for this environment."""
    if override:
        return override
    return GATEIO_WS_USDT_TESTNET_URL if demo else GATEIO_WS_USDT_URL
