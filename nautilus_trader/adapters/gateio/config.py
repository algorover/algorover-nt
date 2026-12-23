"""Configuration models for Gate.io live clients."""

from __future__ import annotations

from nautilus_trader.adapters.gateio.enums import GateioEnvironment
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.enums import resolve_gateio_environment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


_DEFAULT_PRODUCT_TYPES: tuple[GateioProductType, ...] = (GateioProductType.PERP,)


class GateioDataClientConfig(LiveDataClientConfig, frozen=True):
    """Configuration for a Gate.io live data client."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: GateioEnvironment | None = None
    product_types: tuple[GateioProductType, ...] = _DEFAULT_PRODUCT_TYPES
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    demo: bool = False

    def resolved_environment(self) -> GateioEnvironment:
        return resolve_gateio_environment(self.environment, demo=self.demo)


class GateioExecClientConfig(LiveExecClientConfig, frozen=True):
    """Configuration for a Gate.io live execution client."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: GateioEnvironment | None = None
    product_types: tuple[GateioProductType, ...] = _DEFAULT_PRODUCT_TYPES
    base_url_http: str | None = None
    base_url_ws: str | None = None
    demo: bool = False
    # Gate encodes both modes as signed size plus reduce_only. None keeps NETTING bookkeeping.
    oms_type: str | None = None
    # Broker channel ID: the `X-Gate-Channel-Id` header of signed HTTP requests and of websocket
    # order placements. None sends neither.
    broker_id: str | None = None

    def resolved_environment(self) -> GateioEnvironment:
        return resolve_gateio_environment(self.environment, demo=self.demo)
