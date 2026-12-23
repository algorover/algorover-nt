"""Configuration models for Bitget live clients."""

from __future__ import annotations

from nautilus_trader.adapters.bitget.enums import BitgetEnvironment
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.enums import resolve_bitget_environment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


_DEFAULT_PRODUCT_TYPES: tuple[BitgetProductType, ...] = (
    BitgetProductType.SPOT,
    BitgetProductType.USDT_FUTURES,
    BitgetProductType.USDC_FUTURES,
)


class BitgetDataClientConfig(LiveDataClientConfig, frozen=True):
    """Configuration for a Bitget live data client."""

    api_key: str | None = None
    api_secret: str | None = None
    api_passphrase: str | None = None
    environment: BitgetEnvironment | None = None
    product_types: tuple[BitgetProductType, ...] = _DEFAULT_PRODUCT_TYPES
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    # Legacy alias: used only when `environment` is None.
    demo: bool = False

    def resolved_environment(self) -> BitgetEnvironment:
        return resolve_bitget_environment(self.environment, demo=self.demo)


class BitgetExecClientConfig(LiveExecClientConfig, frozen=True):
    """Configuration for a Bitget live execution client."""

    api_key: str | None = None
    api_secret: str | None = None
    api_passphrase: str | None = None
    environment: BitgetEnvironment | None = None
    product_types: tuple[BitgetProductType, ...] = _DEFAULT_PRODUCT_TYPES
    base_url_http: str | None = None
    base_url_ws: str | None = None
    # Legacy alias: used only when `environment` is None.
    demo: bool = False
    # HEDGING sends posSide and omits reduceOnly. NETTING sends side and reduceOnly. None keeps NETTING.
    oms_type: str | None = None
    # Broker channel API code: the `X-CHANNEL-API-CODE` header of signed HTTP requests and
    # `apiCode` on websocket place-order requests. None sends neither.
    broker_id: str | None = None

    def resolved_environment(self) -> BitgetEnvironment:
        return resolve_bitget_environment(self.environment, demo=self.demo)
