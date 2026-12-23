"""Configuration models for Kalshi perpetual-futures live clients."""

from __future__ import annotations

from nautilus_trader.adapters.kalshi.constants import KALSHI_DEMO_HTTP_BASE_URL
from nautilus_trader.adapters.kalshi.constants import KALSHI_DEMO_WS_URL
from nautilus_trader.adapters.kalshi.constants import KALSHI_LIVE_HTTP_BASE_URL
from nautilus_trader.adapters.kalshi.constants import KALSHI_LIVE_WS_URL
from nautilus_trader.adapters.kalshi.enums import KalshiEnvironment
from nautilus_trader.adapters.kalshi.enums import resolve_kalshi_environment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


class _KalshiConfigMixin:
    def resolved_environment(self) -> KalshiEnvironment:
        return resolve_kalshi_environment(self.environment)

    def resolved_base_url_http(self) -> str:
        if self.base_url_http:
            return self.base_url_http.rstrip("/")
        if self.resolved_environment().is_demo:
            return KALSHI_DEMO_HTTP_BASE_URL
        return KALSHI_LIVE_HTTP_BASE_URL

    def resolved_base_url_ws(self) -> str:
        if self.base_url_ws:
            return self.base_url_ws
        if self.resolved_environment().is_demo:
            return KALSHI_DEMO_WS_URL
        return KALSHI_LIVE_WS_URL


class KalshiDataClientConfig(_KalshiConfigMixin, LiveDataClientConfig, frozen=True):
    """
    Configuration for a Kalshi perpetual-futures data client.

    ``api_key`` is the key id and ``api_secret`` the Ed25519 private key (PKCS#8 PEM).
    The websocket requires them even for public market data.
    """

    api_key: str | None = None
    api_secret: str | None = None
    environment: KalshiEnvironment = KalshiEnvironment.DEMO
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None


class KalshiExecClientConfig(_KalshiConfigMixin, LiveExecClientConfig, frozen=True):
    """
    Configuration for a Kalshi perpetual-futures execution client.

    ``market_slippage_bps`` caps how far from the touch the IOC limit order behind a market
    order may fill. ``account_refresh_secs`` is the balance poll: the venue pushes no balances.
    """

    api_key: str | None = None
    api_secret: str | None = None
    environment: KalshiEnvironment = KalshiEnvironment.DEMO
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    subaccount: int = 0
    market_slippage_bps: int = 200
    account_refresh_secs: float = 30.0
    # Kalshi has one net position per market. None keeps NETTING; HEDGING is refused.
    oms_type: str | None = None
