"""Configuration for Bithumb spot clients.

There is no demo host. A config that asks for one fails instead of trading the live account.
"""

from __future__ import annotations

from nautilus_trader.adapters.bithumb.constants import BITHUMB_HTTP_URL
from nautilus_trader.adapters.bithumb.constants import BITHUMB_WS_URL
from nautilus_trader.adapters.bithumb.constants import BithumbEnvironment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


def _live_only(environment: BithumbEnvironment | str) -> BithumbEnvironment:
    if isinstance(environment, BithumbEnvironment):
        return environment
    try:
        return BithumbEnvironment(str(environment).strip().upper())
    except ValueError:
        raise ValueError(f"Bithumb has no {environment} environment; only LIVE is available") from None


class BithumbDataClientConfig(LiveDataClientConfig, frozen=True):
    """Public market data. Credentials are unused; the websocket is public."""

    environment: BithumbEnvironment = BithumbEnvironment.LIVE
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None

    def resolved_base_url_http(self) -> str:
        _live_only(self.environment)
        return (self.base_url_http or BITHUMB_HTTP_URL).rstrip("/")

    def resolved_base_url_ws(self) -> str:
        _live_only(self.environment)
        return self.base_url_ws or BITHUMB_WS_URL


class BithumbExecClientConfig(LiveExecClientConfig, frozen=True):
    """Legacy HMAC credentials. The JWT private API does not accept this key format."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: BithumbEnvironment = BithumbEnvironment.LIVE
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    account_refresh_secs: float = 30.0

    def resolved_base_url_http(self) -> str:
        _live_only(self.environment)
        return (self.base_url_http or BITHUMB_HTTP_URL).rstrip("/")

    def resolved_base_url_ws(self) -> str:
        _live_only(self.environment)
        return self.base_url_ws or BITHUMB_WS_URL
