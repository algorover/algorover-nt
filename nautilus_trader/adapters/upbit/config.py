"""Configuration for Upbit spot clients.

There is no demo host. A config that asks for one fails instead of trading the live account.
"""

from __future__ import annotations

from nautilus_trader.adapters.upbit.constants import UPBIT_HTTP_URL
from nautilus_trader.adapters.upbit.constants import UPBIT_WS_URL
from nautilus_trader.adapters.upbit.constants import UpbitEnvironment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


def _live_only(environment: UpbitEnvironment | str) -> UpbitEnvironment:
    if isinstance(environment, UpbitEnvironment):
        return environment
    try:
        return UpbitEnvironment(str(environment).strip().upper())
    except ValueError:
        raise ValueError(f"Upbit has no {environment} environment; only LIVE is available") from None


class UpbitDataClientConfig(LiveDataClientConfig, frozen=True):
    """Public market data. Credentials are unused; the public websocket is unsigned."""

    environment: UpbitEnvironment = UpbitEnvironment.LIVE
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None

    def resolved_base_url_http(self) -> str:
        _live_only(self.environment)
        return (self.base_url_http or UPBIT_HTTP_URL).rstrip("/")

    def resolved_base_url_ws(self) -> str:
        _live_only(self.environment)
        return self.base_url_ws or UPBIT_WS_URL


class UpbitExecClientConfig(LiveExecClientConfig, frozen=True):
    """JWT credentials. ``api_key`` is the access key and ``api_secret`` is the secret key."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: UpbitEnvironment = UpbitEnvironment.LIVE
    base_url_http: str | None = None
    base_url_ws: str | None = None
    proxy_url: str | None = None
    account_refresh_secs: float = 30.0

    def resolved_base_url_http(self) -> str:
        _live_only(self.environment)
        return (self.base_url_http or UPBIT_HTTP_URL).rstrip("/")

    def resolved_base_url_ws(self) -> str:
        _live_only(self.environment)
        return self.base_url_ws or UPBIT_WS_URL
