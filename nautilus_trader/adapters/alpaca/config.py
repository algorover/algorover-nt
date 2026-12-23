"""Configuration models for Alpaca live clients."""

from __future__ import annotations

from nautilus_trader.adapters.alpaca.enums import AlpacaEnvironment
from nautilus_trader.adapters.alpaca.enums import resolve_alpaca_environment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


class AlpacaDataClientConfig(LiveDataClientConfig, frozen=True):
    """Configuration for an Alpaca live data client."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: AlpacaEnvironment | None = None
    use_regular_trading_hours: bool = True
    feed: str = "iex"
    adjustment: str = "all"
    base_url_http: str | None = None
    base_url_data: str | None = None
    demo: bool = False

    def resolved_environment(self) -> AlpacaEnvironment:
        return resolve_alpaca_environment(self.environment, demo=self.demo)


class AlpacaExecClientConfig(LiveExecClientConfig, frozen=True):
    """Configuration for an Alpaca live execution client."""

    api_key: str | None = None
    api_secret: str | None = None
    environment: AlpacaEnvironment | None = None
    use_regular_trading_hours: bool = True
    feed: str = "iex"
    adjustment: str = "all"
    base_url_http: str | None = None
    base_url_data: str | None = None
    demo: bool = False

    def resolved_environment(self) -> AlpacaEnvironment:
        return resolve_alpaca_environment(self.environment, demo=self.demo)
