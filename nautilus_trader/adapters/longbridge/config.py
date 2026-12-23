"""Configuration models for Longbridge live clients."""

from __future__ import annotations

from nautilus_trader.adapters.longbridge.enums import LongbridgeEnvironment
from nautilus_trader.adapters.longbridge.enums import resolve_longbridge_environment
from nautilus_trader.config import LiveDataClientConfig
from nautilus_trader.config import LiveExecClientConfig


class _LongbridgeConfigMixin:
    environment: LongbridgeEnvironment | None

    def resolved_environment(self) -> LongbridgeEnvironment:
        return resolve_longbridge_environment(self.environment)


class LongbridgeDataClientConfig(_LongbridgeConfigMixin, LiveDataClientConfig, frozen=True):
    """Configuration for authenticated Longbridge market data."""

    app_key: str | None = None
    app_secret: str | None = None
    access_token: str | None = None
    environment: LongbridgeEnvironment | None = None
    http_url: str | None = None
    quote_ws_url: str | None = None
    enable_overnight: bool = False


class LongbridgeExecClientConfig(_LongbridgeConfigMixin, LiveExecClientConfig, frozen=True):
    """Configuration for Longbridge real or official paper execution."""

    app_key: str | None = None
    app_secret: str | None = None
    access_token: str | None = None
    environment: LongbridgeEnvironment | None = None
    http_url: str | None = None
    quote_ws_url: str | None = None
    trade_ws_url: str | None = None
    enable_overnight: bool = False
