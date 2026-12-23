"""Factories for Bithumb live clients."""

from __future__ import annotations

import asyncio
from functools import lru_cache

from nautilus_trader.adapters.bithumb.config import BithumbDataClientConfig
from nautilus_trader.adapters.bithumb.config import BithumbExecClientConfig
from nautilus_trader.adapters.bithumb.data import BithumbDataClient
from nautilus_trader.adapters.bithumb.execution import BithumbExecutionClient
from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.providers import BithumbInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


@lru_cache(4)
def get_cached_bithumb_http_client(
    base_url: str,
    api_key: str | None = None,
    api_secret: str | None = None,
    proxy_url: str | None = None,
) -> BithumbHttpClient:
    """One REST client per host and key. A public client is not reused for private calls."""
    return BithumbHttpClient(base_url, api_key=api_key, api_secret=api_secret, proxy_url=proxy_url)


@lru_cache(4)
def get_cached_bithumb_instrument_provider(
    client: BithumbHttpClient,
    config: InstrumentProviderConfig | None = None,
) -> BithumbInstrumentProvider:
    return BithumbInstrumentProvider(client=client, config=config)


class BithumbLiveDataClientFactory(LiveDataClientFactory):
    """Provide a Bithumb live market data client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: BithumbDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> BithumbDataClient:
        client = get_cached_bithumb_http_client(config.resolved_base_url_http(), proxy_url=config.proxy_url)
        return BithumbDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_bithumb_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )


class BithumbLiveExecClientFactory(LiveExecClientFactory):
    """Provide a Bithumb live execution client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: BithumbExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> BithumbExecutionClient:
        client = get_cached_bithumb_http_client(
            config.resolved_base_url_http(),
            config.api_key,
            config.api_secret,
            config.proxy_url,
        )
        return BithumbExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_bithumb_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )
