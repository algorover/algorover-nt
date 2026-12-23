"""Factories for Upbit live clients."""

from __future__ import annotations

import asyncio
from functools import lru_cache

from nautilus_trader.adapters.upbit.config import UpbitDataClientConfig
from nautilus_trader.adapters.upbit.config import UpbitExecClientConfig
from nautilus_trader.adapters.upbit.data import UpbitDataClient
from nautilus_trader.adapters.upbit.execution import UpbitExecutionClient
from nautilus_trader.adapters.upbit.http import UpbitHttpClient
from nautilus_trader.adapters.upbit.providers import UpbitInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


@lru_cache(4)
def get_cached_upbit_http_client(
    base_url: str,
    api_key: str | None = None,
    api_secret: str | None = None,
    proxy_url: str | None = None,
) -> UpbitHttpClient:
    """One REST client per host and key. A public client is not reused for private calls."""
    return UpbitHttpClient(base_url, api_key=api_key, api_secret=api_secret, proxy_url=proxy_url)


@lru_cache(4)
def get_cached_upbit_instrument_provider(
    client: UpbitHttpClient,
    config: InstrumentProviderConfig | None = None,
) -> UpbitInstrumentProvider:
    return UpbitInstrumentProvider(client=client, config=config)


class UpbitLiveDataClientFactory(LiveDataClientFactory):
    """Provide an Upbit live market data client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: UpbitDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> UpbitDataClient:
        client = get_cached_upbit_http_client(config.resolved_base_url_http(), proxy_url=config.proxy_url)
        return UpbitDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_upbit_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )


class UpbitLiveExecClientFactory(LiveExecClientFactory):
    """Provide an Upbit live execution client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: UpbitExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> UpbitExecutionClient:
        client = get_cached_upbit_http_client(
            config.resolved_base_url_http(),
            config.api_key,
            config.api_secret,
            config.proxy_url,
        )
        return UpbitExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_upbit_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )
