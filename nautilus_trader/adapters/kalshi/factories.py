"""Factories for Kalshi live clients."""

from __future__ import annotations

import asyncio
from functools import lru_cache

from nautilus_trader.adapters.kalshi.config import KalshiDataClientConfig
from nautilus_trader.adapters.kalshi.config import KalshiExecClientConfig
from nautilus_trader.adapters.kalshi.data import KalshiDataClient
from nautilus_trader.adapters.kalshi.execution import KalshiExecutionClient
from nautilus_trader.adapters.kalshi.http import KalshiHttpClient
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


@lru_cache(4)
def get_cached_kalshi_http_client(
    base_url: str,
    api_key: str | None = None,
    api_secret: str | None = None,
    proxy_url: str | None = None,
) -> KalshiHttpClient:
    """The REST client of one host and key; demo and live never share one."""
    return KalshiHttpClient(base_url, api_key=api_key, api_secret=api_secret, proxy_url=proxy_url)


@lru_cache(4)
def get_cached_kalshi_instrument_provider(
    client: KalshiHttpClient,
    config: InstrumentProviderConfig | None = None,
) -> KalshiInstrumentProvider:
    return KalshiInstrumentProvider(client=client, config=config)


class KalshiLiveDataClientFactory(LiveDataClientFactory):
    """Provide a Kalshi live market data client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: KalshiDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> KalshiDataClient:
        client = get_cached_kalshi_http_client(
            config.resolved_base_url_http(),
            config.api_key,
            config.api_secret,
            config.proxy_url,
        )
        return KalshiDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_kalshi_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )


class KalshiLiveExecClientFactory(LiveExecClientFactory):
    """Provide a Kalshi live execution client."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: KalshiExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> KalshiExecutionClient:
        client = get_cached_kalshi_http_client(
            config.resolved_base_url_http(),
            config.api_key,
            config.api_secret,
            config.proxy_url,
        )
        return KalshiExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=get_cached_kalshi_instrument_provider(client, config.instrument_provider),
            config=config,
            name=name,
        )
