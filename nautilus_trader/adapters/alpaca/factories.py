"""Factories for Alpaca live clients (AlgoRover `resolve_adapter` discovery)."""

from __future__ import annotations

import asyncio
from functools import lru_cache

from nautilus_trader.adapters.alpaca.config import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca.data import AlpacaDataClient
from nautilus_trader.adapters.alpaca.enums import resolve_alpaca_api_credentials
from nautilus_trader.adapters.alpaca.execution import AlpacaExecutionClient
from nautilus_trader.adapters.alpaca.http import AlpacaHttpClient
from nautilus_trader.adapters.alpaca.providers import AlpacaInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


def get_cached_alpaca_http_client(
    api_key: str | None = None,
    api_secret: str | None = None,
    base_url: str | None = None,
    data_url: str | None = None,
    demo: bool = False,
) -> AlpacaHttpClient:
    """Cache and return an Alpaca HTTP client."""
    resolved_key, resolved_secret = resolve_alpaca_api_credentials(
        api_key,
        api_secret,
        demo=demo,
    )
    return _cached_alpaca_http_client(
        resolved_key,
        resolved_secret,
        base_url,
        data_url,
        demo,
    )


@lru_cache(1)
def _cached_alpaca_http_client(
    api_key: str | None,
    api_secret: str | None,
    base_url: str | None,
    data_url: str | None,
    demo: bool,
) -> AlpacaHttpClient:
    return AlpacaHttpClient(
        api_key=api_key,
        api_secret=api_secret,
        demo=demo,
        base_url=base_url,
        data_url=data_url,
    )


@lru_cache(1)
def get_cached_alpaca_instrument_provider(
    client: AlpacaHttpClient,
    config: InstrumentProviderConfig | None = None,
) -> AlpacaInstrumentProvider:
    """Cache and return an Alpaca instrument provider."""
    return AlpacaInstrumentProvider(client=client, config=config)


class AlpacaLiveDataClientFactory(LiveDataClientFactory):
    """Provides an Alpaca live data client factory."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: AlpacaDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> AlpacaDataClient:
        client = get_cached_alpaca_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            base_url=config.base_url_http,
            data_url=config.base_url_data,
            demo=config.resolved_environment().is_demo,
        )
        provider = get_cached_alpaca_instrument_provider(client, config.instrument_provider)
        return AlpacaDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )


class AlpacaLiveExecClientFactory(LiveExecClientFactory):
    """Provides an Alpaca live execution client factory."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: AlpacaExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> AlpacaExecutionClient:
        client = get_cached_alpaca_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            base_url=config.base_url_http,
            data_url=config.base_url_data,
            demo=config.resolved_environment().is_demo,
        )
        provider = get_cached_alpaca_instrument_provider(client, config.instrument_provider)
        return AlpacaExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )
