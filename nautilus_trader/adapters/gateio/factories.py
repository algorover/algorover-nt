"""Factories for Gate.io live clients (AlgoRover `resolve_adapter` discovery)."""

from __future__ import annotations

import asyncio
from functools import lru_cache
from typing import Any

from nautilus_trader.adapters.gateio.config import GateioDataClientConfig
from nautilus_trader.adapters.gateio.config import GateioExecClientConfig
from nautilus_trader.adapters.gateio.data import GateioDataClient
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.adapters.gateio.http import create_gateio_http_client
from nautilus_trader.adapters.gateio.providers import GateioInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


@lru_cache(1)
def get_cached_gateio_http_client(
    api_key: str | None = None,
    api_secret: str | None = None,
    base_url: str | None = None,
    demo: bool = False,
    channel_id: str | None = None,
) -> Any:
    """Cache and return a Gate.io HTTP client with the given credentials."""
    return create_gateio_http_client(
        api_key=api_key,
        api_secret=api_secret,
        base_url=base_url,
        demo=demo,
        channel_id=channel_id,
    )


@lru_cache(1)
def get_cached_gateio_instrument_provider(
    client: Any,
    product_types: tuple[GateioProductType, ...],
    config: InstrumentProviderConfig | None = None,
) -> GateioInstrumentProvider:
    """Cache and return a Gate.io instrument provider."""
    return GateioInstrumentProvider(
        client=client,
        product_types=product_types,
        config=config,
    )


class GateioLiveDataClientFactory(LiveDataClientFactory):
    """Provides a Gate.io live data client factory."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: GateioDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> GateioDataClient:
        client = get_cached_gateio_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            base_url=config.base_url_http,
            demo=config.resolved_environment().is_demo,
        )
        provider = get_cached_gateio_instrument_provider(
            client=client,
            product_types=tuple(config.product_types),
            config=config.instrument_provider,
        )
        return GateioDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )


class GateioLiveExecClientFactory(LiveExecClientFactory):
    """Provides a Gate.io live execution client factory."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: GateioExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> GateioExecutionClient:
        client = get_cached_gateio_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            base_url=config.base_url_http,
            demo=config.resolved_environment().is_demo,
            channel_id=config.broker_id,
        )
        provider = get_cached_gateio_instrument_provider(
            client=client,
            product_types=tuple(config.product_types),
            config=config.instrument_provider,
        )
        return GateioExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )
