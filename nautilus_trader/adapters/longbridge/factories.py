"""Factories for Longbridge live clients."""

from __future__ import annotations

import asyncio

from nautilus_trader.adapters.longbridge.config import LongbridgeDataClientConfig
from nautilus_trader.adapters.longbridge.config import LongbridgeExecClientConfig
from nautilus_trader.adapters.longbridge.data import LongbridgeDataClient
from nautilus_trader.adapters.longbridge.execution import LongbridgeExecutionClient
from nautilus_trader.adapters.longbridge.providers import LongbridgeInstrumentProvider
from nautilus_trader.adapters.longbridge.sdk import LongbridgeQuoteClient
from nautilus_trader.adapters.longbridge.sdk import LongbridgeTradeClient
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


class LongbridgeLiveDataClientFactory(LiveDataClientFactory):
    """Create one credential-scoped Longbridge quote client and provider."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: LongbridgeDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> LongbridgeDataClient:
        client = LongbridgeQuoteClient.create(config, loop)
        provider = LongbridgeInstrumentProvider(
            client,
            grid_info_loader=client.grid_info,
            config=config.instrument_provider,
        )
        return LongbridgeDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )


class LongbridgeLiveExecClientFactory(LiveExecClientFactory):
    """Create credential-scoped Longbridge trade and instrument clients."""

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: LongbridgeExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> LongbridgeExecutionClient:
        quote_config = LongbridgeDataClientConfig(
            app_key=config.app_key,
            app_secret=config.app_secret,
            access_token=config.access_token,
            environment=config.environment,
            http_url=config.http_url,
            quote_ws_url=config.quote_ws_url,
            enable_overnight=config.enable_overnight,
            instrument_provider=config.instrument_provider,
        )
        quote_client = LongbridgeQuoteClient.create(quote_config, loop)
        provider = LongbridgeInstrumentProvider(
            quote_client,
            grid_info_loader=quote_client.grid_info,
            config=config.instrument_provider,
        )
        return LongbridgeExecutionClient(
            loop=loop,
            client=LongbridgeTradeClient.create(config, loop),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )
