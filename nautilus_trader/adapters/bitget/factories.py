"""Factories for Bitget live clients (AlgoRover `resolve_adapter` discovery)."""

from __future__ import annotations

import asyncio
from functools import lru_cache
from typing import Any

from nautilus_trader.adapters.bitget.config import BitgetDataClientConfig
from nautilus_trader.adapters.bitget.config import BitgetExecClientConfig
from nautilus_trader.adapters.bitget.data import BitgetDataClient
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.adapters.bitget.http import create_bitget_http_client
from nautilus_trader.adapters.bitget.providers import BitgetInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


@lru_cache(1)
def get_cached_bitget_http_client(
    api_key: str | None = None,
    api_secret: str | None = None,
    api_passphrase: str | None = None,
    base_url: str | None = None,
    demo: bool = False,
    channel_api_code: str | None = None,
) -> Any:
    """
    Cache and return a Bitget HTTP client with the given credentials.

    If a cached client with matching parameters already exists, the cached client will
    be returned.

    Parameters
    ----------
    api_key : str, optional
        The API key for the client.
    api_secret : str, optional
        The API secret for the client.
    api_passphrase : str, optional
        The passphrase used to create the API key.
    base_url : str, optional
        The base URL for the HTTP API endpoints.
    demo : bool, default False
        If True, signed requests carry the `paptrading: 1` header.
    channel_api_code : str, optional
        The broker channel API code sent in the `X-CHANNEL-API-CODE` header of signed requests.

    Returns
    -------
    nautilus_pyo3.bitget.BitgetHttpClient

    """
    return create_bitget_http_client(
        api_key=api_key,
        api_secret=api_secret,
        api_passphrase=api_passphrase,
        base_url=base_url,
        demo=demo,
        channel_api_code=channel_api_code,
    )


@lru_cache(1)
def get_cached_bitget_instrument_provider(
    client: Any,
    product_types: tuple[BitgetProductType, ...],
    config: InstrumentProviderConfig | None = None,
) -> BitgetInstrumentProvider:
    """
    Cache and return a Bitget instrument provider.

    If a cached provider already exists, then that provider will be returned.

    Parameters
    ----------
    client : nautilus_pyo3.bitget.BitgetHttpClient
        The Bitget HTTP client.
    product_types : tuple[BitgetProductType, ...]
        The product categories to load.
    config : InstrumentProviderConfig, optional
        The instrument provider configuration, by default None.

    Returns
    -------
    BitgetInstrumentProvider

    """
    return BitgetInstrumentProvider(
        client=client,
        product_types=product_types,
        config=config,
    )


class BitgetLiveDataClientFactory(LiveDataClientFactory):
    """
    Provides a Bitget live data client factory.
    """

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: BitgetDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> BitgetDataClient:
        """
        Create a new Bitget data client.

        Parameters
        ----------
        loop : asyncio.AbstractEventLoop
            The event loop for the client.
        name : str
            The custom client ID.
        config : BitgetDataClientConfig
            The client configuration.
        msgbus : MessageBus
            The message bus for the client.
        cache : Cache
            The cache for the client.
        clock : LiveClock
            The clock for the client.

        Returns
        -------
        BitgetDataClient

        """
        client = get_cached_bitget_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            api_passphrase=config.api_passphrase,
            base_url=config.base_url_http,
            demo=config.resolved_environment().is_demo,
        )
        provider = get_cached_bitget_instrument_provider(
            client=client,
            product_types=tuple(config.product_types),
            config=config.instrument_provider,
        )
        return BitgetDataClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )


class BitgetLiveExecClientFactory(LiveExecClientFactory):
    """
    Provides a Bitget live execution client factory.
    """

    @staticmethod
    def create(  # type: ignore[override]
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: BitgetExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> BitgetExecutionClient:
        """
        Create a new Bitget execution client.

        Parameters
        ----------
        loop : asyncio.AbstractEventLoop
            The event loop for the client.
        name : str
            The custom client ID.
        config : BitgetExecClientConfig
            The client configuration.
        msgbus : MessageBus
            The message bus for the client.
        cache : Cache
            The cache for the client.
        clock : LiveClock
            The clock for the client.

        Returns
        -------
        BitgetExecutionClient

        """
        client = get_cached_bitget_http_client(
            api_key=config.api_key,
            api_secret=config.api_secret,
            api_passphrase=config.api_passphrase,
            base_url=config.base_url_http,
            demo=config.resolved_environment().is_demo,
            channel_api_code=config.broker_id,
        )
        provider = get_cached_bitget_instrument_provider(
            client=client,
            product_types=tuple(config.product_types),
            config=config.instrument_provider,
        )
        return BitgetExecutionClient(
            loop=loop,
            client=client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )
