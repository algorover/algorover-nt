# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

from __future__ import annotations

import asyncio
from typing import Any

from nautilus_trader.adapters.lighter.config import LighterDataClientConfig
from nautilus_trader.adapters.lighter.config import LighterExecClientConfig
from nautilus_trader.adapters.lighter.data import LighterDataClient
from nautilus_trader.adapters.lighter.execution import LighterExecutionClient
from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.config import InstrumentProviderConfig
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


# PyO3 enums are not hashable, so clients are cached under explicit string keys.
# Keys never leave the process; the private key participates so different
# credential scopes never share a signer.
_HTTP_CLIENTS: dict[tuple, Any] = {}


def resolve_environment(environment: Any | None) -> Any:
    return environment if environment is not None else nautilus_pyo3.LighterEnvironment.MAINNET


def get_cached_lighter_http_client(
    environment: Any | None = None,
    base_url: str | None = None,
    timeout_secs: int = 60,
    proxy_url: str | None = None,
    private_key: str | None = None,
    account_index: int | None = None,
    api_key_index: int | None = None,
    integrator_attribution: bool = False,
    sendtx_quota_per_min: int | None = None,
    resolve_credentials: bool = True,
) -> Any:
    """
    Return a cached ``nautilus_pyo3.LighterHttpClient`` for the given scope.

    Data and execution clients in the same scope share one HTTP client so the
    venue market registry (``market_index``) is loaded once.
    """
    environment = resolve_environment(environment)
    key = (
        str(environment),
        base_url,
        timeout_secs,
        proxy_url,
        private_key,
        account_index,
        api_key_index,
        integrator_attribution,
        sendtx_quota_per_min,
        resolve_credentials,
    )
    # 环境回退凭据会随进程环境改变, 原始 None 不能作为账号身份缓存键。
    cacheable = not resolve_credentials or all(
        value is not None for value in (private_key, account_index, api_key_index)
    )
    client = _HTTP_CLIENTS.get(key) if cacheable else None
    if client is None:
        client = nautilus_pyo3.LighterHttpClient(
            environment=environment,
            base_url=base_url,
            timeout_secs=timeout_secs,
            proxy_url=proxy_url,
            private_key=private_key,
            account_index=account_index,
            api_key_index=api_key_index,
            integrator_attribution=integrator_attribution,
            sendtx_quota_per_min=sendtx_quota_per_min,
            resolve_credentials=resolve_credentials,
        )
        if cacheable:
            _HTTP_CLIENTS[key] = client
    return client


def get_lighter_instrument_provider(
    client: Any,
    config: InstrumentProviderConfig | None,
    product_types: tuple[str, ...],
) -> LighterInstrumentProvider:
    return LighterInstrumentProvider(client=client, config=config, product_types=product_types)


class LighterLiveDataClientFactory(LiveDataClientFactory):
    """
    Provides a Lighter live data client factory (Python ``TradingNode``).
    """

    @staticmethod
    def create(  # type: ignore
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: LighterDataClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> LighterDataClient:
        environment = resolve_environment(config.environment)
        client = get_cached_lighter_http_client(
            environment=environment,
            base_url=config.base_url_http,
            timeout_secs=config.http_timeout_secs,
            proxy_url=config.proxy_url,
            resolve_credentials=False,  # 公开行情不能回退读取执行凭据。
        )
        ws_client = nautilus_pyo3.LighterWebSocketClient(
            environment=environment,
            url=config.base_url_ws,
            timeout_secs=config.ws_timeout_secs,
            proxy_url=config.proxy_url,
        )
        provider = get_lighter_instrument_provider(
            client,
            config.instrument_provider,
            config.product_types,
        )
        return LighterDataClient(
            loop=loop,
            client=client,
            ws_client=ws_client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )


class LighterLiveExecClientFactory(LiveExecClientFactory):
    """
    Provides a Lighter live execution client factory (Python ``TradingNode``).
    """

    @staticmethod
    def create(  # type: ignore
        loop: asyncio.AbstractEventLoop,
        name: str,
        config: LighterExecClientConfig,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
    ) -> LighterExecutionClient:
        environment = resolve_environment(config.environment)
        client = get_cached_lighter_http_client(
            environment=environment,
            base_url=config.base_url_http,
            timeout_secs=config.http_timeout_secs,
            proxy_url=config.proxy_url,
            private_key=config.private_key,
            account_index=config.account_index,
            api_key_index=config.api_key_index,
            integrator_attribution=config.integrator_attribution,
            sendtx_quota_per_min=config.sendtx_quota_per_min,
        )
        ws_client = nautilus_pyo3.LighterWebSocketClient(
            environment=environment,
            url=config.base_url_ws,
            timeout_secs=config.ws_timeout_secs,
            proxy_url=config.proxy_url,
        )
        provider = get_lighter_instrument_provider(
            client,
            config.instrument_provider,
            config.product_types,
        )
        return LighterExecutionClient(
            loop=loop,
            client=client,
            ws_client=ws_client,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=provider,
            config=config,
            name=name,
        )
