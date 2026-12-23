"""Aster 客户端装配；HTTP/Provider 按节点隔离，不缓存用户私钥。"""
from nautilus_trader.adapters.aster.config import AsterDataClientConfig, AsterExecClientConfig
from nautilus_trader.adapters.aster.data import AsterDataClient
from nautilus_trader.adapters.aster.execution import AsterExecutionClient
from nautilus_trader.adapters.aster.http import AsterHttpClient
from nautilus_trader.adapters.aster.providers import AsterInstrumentProvider
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


class AsterLiveDataClientFactory(LiveDataClientFactory):
    @staticmethod
    def create(loop, name, config: AsterDataClientConfig, msgbus, cache, clock) -> AsterDataClient:
        client = AsterHttpClient(config.resolved_base_url_http(), proxy_url=config.proxy_url)
        return AsterDataClient(loop, client, msgbus, cache, clock,
            AsterInstrumentProvider(client, config.instrument_provider), config, name)


class AsterLiveExecClientFactory(LiveExecClientFactory):
    @staticmethod
    def create(loop, name, config: AsterExecClientConfig, msgbus, cache, clock) -> AsterExecutionClient:
        client = AsterHttpClient(config.resolved_base_url_http(), account_address=config.account_address,
            private_key=config.private_key, proxy_url=config.proxy_url)
        return AsterExecutionClient(loop, client, msgbus, cache, clock,
            AsterInstrumentProvider(client, config.instrument_provider), config, name)
