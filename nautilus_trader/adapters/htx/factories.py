from nautilus_trader.adapters.htx.config import protocol
from nautilus_trader.adapters.htx.providers import HtxInstrumentProvider
from nautilus_trader.live.factories import LiveDataClientFactory, LiveExecClientFactory


class HtxLiveDataClientFactory(LiveDataClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        from nautilus_trader.adapters.htx.data import HtxDataClient

        api = protocol(config.environment, config.proxy_url)
        provider = HtxInstrumentProvider(api, config.instrument_provider)
        return HtxDataClient(loop, name, config, provider, msgbus, cache, clock)


class HtxLiveExecClientFactory(LiveExecClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        from nautilus_trader.adapters.htx.execution import HtxExecutionClient

        api = protocol(config.environment, config.proxy_url, config.api_key, config.api_secret)
        api.require_key()
        provider = HtxInstrumentProvider(api, config.instrument_provider)
        return HtxExecutionClient(loop, name, config, provider, msgbus, cache, clock)
