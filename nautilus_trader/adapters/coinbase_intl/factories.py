from nautilus_trader.live.factories import LiveDataClientFactory, LiveExecClientFactory


class CoinbaseIntlLiveDataClientFactory(LiveDataClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        config.validate_live()
        from nautilus_trader.adapters.coinbase_intl.data import CoinbaseIntlDataClient
        from nautilus_trader.adapters.coinbase_intl.providers import CoinbaseIntlInstrumentProvider
        from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseRest

        public = CoinbaseRest(config.proxy_url)
        provider = CoinbaseIntlInstrumentProvider(public, config.instrument_provider)
        return CoinbaseIntlDataClient(loop, public, provider, name, config, msgbus, cache, clock)


class CoinbaseIntlLiveExecClientFactory(LiveExecClientFactory):
    @staticmethod
    def create(loop, name, config, msgbus, cache, clock):
        config.validate_live()
        from nautilus_trader.adapters.coinbase_intl.execution import CoinbaseIntlExecutionClient
        from nautilus_trader.adapters.coinbase_intl.providers import CoinbaseIntlInstrumentProvider
        from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseRest

        public = CoinbaseRest(config.proxy_url)
        provider = CoinbaseIntlInstrumentProvider(public, config.instrument_provider)
        return CoinbaseIntlExecutionClient(loop, provider, name, config, msgbus, cache, clock)
