import unittest

from nautilus_trader.adapters.coinbase_intl.config import CoinbaseIntlDataClientConfig, CoinbaseIntlExecClientConfig
from nautilus_trader.adapters.coinbase_intl.factories import CoinbaseIntlLiveDataClientFactory, CoinbaseIntlLiveExecClientFactory
from nautilus_trader.live.factories import LiveDataClientFactory, LiveExecClientFactory


class CoinbaseFactoriesTest(unittest.TestCase):
    def test_registers_separate_data_and_execution_factories(self):
        self.assertTrue(issubclass(CoinbaseIntlLiveDataClientFactory, LiveDataClientFactory))
        self.assertTrue(issubclass(CoinbaseIntlLiveExecClientFactory, LiveExecClientFactory))
        self.assertNotIn("api_secret", CoinbaseIntlDataClientConfig.__struct_fields__)
        self.assertIn("api_secret", CoinbaseIntlExecClientConfig.__struct_fields__)

    def test_demo_cannot_create_a_production_session(self):
        with self.assertRaisesRegex(ValueError, "Coinbase.*[Dd]emo"):
            CoinbaseIntlExecClientConfig(environment="DEMO").validate_live()
