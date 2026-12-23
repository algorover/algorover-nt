"""数据阶段边界：配置无凭证字段，工厂拒绝实时客户端，且不提供执行配置或工厂。"""
import unittest

from nautilus_trader.adapters.aster import config, constants, factories
from nautilus_trader.config import LiveExecClientConfig
from nautilus_trader.live.factories import LiveDataClientFactory
from nautilus_trader.live.factories import LiveExecClientFactory


class AsterDataStageTests(unittest.TestCase):
    def test_config_has_no_credential_fields(self):
        fields = set(config.AsterDataClientConfig.__struct_fields__)
        self.assertEqual(fields & {"api_key", "api_secret", "private_key", "account_address", "signer_address"}, set())
        self.assertIsNone(config.AsterDataClientConfig().proxy_url)

    def test_live_data_client_is_rejected(self):
        self.assertTrue(issubclass(factories.AsterLiveDataClientFactory, LiveDataClientFactory))
        with self.assertRaises(NotImplementedError):
            factories.AsterLiveDataClientFactory.create(None, "ASTER", config.AsterDataClientConfig(), None, None, None)

    def test_no_execution_surface(self):
        self.assertFalse([v for v in vars(config).values() if isinstance(v, type) and issubclass(v, LiveExecClientConfig)
                          and v.__module__ == config.__name__])
        self.assertFalse([v for v in vars(factories).values() if isinstance(v, type) and issubclass(v, LiveExecClientFactory)
                          and v.__module__ == factories.__name__])

    def test_venue_identity(self):
        self.assertEqual(str(constants.ASTER_VENUE), "ASTER")
        self.assertTrue(constants.ASTER_HTTP_BASE_URL.startswith("https://fapi.asterdex.com/"))


if __name__ == "__main__":
    unittest.main()
