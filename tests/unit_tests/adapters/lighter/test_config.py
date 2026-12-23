"""Lighter Python adapter configuration defaults and wiring."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from nautilus_trader.adapters.lighter import factories
from nautilus_trader.adapters.lighter.config import LighterDataClientConfig
from nautilus_trader.adapters.lighter.config import LighterExecClientConfig
from nautilus_trader.adapters.lighter.constants import LIGHTER_VENUE
from nautilus_trader.adapters.lighter.data import lighter_bar_type_supported
from nautilus_trader.adapters.lighter.factories import resolve_environment
from nautilus_trader.core.nautilus_pyo3 import LighterEnvironment
from nautilus_trader.model.data import BarType


class LighterConfigTests(unittest.TestCase):
    def test_exec_defaults_do_not_authorize_integrator(self) -> None:
        config = LighterExecClientConfig()
        assert not config.integrator_attribution
        assert not config.submit_integrator_approval
        assert config.market_order_slippage_bps == 50
        assert config.product_types == ("PERP",)
        assert config.private_key is None

    def test_data_defaults_load_perpetuals_only(self) -> None:
        config = LighterDataClientConfig(environment=LighterEnvironment.TESTNET)
        assert config.product_types == ("PERP",)
        assert config.environment == LighterEnvironment.TESTNET

    def test_environment_defaults_to_mainnet(self) -> None:
        assert resolve_environment(None) == LighterEnvironment.MAINNET
        assert resolve_environment(LighterEnvironment.TESTNET) == LighterEnvironment.TESTNET

    def test_venue(self) -> None:
        assert LIGHTER_VENUE.value == "LIGHTER"


class LighterPublicFactoryTests(unittest.TestCase):
    def tearDown(self) -> None:
        factories._HTTP_CLIENTS.clear()

    def test_public_and_execution_clients_do_not_share_credential_resolution(self) -> None:
        # 两类客户端必须使用不同缓存键, 避免公共行情间接复用执行签名器。
        with patch.object(factories.nautilus_pyo3, "LighterHttpClient", create=True) as constructor:
            constructor.side_effect = [object(), object()]
            public = factories.get_cached_lighter_http_client(resolve_credentials=False)
            execution = factories.get_cached_lighter_http_client(
                resolve_credentials=True,
                private_key="test-key",
                account_index=1,
                api_key_index=4,
            )
            again = factories.get_cached_lighter_http_client(resolve_credentials=False)
        assert public is again
        assert public is not execution
        assert constructor.call_args_list[0].kwargs["resolve_credentials"] is False
        assert constructor.call_args_list[1].kwargs["resolve_credentials"] is True

    def test_environment_resolved_credentials_are_not_cached(self) -> None:
        with patch.object(factories.nautilus_pyo3, "LighterHttpClient", create=True) as constructor:
            constructor.side_effect = [object(), object()]
            first = factories.get_cached_lighter_http_client()
            second = factories.get_cached_lighter_http_client()
        assert first is not second
        assert constructor.call_count == 2

    def test_data_factory_explicitly_disables_credential_resolution(self) -> None:
        with (
            patch.object(factories, "get_cached_lighter_http_client") as client,
            patch.object(factories.nautilus_pyo3, "LighterWebSocketClient", create=True),
            patch.object(factories, "get_lighter_instrument_provider"),
            patch.object(factories, "LighterDataClient"),
        ):
            factories.LighterLiveDataClientFactory.create(
                loop=None,
                name="LIGHTER",
                config=LighterDataClientConfig(),
                msgbus=None,
                cache=None,
                clock=None,
            )
        assert client.call_args.kwargs["resolve_credentials"] is False


class LighterBarTypeTests(unittest.TestCase):
    def test_supported_external_candles(self) -> None:
        for spec in (
            "1-MINUTE",
            "5-MINUTE",
            "15-MINUTE",
            "30-MINUTE",
            "1-HOUR",
            "4-HOUR",
            "12-HOUR",
            "1-DAY",
        ):
            bar_type = BarType.from_str(f"BTC-PERP.LIGHTER-{spec}-LAST-EXTERNAL")
            assert lighter_bar_type_supported(bar_type) is None, spec

    def test_unsupported_bar_types(self) -> None:
        for value in (
            "BTC-PERP.LIGHTER-2-HOUR-LAST-EXTERNAL",
            "BTC-PERP.LIGHTER-1-WEEK-LAST-EXTERNAL",
            "BTC-PERP.LIGHTER-1-MINUTE-LAST-INTERNAL",
            "BTC-PERP.LIGHTER-1-MINUTE-MID-EXTERNAL",
        ):
            assert lighter_bar_type_supported(BarType.from_str(value)) is not None, value


if __name__ == "__main__":
    unittest.main()
