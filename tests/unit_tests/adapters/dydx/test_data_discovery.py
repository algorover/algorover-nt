"""dYdX 市场发现的 PyO3/Cython 合约转换离线回归。"""

import asyncio
import importlib.util
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock

from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.data import Data
from nautilus_trader.model.instruments import CryptoPerpetual


# 测试源码而不是当前环境中已经安装的 wheel。
source = Path(__file__).resolve().parents[4] / "nautilus_trader/adapters/dydx/data.py"
spec = importlib.util.spec_from_file_location("dydx_discovery_source", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def make_btc_instrument():
    return nautilus_pyo3.CryptoPerpetual(
        instrument_id=nautilus_pyo3.InstrumentId.from_str("BTC-USD-PERP.DYDX"),
        raw_symbol=nautilus_pyo3.Symbol("BTC-USD"),
        base_currency=nautilus_pyo3.Currency.from_str("BTC"),
        quote_currency=nautilus_pyo3.Currency.from_str("USD"),
        settlement_currency=nautilus_pyo3.Currency.from_str("USDC"),
        is_inverse=False,
        price_precision=1,
        size_precision=4,
        price_increment=nautilus_pyo3.Price.from_str("0.1"),
        size_increment=nautilus_pyo3.Quantity.from_str("0.0001"),
        maker_fee=Decimal("0"),
        taker_fee=Decimal("0"),
        margin_init=Decimal("0.05"),
        margin_maint=Decimal("0.03"),
        multiplier=None,
        lot_size=None,
        max_quantity=None,
        min_quantity=nautilus_pyo3.Quantity.from_str("0.0001"),
        max_notional=None,
        min_notional=None,
        max_price=None,
        min_price=None,
        ts_event=0,
        ts_init=0,
    )


def test_discovered_btc_uses_native_for_ws_and_cython_for_engine():
    native = make_btc_instrument()
    client = SimpleNamespace(
        _http_client=SimpleNamespace(fetch_instrument=AsyncMock(return_value=native)),
        _ws_client=SimpleNamespace(cache_instrument=Mock()),
        _instrument_provider=SimpleNamespace(add=Mock()),
        _handle_data=Mock(),
        _log=Mock(),
    )

    asyncio.run(module.DydxDataClient._fetch_new_instrument(client, "BTC-USD"))

    client._ws_client.cache_instrument.assert_called_once_with(native)
    instrument = client._handle_data.call_args.args[0]
    client._instrument_provider.add.assert_called_once_with(instrument)
    assert isinstance(instrument, CryptoPerpetual)
    assert isinstance(instrument, Data)
    assert str(instrument.id) == "BTC-USD-PERP.DYDX"
    assert str(instrument.quote_currency) == "USD"
    assert str(instrument.settlement_currency) == "USDC"
    assert str(instrument.size_increment) == "0.0001"
    assert str(instrument.price_increment) == "0.1"
    client._log.error.assert_not_called()


def test_missing_or_unconvertible_instrument_does_not_pollute_caches():
    client = SimpleNamespace(
        _http_client=SimpleNamespace(fetch_instrument=AsyncMock(return_value=None)),
        _ws_client=SimpleNamespace(cache_instrument=Mock()),
        _instrument_provider=SimpleNamespace(add=Mock()),
        _handle_data=Mock(),
        _log=Mock(),
    )

    asyncio.run(module.DydxDataClient._fetch_new_instrument(client, "BTC-USD"))
    client._http_client.fetch_instrument.return_value = object()
    asyncio.run(module.DydxDataClient._fetch_new_instrument(client, "BTC-USD"))

    client._ws_client.cache_instrument.assert_not_called()
    client._instrument_provider.add.assert_not_called()
    client._handle_data.assert_not_called()
    client._log.warning.assert_called_once()
    client._log.error.assert_called_once()
