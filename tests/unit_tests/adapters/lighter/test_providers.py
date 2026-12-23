from __future__ import annotations

import asyncio
import unittest
from typing import Any

from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.model.identifiers import InstrumentId


BTC_PERP_ID = InstrumentId.from_str("BTC-PERP.LIGHTER")
ETH_PERP_ID = InstrumentId.from_str("ETH-PERP.LIGHTER")


def pyo3_perp(base: str, max_notional: int) -> Any:
    usdc = nautilus_pyo3.Currency.from_str("USDC")
    return nautilus_pyo3.CryptoPerpetual(
        nautilus_pyo3.InstrumentId.from_str(f"{base}-PERP.LIGHTER"),
        nautilus_pyo3.Symbol(base),
        nautilus_pyo3.Currency.from_str(base),
        usdc,
        usdc,
        False,
        1,
        5,
        nautilus_pyo3.Price.from_str("0.1"),
        nautilus_pyo3.Quantity.from_str("0.00001"),
        0,
        0,
        max_notional=nautilus_pyo3.Money(max_notional, usdc),
    )


class FakeHttpClient:
    def __init__(self, instruments: list[Any]) -> None:
        self.instruments = instruments

    async def request_instruments(self) -> list[Any]:
        return self.instruments

    def market_index(self, instrument_id: Any) -> int:
        return {"BTC-PERP.LIGHTER": 1, "ETH-PERP.LIGHTER": 0}[str(instrument_id)]


class LighterInstrumentProviderTests(unittest.TestCase):
    # EP-357: 停用市场返回 order_quote_limit=0，Python 合约拒绝非正 max_notional。
    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.http = FakeHttpClient([pyo3_perp("ETH", 0), pyo3_perp("BTC", 1_000_000)])
        self.provider = LighterInstrumentProvider(client=self.http)

    def tearDown(self) -> None:
        self.loop.close()

    def test_load_all_skips_invalid_instrument_and_keeps_valid_ones(self) -> None:
        self.loop.run_until_complete(self.provider.load_all_async())

        assert self.provider.find(BTC_PERP_ID) is not None
        assert self.provider.find(ETH_PERP_ID) is None
        assert self.provider.market_index(BTC_PERP_ID) == 1
        assert [str(i.id) for i in self.provider.instruments_pyo3()] == ["BTC-PERP.LIGHTER"]

    def test_load_ids_does_not_convert_untargeted_instruments(self) -> None:
        self.loop.run_until_complete(self.provider.load_ids_async([BTC_PERP_ID]))

        assert self.provider.find(BTC_PERP_ID) is not None
        assert self.provider.find(ETH_PERP_ID) is None

    def test_load_ids_names_the_invalid_target_instrument(self) -> None:
        with self.assertRaises(ValueError) as caught:
            self.loop.run_until_complete(self.provider.load_ids_async([ETH_PERP_ID]))

        assert "ETH-PERP.LIGHTER" in str(caught.exception)
        assert "max_notional" in str(caught.exception)


if __name__ == "__main__":
    unittest.main()
