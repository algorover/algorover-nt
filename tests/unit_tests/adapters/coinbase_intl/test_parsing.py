"""固定公开响应的解析边界测试，不连接交易所。"""
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import unittest

from nautilus_trader.adapters.coinbase_intl.parsing import chart_rows, instrument_from_metadata
from nautilus_trader.adapters.coinbase_intl.symbol import instrument_name, eligible_instrument
from nautilus_trader.model.objects import Price, Quantity

FIXTURE = Path(__file__).resolve().parents[3] / "test_data/coinbase_intl/btc.json"


class ParsingTests(unittest.TestCase):
    def setUp(self):
        self.row = json.loads(FIXTURE.read_text())

    def test_base_quantity_not_contract_quantity(self):
        instrument = instrument_from_metadata(self.row, 123)
        self.assertEqual(str(instrument.id), "BTC_USDC-PERPETUAL.COINBASE_INTL")
        self.assertEqual(instrument_name(str(instrument.id)), self.row["instrument_name"])
        self.assertEqual(str(instrument.settlement_currency), "USDC")
        self.assertEqual(instrument.multiplier.as_decimal(), Decimal(1))
        self.assertEqual(instrument.size_increment.as_decimal(), Decimal(".0001"))
        self.assertEqual(instrument.notional_value(Quantity.from_str("0.0010"), Price.from_str("60000.0")).as_decimal(), Decimal(60))
        self.assertEqual(Decimal(60)*instrument.taker_fee, Decimal(".021"))
        # 0.001 BTC 上涨 1000 USDC，毛利润为 1 USDC；空头反向为 -1。
        self.assertEqual(Decimal(".001")*(Decimal(61000)-Decimal(60000))*instrument.multiplier.as_decimal(), Decimal(1))
        self.assertEqual(instrument.info["fetched_at_ns"], 123)

    def test_preserves_1000_prefix_and_filters_products(self):
        row = {**self.row, "base_currency": "1000BONK", "instrument_name": "1000BONK_USDC-PERPETUAL"}
        self.assertTrue(eligible_instrument(row))
        for key, value in [("is_active", False), ("instrument_type", "reversed"), ("underlying_type", "equity"),
                           ("underlying_type", "crypto_index"), ("settlement_currency", "USD"),
                           ("instrument_name", "BTC-25DEC26"), ("settlement_period", "month")]:
            self.assertFalse(eligible_instrument({**self.row, key: value}))

    def test_missing_and_malformed_financial_metadata_is_rejected(self):
        for key in ("maker_commission", "taker_commission", "tick_size", "contract_size", "min_trade_amount"):
            for value in (None, "NaN", "Infinity"):
                with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                    instrument_from_metadata({**self.row, key: value}, 0)
        with self.assertRaises(ValueError):
            instrument_from_metadata({**self.row, "min_trade_amount": ".00015"}, 0)
        for value in (0, None, "NaN"):
            with self.subTest(qty_tick_size=value), self.assertRaises(ValueError):
                instrument_from_metadata({**self.row, "qty_tick_size": value}, 0)

    def test_chart_normalizes_duplicates_and_excludes_unclosed(self):
        result = {"status": "ok", "ticks": [3600000, 0, 0, 7200000], "open": [10]*4,
                  "high": [12]*4, "low": [9]*4, "close": [11]*4, "volume": [2]*4, "cost": [22]*4}
        rows = chart_rows(result, 3600000, 7200000)
        self.assertEqual([r[0] for r in rows], [0, 3600000])
        broken = deepcopy(result); broken["close"].pop()
        with self.assertRaisesRegex(ValueError, "truncated"):
            chart_rows(broken, 3600000, 7200000)
        broken = deepcopy(result); broken["volume"][0] = -1
        with self.assertRaisesRegex(ValueError, "OHLCV"):
            chart_rows(broken, 3600000, 7200000)
        broken = deepcopy(result); broken["close"][2] = 10
        with self.assertRaisesRegex(ValueError, "duplicate"):
            chart_rows(broken, 3600000, 7200000)
        self.assertEqual(chart_rows({"status": "no_data"}, 3600000, 7200000), [])
        with self.assertRaises(ValueError):
            chart_rows({**result, "status": "no_data"}, 3600000, 7200000)

    def test_frozen_public_hour_sample_uses_base_volume_and_open_timestamp(self):
        sample = json.loads(FIXTURE.with_name("chart-1h.json").read_text())
        rows = chart_rows(sample["result"], 3600000, 1790978400000)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0], (1790967600000, Decimal("84274.3"), Decimal("84368.1"),
                                   Decimal("83976.2"), Decimal("84311.5"), Decimal("620.8365")))
