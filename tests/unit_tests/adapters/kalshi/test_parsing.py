"""Unit tests for Kalshi perpetual symbols, instruments and candles."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import unittest
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.kalshi.parsing import bar_from_kalshi_row
from nautilus_trader.adapters.kalshi.parsing import coin_price
from nautilus_trader.adapters.kalshi.parsing import fill_candle_gaps
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.adapters.kalshi.parsing import kalshi_candle_rows
from nautilus_trader.adapters.kalshi.parsing import kalshi_period_minutes
from nautilus_trader.adapters.kalshi.parsing import venue_price
from nautilus_trader.adapters.kalshi.symbol import kalshi_base
from nautilus_trader.adapters.kalshi.symbol import kalshi_instrument_id
from nautilus_trader.adapters.kalshi.symbol import kalshi_live_ticker
from nautilus_trader.adapters.kalshi.symbol import parse_kalshi_instrument_id
from nautilus_trader.model.data import BarType


# Fields of ``GET /margin/markets`` on 2026-11-03 (live), trimmed to the ones the adapter reads.
def _market(ticker: str, contract_size: str, multiplier: str = "1.000000", **extra: Any) -> dict[str, Any]:
    return {
        "ticker": ticker,
        "title": ticker,
        "asset_class": "Crypto",
        "status": "active",
        "contract_size": contract_size,
        "underlying_multiplier": multiplier,
        "tick_size": "0.0001",
        "fractional_trading_enabled": False,
        "leverage_estimate": 6.3858,
        **extra,
    }


BTC = _market("KXBTCPERP", "0.000100")
DOGE = _market("KXDOGEPERP", "100.000000")
KSHIB = _market("KXKSHIBPERP", "1000.000000", "1000.000000")
HOUR = 3_600_000_000_000


class SymbolTests(unittest.TestCase):
    def test_live_and_demo_tickers_name_the_same_instrument(self) -> None:
        self.assertEqual(str(kalshi_instrument_id("KXBTCPERP")), "BTC-USD-PERP.KALSHI")
        self.assertEqual(str(kalshi_instrument_id("KXBTCPERP1")), "BTC-USD-PERP.KALSHI")
        self.assertEqual(kalshi_base("KXKSHIBPERP"), "KSHIB")
        self.assertEqual(kalshi_live_ticker("ETH-USD-PERP.KALSHI"), "KXETHPERP")
        self.assertEqual(parse_kalshi_instrument_id("HYPE-USD-PERP.KALSHI"), "HYPE")

    def test_other_names_are_rejected(self) -> None:
        for bad in ("BTCUSD", "KXBTC", "KXBTCPERPX", "kxbtc-perp"):
            with self.assertRaises(ValueError):
                kalshi_base(bad)
        for bad in ("BTC-USDT-PERP.KALSHI", "BTC-USD-PERP.HYPERLIQUID"):
            with self.assertRaises(ValueError):
                parse_kalshi_instrument_id(bad)


class InstrumentTests(unittest.TestCase):
    def test_btc_is_priced_per_coin_with_the_contract_size_as_multiplier(self) -> None:
        instrument = instrument_from_kalshi_market(BTC, ts_init=1)
        self.assertEqual(str(instrument.id), "BTC-USD-PERP.KALSHI")
        self.assertEqual(str(instrument.raw_symbol), "KXBTCPERP")
        self.assertEqual(instrument.base_currency.code, "BTC")
        self.assertEqual(instrument.quote_currency.code, "USD")
        self.assertEqual(instrument.settlement_currency.code, "USD")
        self.assertFalse(instrument.is_inverse)
        # 0.0001 dollars per contract of 0.0001 BTC is one dollar per BTC.
        self.assertEqual(instrument.price_increment.as_decimal(), Decimal(1))
        self.assertEqual(instrument.price_precision, 0)
        self.assertEqual(instrument.multiplier.as_decimal(), Decimal("0.0001"))
        self.assertEqual(instrument.size_increment.as_decimal(), Decimal(1))
        self.assertEqual(instrument.min_quantity.as_decimal(), Decimal(1))

    def test_large_contracts_get_finer_coin_ticks(self) -> None:
        doge = instrument_from_kalshi_market(DOGE, ts_init=1)
        self.assertEqual(doge.price_increment.as_decimal(), Decimal("0.000001"))
        self.assertEqual(doge.price_precision, 6)
        self.assertEqual(doge.multiplier.as_decimal(), Decimal(100))
        kshib = instrument_from_kalshi_market(KSHIB, ts_init=1)
        self.assertEqual(str(kshib.id), "KSHIB-USD-PERP.KALSHI")
        self.assertEqual(kshib.price_precision, 7)

    def test_unexpected_ticks_and_fractional_contracts_are_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "tick_size"):
            instrument_from_kalshi_market({**BTC, "tick_size": "0.001"}, ts_init=1)
        with self.assertRaisesRegex(ValueError, "fractional"):
            instrument_from_kalshi_market({**BTC, "fractional_trading_enabled": True}, ts_init=1)

    def test_prices_round_trip_between_venue_and_coin(self) -> None:
        size = Decimal("0.0001")
        self.assertEqual(coin_price("7.6660", size), Decimal("76660"))
        self.assertEqual(venue_price(Decimal("76660"), size), Decimal("7.6660"))
        # A coin price between ticks rounds to the venue's 0.0001 tick.
        self.assertEqual(venue_price(Decimal("76660.4"), size), Decimal("7.6660"))
        self.assertEqual(venue_price(Decimal("0.07382"), Decimal(100)), Decimal("7.3820"))


class CandleTests(unittest.TestCase):
    def test_only_minute_hour_and_day_candles_exist(self) -> None:
        self.assertEqual(kalshi_period_minutes(60), 1)
        self.assertEqual(kalshi_period_minutes(3600), 60)
        self.assertEqual(kalshi_period_minutes(86400), 1440)
        for seconds in (300, 14400, 30):
            with self.assertRaises(ValueError):
                kalshi_period_minutes(seconds)

    def test_rows_are_coin_priced_and_minutes_without_trades_are_flat(self) -> None:
        traded = {"end_period_ts": 7200, "volume": "8.00",
                  "price": {"open": "7.6000", "high": "7.7000", "low": "7.5000", "close": "7.6500", "previous": "7.6"}}
        quiet = {"end_period_ts": 3600, "volume": "0.00",
                 "price": {"open": None, "high": None, "low": None, "close": None, "previous": "7.5900"}}
        empty = {"end_period_ts": 0, "price": {"close": None}}
        rows = kalshi_candle_rows([traded, quiet, empty], Decimal("0.0001"))
        self.assertEqual(rows, [
            (HOUR, Decimal(75900), Decimal(75900), Decimal(75900), Decimal(75900), Decimal(0)),
            (2 * HOUR, Decimal(76000), Decimal(77000), Decimal(75000), Decimal(76500), Decimal(8)),
        ])

    def test_gaps_between_rows_are_filled_but_nothing_is_added_outside_them(self) -> None:
        first = (HOUR, Decimal(1), Decimal(2), Decimal("0.5"), Decimal("1.5"), Decimal(3))
        last = (4 * HOUR, Decimal(2), Decimal(2), Decimal(2), Decimal(2), Decimal(1))
        filled = fill_candle_gaps([first, last], HOUR)
        self.assertEqual([row[0] for row in filled], [HOUR, 2 * HOUR, 3 * HOUR, 4 * HOUR])
        self.assertEqual(filled[1], (2 * HOUR, *(Decimal("1.5"),) * 4, Decimal(0)))
        self.assertEqual(fill_candle_gaps([], HOUR), [])

    def test_bar_is_close_stamped_at_instrument_precision(self) -> None:
        bar_type = BarType.from_str("BTC-USD-PERP.KALSHI-1-HOUR-LAST-EXTERNAL")
        row = (HOUR, Decimal(76000), Decimal(77000), Decimal(75000), Decimal(76500), Decimal(8))
        bar = bar_from_kalshi_row(bar_type, row, price_precision=0, size_precision=0)
        self.assertEqual((bar.ts_event, bar.ts_init), (HOUR, HOUR))
        self.assertEqual(str(bar.close), "76500")
        self.assertEqual(str(bar.volume), "8")
        flat = bar_from_kalshi_row(bar_type, (HOUR, *(Decimal(1),) * 4, Decimal(0)), 0, 0)
        self.assertEqual(flat.volume.as_decimal(), Decimal(0))


if __name__ == "__main__":
    unittest.main()
