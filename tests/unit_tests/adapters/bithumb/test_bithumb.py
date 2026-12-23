"""Bithumb signing, empty-order status, balances and candle cursors. No network."""

from __future__ import annotations

import base64
import io
import json
import unittest
from decimal import Decimal

from nautilus_trader.adapters.bithumb.config import _live_only
from nautilus_trader.adapters.bithumb.history import closed_candles
from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.http import legacy_signature
from nautilus_trader.adapters.bithumb.parsing import balance_amounts
from nautilus_trader.adapters.bithumb.parsing import order_quantities
from nautilus_trader.adapters.bithumb.parsing import order_status_from_quantities
from nautilus_trader.adapters.bithumb.symbol import instrument_id_from_market
from nautilus_trader.adapters.bithumb.symbol import market_from_instrument_id
from nautilus_trader.model.enums import OrderStatus


class _Response(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def _utc_ms(text: str) -> int:
    from datetime import datetime
    from datetime import timezone

    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)


class SigningTests(unittest.TestCase):
    def test_signature_is_base64_of_the_hex_digest(self) -> None:
        signed = legacy_signature("secret", "/info/balance", {"currency": "ALL"}, "1")
        decoded = base64.b64decode(signed).decode()
        self.assertEqual(len(signed), 172)
        self.assertEqual(len(decoded), 128)
        self.assertTrue(all(character in "0123456789abcdef" for character in decoded))
        self.assertNotEqual(base64.b64encode(bytes.fromhex(decoded)).decode(), signed)

    def test_demo_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "no DEMO"):
            _live_only("DEMO")


class PrivatePayloadTests(unittest.TestCase):
    def test_no_open_orders_is_an_empty_list(self) -> None:
        body = json.dumps({"status": "5600", "message": "no orders"}).encode()

        def opener(request, timeout):
            del request, timeout
            return _Response(body)

        client = BithumbHttpClient(api_key="k", api_secret="s", opener=opener)
        self.assertEqual(client.open_orders_blocking("USDT", "KRW"), [])

    def test_auth_failure_is_not_an_empty_book(self) -> None:
        body = json.dumps({"status": "5100", "message": "Bad Request.(Auth Data)"}).encode()

        def opener(request, timeout):
            del request, timeout
            return _Response(body)

        client = BithumbHttpClient(api_key="k", api_secret="s", opener=opener)
        from nautilus_trader.adapters.bithumb.http import BithumbRequestError

        with self.assertRaises(BithumbRequestError):
            client.open_orders_blocking("USDT", "KRW")

    def test_unknown_order_detail_is_absent(self) -> None:
        body = json.dumps({"status": "5500", "message": "Invalid Parameter"}).encode()

        def opener(request, timeout):
            del request, timeout
            return _Response(body)

        client = BithumbHttpClient(api_key="k", api_secret="s", opener=opener)
        self.assertIsNone(client.order_detail_blocking("0", "USDT", "KRW"))


class BalanceTests(unittest.TestCase):
    def test_free_is_the_rounded_total_minus_the_rounded_lock(self) -> None:
        total, locked, free = balance_amounts(Decimal("100.4"), Decimal("0.6"), "KRW")
        self.assertEqual(free, total - locked)
        self.assertEqual((total, locked, free), (Decimal(100), Decimal(1), Decimal(99)))


class CandleTests(unittest.TestCase):
    def test_close_is_one_interval_after_the_utc_open_and_the_cursor_is_kst(self) -> None:
        page = [{
            "candle_date_time_utc": "2026-11-10T10:00:00",
            "candle_date_time_kst": "2026-11-10T19:00:00",
            "opening_price": "1",
            "high_price": "2",
            "low_price": "1",
            "trade_price": "2",
            "candle_acc_trade_volume": "3",
        }]

        class Client:
            def __init__(self) -> None:
                self.cursors: list[str | None] = []

            def public_get_blocking(self, path, params=None):
                del path
                params = params or {}
                self.cursors.append(params.get("to"))
                if params.get("to"):
                    return []
                return page

        client = Client()
        open_ms = _utc_ms("2026-11-10T10:00:00")
        rows = closed_candles(client, "KRW-BTC", 1, open_ms, open_ms + 60_000, open_ms + 120_000)
        self.assertEqual(rows, [(open_ms, "1", "2", "1", "2", "3")])
        self.assertEqual(client.cursors, [None])

    def test_a_forming_candle_is_dropped(self) -> None:
        page = [{
            "candle_date_time_utc": "2026-11-10T10:00:00",
            "candle_date_time_kst": "2026-11-10T19:00:00",
            "opening_price": "1", "high_price": "1", "low_price": "1", "trade_price": "1",
            "candle_acc_trade_volume": "1",
        }]

        class Client:
            def public_get_blocking(self, path, params=None):
                del path, params
                return page

        open_ms = _utc_ms("2026-11-10T10:00:00")
        self.assertEqual(closed_candles(Client(), "KRW-BTC", 1, open_ms, open_ms + 60_000, open_ms + 30_000), [])

    def test_a_repeated_cursor_is_an_error(self) -> None:
        row = {
            "candle_date_time_utc": "2026-11-10T10:00:00",
            "candle_date_time_kst": "2026-11-10T19:00:00",
            "opening_price": "1", "high_price": "1", "low_price": "1", "trade_price": "1",
            "candle_acc_trade_volume": "1",
        }
        page = [row] * 200

        class Client:
            def public_get_blocking(self, path, params=None):
                del path, params
                return page

        open_ms = _utc_ms("2026-11-10T10:00:00")
        with self.assertRaisesRegex(ValueError, "repeated cursor"):
            closed_candles(Client(), "KRW-BTC", 1, open_ms - 86_400_000, open_ms + 60_000, open_ms + 120_000)


class SymbolTests(unittest.TestCase):
    def test_market_and_instrument_round_trip(self) -> None:
        instrument_id = instrument_id_from_market("KRW-BTC")
        self.assertEqual(str(instrument_id), "BTC-KRW.BITHUMB")
        self.assertEqual(market_from_instrument_id(instrument_id), "KRW-BTC")

    def test_open_order_quantities_stay_accepted(self) -> None:
        quantity, remaining, filled, price = order_quantities({
            "units": "5", "units_remaining": "5", "price": "1000", "type": "bid",
        })
        self.assertEqual((quantity, remaining, filled, price), (Decimal(5), Decimal(5), Decimal(0), "1000"))
        self.assertEqual(order_status_from_quantities(remaining, filled, None), OrderStatus.ACCEPTED)

    def test_detail_without_remaining_stays_open_until_cancel(self) -> None:
        quantity, remaining, filled, price = order_quantities({
            "order_qty": "5", "order_price": "1000", "order_status": "Pending", "type": "bid", "contract": [],
        })
        self.assertEqual((quantity, remaining, filled, price), (Decimal(5), Decimal(5), Decimal(0), "1000"))
        self.assertEqual(order_status_from_quantities(remaining, filled, "Pending"), OrderStatus.ACCEPTED)
        self.assertEqual(order_status_from_quantities(remaining, filled, "Cancel"), OrderStatus.CANCELED)


if __name__ == "__main__":
    unittest.main()
