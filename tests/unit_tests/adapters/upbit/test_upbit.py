"""Upbit signing, empty orders, ticks, balances and candle cursors. No network."""

from __future__ import annotations

import hashlib
import io
import json
import unittest
from decimal import Decimal
from urllib.error import HTTPError

from nautilus_trader.adapters.upbit.config import _live_only
from nautilus_trader.adapters.upbit.history import closed_candles
from nautilus_trader.adapters.upbit.http import UpbitHttpClient
from nautilus_trader.adapters.upbit.http import UpbitRequestError
from nautilus_trader.adapters.upbit.http import UpbitTransportError
from nautilus_trader.adapters.upbit.http import encode_params
from nautilus_trader.adapters.upbit.parsing import balance_amounts
from nautilus_trader.adapters.upbit.parsing import krw_tick
from nautilus_trader.adapters.upbit.parsing import on_tick
from nautilus_trader.adapters.upbit.parsing import usdt_tick
from nautilus_trader.adapters.upbit.parsing import order_quantities
from nautilus_trader.adapters.upbit.parsing import order_status
from nautilus_trader.adapters.upbit.parsing import trade_fees
from nautilus_trader.adapters.upbit.parsing import trade_rows
from nautilus_trader.adapters.upbit.symbol import instrument_id_from_market
from nautilus_trader.adapters.upbit.symbol import market_from_instrument_id
from nautilus_trader.model.enums import OrderSide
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
    def test_query_hash_is_sha512_of_the_query_string(self) -> None:
        seen: dict[str, str | None] = {}

        def factory(access_key, secret, query):
            del access_key, secret
            seen["query"] = query
            return "token"

        def opener(request, timeout):
            del timeout
            seen["url"] = request.full_url
            seen["authorization"] = request.get_header("Authorization")
            if "chance" in request.full_url:
                return _Response(json.dumps({"bid_fee": "0.0005", "ask_fee": "0.0005"}).encode())
            return _Response(json.dumps([{"currency": "KRW", "balance": "1", "locked": "0"}]).encode())

        client = UpbitHttpClient(api_key="k", api_secret="s", opener=opener, token_factory=factory)
        self.assertEqual(client.accounts_blocking()[0]["currency"], "KRW")
        self.assertIsNone(seen["query"])
        client.chance_blocking("KRW-BTC")
        query = "market=KRW-BTC"
        self.assertEqual(seen["query"], query)
        self.assertIn(query, seen["url"])
        self.assertEqual(seen["authorization"], "Bearer token")
        self.assertEqual(hashlib.sha512(query.encode()).hexdigest(), hashlib.sha512(encode_params({"market": "KRW-BTC"}).encode()).hexdigest())

    def test_a_place_is_one_post_and_a_lost_response_is_not_sent_again(self) -> None:
        calls: list[str] = []

        def opener(request, timeout):
            del timeout
            calls.append(request.get_method())
            if request.get_method() == "POST":
                raise OSError("timed out")
            return _Response(b"{}")

        client = UpbitHttpClient(api_key="k", api_secret="s", opener=opener, token_factory=lambda *_: "t")
        with self.assertRaises(UpbitTransportError):
            client.place_order_blocking({"market": "KRW-BTC", "side": "bid", "ord_type": "limit", "price": "1000", "volume": "5", "identifier": "one"})
        self.assertEqual(calls, ["POST"])

    def test_demo_is_refused(self) -> None:
        with self.assertRaisesRegex(ValueError, "no DEMO"):
            _live_only("DEMO")


class PrivatePayloadTests(unittest.TestCase):
    def test_no_open_orders_is_an_empty_list(self) -> None:
        def opener(request, timeout):
            del request, timeout
            return _Response(b"[]")

        client = UpbitHttpClient(api_key="k", api_secret="s", opener=opener, token_factory=lambda *_: "t")
        self.assertEqual(client.open_orders_blocking("KRW-BTC"), [])

    def test_auth_failure_is_not_an_empty_book(self) -> None:
        def opener(request, timeout):
            del timeout
            body = json.dumps({"error": {"name": "invalid_access_key", "message": "bad"}}).encode()
            raise HTTPError(request.full_url, 401, "unauthorized", hdrs=None, fp=io.BytesIO(body))

        client = UpbitHttpClient(api_key="k", api_secret="s", opener=opener, token_factory=lambda *_: "t")
        with self.assertRaises(UpbitRequestError) as caught:
            client.open_orders_blocking()
        self.assertEqual(caught.exception.status, "invalid_access_key")

    def test_unknown_order_is_absent(self) -> None:
        def opener(request, timeout):
            del timeout
            body = json.dumps({"error": {"name": "order_not_found", "message": "missing"}}).encode()
            raise HTTPError(request.full_url, 404, "missing", hdrs=None, fp=io.BytesIO(body))

        client = UpbitHttpClient(api_key="k", api_secret="s", opener=opener, token_factory=lambda *_: "t")
        self.assertIsNone(client.order_blocking(identifier="missing"))


class BalanceTests(unittest.TestCase):
    def test_free_plus_locked_is_the_total(self) -> None:
        total, locked, free = balance_amounts(Decimal("100.4"), Decimal("0.6"), "KRW")
        self.assertEqual(free, total - locked)
        self.assertEqual((total, locked, free), (Decimal(101), Decimal(1), Decimal(100)))


class TickTests(unittest.TestCase):
    def test_ticks_match_the_public_book(self) -> None:
        samples = {
            "101280000": "1000",
            "2830000": "1000",
            "301700": "100",
            "11070": "10",
            "1015": "1",
            "105": "1",
            "10.1": "0.1",
            "1.12": "0.01",
            "0.126": "0.001",
            "0.00605": "0.00001",
            "600000": "500",
            "60000": "50",
            "6000": "5",
        }
        for price, tick in samples.items():
            self.assertEqual(krw_tick(Decimal(price)), Decimal(tick), price)
            self.assertTrue(on_tick(Decimal(price)))
        self.assertFalse(on_tick(Decimal("100400") + Decimal("50")))

    def test_usdt_ticks_follow_the_published_bands(self) -> None:
        samples = {
            "73879.53": "0.01",
            "10": "0.01",
            "2.475": "0.001",
            "1": "0.001",
            "0.1886": "0.0001",
            "0.06836": "0.00001",
            "0.001673": "0.000001",
            "0.0001689": "0.0000001",
            "0.00000549": "0.00000001",
        }
        for price, tick in samples.items():
            self.assertEqual(usdt_tick(Decimal(price)), Decimal(tick), price)
            self.assertTrue(on_tick(Decimal(price), "USDT"))
        self.assertFalse(on_tick(Decimal("73879.531"), "USDT"))


class CandleTests(unittest.TestCase):
    def test_close_is_one_interval_after_the_utc_open(self) -> None:
        page = [{
            "candle_date_time_utc": "2026-11-10T10:00:00",
            "candle_date_time_kst": "2026-11-10T19:00:00",
            "opening_price": "1",
            "high_price": "2",
            "low_price": "1",
            "trade_price": "2",
            "candle_acc_trade_volume": "3",
            "timestamp": 1,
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

    def test_the_next_page_uses_the_utc_open_as_the_cursor(self) -> None:
        page = [{
            "candle_date_time_utc": "2026-11-10T10:00:00",
            "candle_date_time_kst": "2026-11-10T19:00:00",
            "opening_price": "1", "high_price": "1", "low_price": "1", "trade_price": "1",
            "candle_acc_trade_volume": "1",
        }] * 200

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
        closed_candles(client, "KRW-BTC", 1, open_ms - 86_400_000, open_ms + 60_000, open_ms + 120_000)
        self.assertEqual(client.cursors, [None, "2026-11-10T10:00:00"])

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

        class Client:
            def public_get_blocking(self, path, params=None):
                del path, params
                return [row] * 200

        open_ms = _utc_ms("2026-11-10T10:00:00")
        with self.assertRaisesRegex(ValueError, "repeated cursor"):
            closed_candles(Client(), "KRW-BTC", 1, open_ms - 86_400_000, open_ms + 60_000, open_ms + 120_000)


class OrderTests(unittest.TestCase):
    def test_market_and_instrument_round_trip(self) -> None:
        instrument_id = instrument_id_from_market("KRW-BTC")
        self.assertEqual(str(instrument_id), "BTC-KRW.UPBIT")
        self.assertEqual(market_from_instrument_id(instrument_id), "KRW-BTC")
        usdt = instrument_id_from_market("USDT-BTC")
        self.assertEqual(str(usdt), "BTC-USDT.UPBIT")
        self.assertEqual(market_from_instrument_id(usdt), "USDT-BTC")

    def test_a_partial_cancel_stays_canceled(self) -> None:
        quantity, remaining, filled, price = order_quantities({
            "volume": "5", "remaining_volume": "2", "executed_volume": "3", "price": "1000",
            "side": "bid", "state": "cancel", "ord_type": "limit",
        })
        self.assertEqual((quantity, remaining, filled, price), (Decimal(5), Decimal(2), Decimal(3), "1000"))
        self.assertEqual(order_status("cancel", remaining, filled), OrderStatus.CANCELED)

    def test_a_market_buy_budget_is_not_a_limit_price(self) -> None:
        _quantity, _remaining, _filled, price = order_quantities({
            "ord_type": "price", "price": "5000", "executed_volume": "0", "remaining_volume": "0", "volume": None,
        })
        self.assertIsNone(price)

    def test_the_orders_paid_fee_is_split_across_its_trades_by_funds(self) -> None:
        """EP-557: shapes from the 2026-11-18 live order details; a trade carries no fee of its own."""
        buy = {"side": "bid", "ord_type": "limit", "state": "done", "paid_fee": "2.714", "trades_count": 1}
        one = [{"uuid": "t1", "price": "1357", "volume": "4", "funds": "5428", "side": "bid"}]
        self.assertEqual(trade_fees(buy, one), [Decimal("2.714")])
        two = [{"uuid": "t1", "price": "1357", "volume": "2", "funds": "2714"},
               {"uuid": "t2", "price": "1358", "volume": "2"}]  # no funds: price times volume
        fees = trade_fees({"paid_fee": "2.7150"}, two)
        self.assertEqual(sum(fees), Decimal("2.7150"))
        self.assertEqual(fees[0], Decimal("2.7150") * 2714 / 5430)
        self.assertEqual(trade_fees({"paid_fee": None}, one), [Decimal(0)])
        self.assertEqual(trade_fees({"paid_fee": "1"}, []), [])

    def test_a_short_trade_list_is_incomplete(self) -> None:
        with self.assertRaisesRegex(ValueError, "reported 2 trades"):
            trade_rows({"uuid": "u", "trades_count": 2, "trades": [{"uuid": "a"}]})


if __name__ == "__main__":
    unittest.main()
