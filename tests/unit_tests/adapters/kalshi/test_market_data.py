"""Unit tests for the Kalshi book, quote and trade conversion and the WebSocket transport."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import asyncio
import json
import unittest
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.kalshi.http import KalshiSigner
from nautilus_trader.adapters.kalshi.parsing import KalshiBook
from nautilus_trader.adapters.kalshi.parsing import best_bid_ask
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.adapters.kalshi.parsing import quote_from_kalshi_ticker
from nautilus_trader.adapters.kalshi.parsing import timestamp_ns
from nautilus_trader.adapters.kalshi.parsing import trade_from_kalshi
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.adapters.kalshi.websocket import KalshiWebSocketClient
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import InstrumentId

from tests.unit_tests.adapters.kalshi.test_http import PEM


MARKET = {"ticker": "KXBTCPERP1", "tick_size": "0.0001", "contract_size": "0.000100", "fractional_trading_enabled": False}


def instrument():
    return instrument_from_kalshi_market(MARKET, 0)


class ConversionTest(unittest.TestCase):
    def test_touch_is_the_best_level_not_the_first_listed(self) -> None:
        book = {"bids": [["7.00", "1"], ["7.70", "2"]], "asks": [["7.90", "1"], ["7.72", "2"]]}
        self.assertEqual(best_bid_ask(book), (Decimal("7.70"), Decimal("7.72")))
        self.assertEqual(best_bid_ask({}), (None, None))

    def test_timestamp_keeps_sub_second_digits(self) -> None:
        self.assertEqual(timestamp_ns("1970-01-01T00:00:01.5Z"), 1_500_000_000)
        self.assertEqual(timestamp_ns("1970-01-01T00:00:01.000000001Z"), 1_000_000_001)
        self.assertEqual(timestamp_ns(None), 0)

    def test_book_turns_size_changes_into_resulting_sizes_in_coin_prices(self) -> None:
        book = KalshiBook(instrument())
        snapshot = book.snapshot([["7.7000", "2.00"]], [["7.7100", "1.00"]], 1, 5, 6)
        self.assertEqual([delta.action for delta in snapshot.deltas], [BookAction.CLEAR, BookAction.ADD, BookAction.ADD])
        self.assertEqual(snapshot.deltas[1].order.price.as_decimal(), Decimal(77000))
        added = book.apply("bid", "7.6900", "3.00", 2, 5, 6).deltas[0]
        self.assertEqual((added.action, added.order.side, added.order.size.as_decimal()), (BookAction.ADD, OrderSide.BUY, Decimal(3)))
        updated = book.apply("bid", "7.7000", "-1.00", 3, 5, 6).deltas[0]
        self.assertEqual((updated.action, updated.order.size.as_decimal()), (BookAction.UPDATE, Decimal(1)))
        deleted = book.apply("bid", "7.7000", "-1.00", 4, 5, 6).deltas[0]
        self.assertEqual(deleted.action, BookAction.DELETE)

    def test_quote_waits_for_both_sides(self) -> None:
        self.assertIsNone(quote_from_kalshi_ticker(instrument(), {"bid": "7.7", "ask": ""}, 1, 2))
        quote = quote_from_kalshi_ticker(instrument(), {"bid": "7.7000", "ask": "7.7100", "bid_size_fp": "2.00", "ask_size_fp": "1.00"}, 1, 2)
        self.assertEqual((quote.bid_price.as_decimal(), quote.ask_price.as_decimal(), quote.bid_size.as_decimal()), (Decimal(77000), Decimal(77100), Decimal(2)))

    def test_trade_aggressor_is_the_taker_side(self) -> None:
        trade = trade_from_kalshi(instrument(), {"trade_id": "t", "price": "7.7000", "count": "1.00", "taker_side": "ask", "ts_ms": 3}, 4)
        self.assertEqual((trade.aggressor_side, trade.ts_event), (AggressorSide.SELLER, 3_000_000))


class _SlowListHttp:
    def __init__(self) -> None:
        self.timeout = None

    async def request(self, method, path, params=None, timeout_secs=None):
        self.timeout = timeout_secs
        return {"markets": [{**MARKET, "asset_class": "Crypto"}, {**MARKET, "ticker": "KXAAPLPERP1", "asset_class": "Equities"}]}


class ProviderTest(unittest.IsolatedAsyncioTestCase):
    async def test_loads_only_crypto_with_a_timeout_long_enough_for_the_unfiltered_list(self) -> None:
        http = _SlowListHttp()
        provider = KalshiInstrumentProvider(http)  # type: ignore[arg-type]
        await provider.load_all_async()
        self.assertEqual([instrument.raw_symbol.value for instrument in provider.get_all().values()], ["KXBTCPERP1"])
        self.assertGreater(http.timeout, 20)

    async def test_an_instrument_missing_from_the_list_fails_the_load(self) -> None:
        provider = KalshiInstrumentProvider(_SlowListHttp())  # type: ignore[arg-type]
        with self.assertRaisesRegex(RuntimeError, "ETH-USD-PERP.KALSHI"):
            await provider.load_ids_async([InstrumentId.from_str("ETH-USD-PERP.KALSHI")])


class _Socket:
    def __init__(self) -> None:
        self.sent: list[dict[str, Any]] = []
        self.active = True

    def is_active(self) -> bool:
        return self.active

    async def send_text(self, data: bytes) -> None:
        self.sent.append(json.loads(data))

    async def disconnect(self) -> None:
        self.active = False


class TransportTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.sockets: list[_Socket] = []
        self.configs: list[Any] = []
        self.reconnects = 0

        async def connector(loop_, config, handler):
            self.configs.append(config)
            self.handler = handler
            self.sockets.append(_Socket())
            return self.sockets[-1]

        def reconnected() -> None:
            self.reconnects += 1

        self.messages: list[dict[str, Any]] = []
        self.client = KalshiWebSocketClient(asyncio.get_running_loop(), "wss://host/trade-api/ws/v2/margin", KalshiSigner("key", PEM),
                                            self.messages.append, on_reconnect=reconnected, connector=connector)

    async def asyncTearDown(self) -> None:
        await self.client.disconnect()

    async def test_a_dropped_connection_is_opened_again_and_every_channel_restored(self) -> None:
        await self.client.subscribe("user_orders")
        await self.client.subscribe("fill")
        await self.client.connect()
        self.assertEqual([message["params"]["channels"] for message in self.sockets[0].sent], [["user_orders"], ["fill"]])
        self.sockets[0].active = False
        await asyncio.sleep(1.2)
        self.assertEqual(len(self.sockets), 2)
        self.assertEqual([message["params"]["channels"] for message in self.sockets[1].sent], [["user_orders"], ["fill"]])
        self.assertEqual(self.reconnects, 1)

    async def test_snapshot_request_uses_the_channels_subscription_id(self) -> None:
        await self.client.subscribe("orderbook_delta", "KXBTCPERP1")
        await self.client.connect()
        self.handler(json.dumps({"type": "subscribed", "id": 1, "msg": {"channel": "orderbook_delta", "sid": 7}}).encode())
        await self.client.request_snapshot("KXBTCPERP1")
        self.assertEqual(self.sockets[0].sent[-1]["params"], {"sids": [7], "market_tickers": ["KXBTCPERP1"], "action": "get_snapshot"})

    async def test_control_frames_stay_in_the_transport(self) -> None:
        await self.client.connect()
        self.handler(json.dumps({"type": "subscribed", "msg": {"channel": "fill", "sid": 1}}).encode())
        self.handler(b"not json")
        self.handler(json.dumps({"type": "fill", "msg": {}}).encode())
        self.assertEqual([message["type"] for message in self.messages], ["fill"])
