"""Unit tests for Bitget public market-data parsing and subscriptions."""

from __future__ import annotations

import asyncio
import json
import unittest
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.bitget.constants import bitget_public_ws_url
from nautilus_trader.adapters.bitget.data import BitgetDataClient
from nautilus_trader.adapters.bitget.parsing import BitgetCandleTracker
from nautilus_trader.adapters.bitget.parsing import bar_from_bitget
from nautilus_trader.adapters.bitget.parsing import mark_price_from_bitget
from nautilus_trader.adapters.bitget.parsing import order_book_deltas_from_bitget
from nautilus_trader.adapters.bitget.parsing import order_book_depth10_from_bitget
from nautilus_trader.adapters.bitget.parsing import quote_tick_from_bitget
from nautilus_trader.adapters.bitget.parsing import trade_ticks_from_bitget
from nautilus_trader.adapters.bitget.websocket import BitgetPublicWebSocketClient
from nautilus_trader.adapters.bitget.websocket import BitgetSubscriptionError
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import MarkPriceUpdate
from nautilus_trader.model.data import OrderBookDepth10
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import RecordFlag
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


BTC = InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET")
ARG = {"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"}


class _Instrument:
    price_precision = 1
    size_precision = 3

    def make_price(self, value: Decimal) -> Price:
        return Price(Decimal(value), self.price_precision)

    def make_qty(self, value: Decimal) -> Quantity:
        return Quantity(Decimal(value), self.size_precision)


class _Log:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def error(self, message: str, *args: Any, **kwargs: Any) -> None:
        self.errors.append(message)


class _WebSocket:
    def __init__(self) -> None:
        self.subscribed: list[dict[str, str]] = []
        self.unsubscribed: list[dict[str, str]] = []

    async def subscribe(self, arg: dict[str, str]) -> None:
        self.subscribed.append(dict(arg))

    async def unsubscribe(self, arg: dict[str, str]) -> None:
        self.unsubscribed.append(dict(arg))


class _Socket:
    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self.handler: Any = None
        self.closed = False

    async def send_text(self, data: bytes, keys: Any = None) -> None:
        self.sent.append(data)
        text = data.decode()
        if text in {"ping", "pong"}:
            return
        message = json.loads(text)
        arg = message["args"][0]
        self.handler(json.dumps({"event": message["op"], "arg": arg}).encode())

    def is_active(self) -> bool:
        return not self.closed

    def is_disconnecting(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return self.closed

    async def disconnect(self) -> None:
        self.closed = True


class BitgetParsingTests(unittest.TestCase):
    def test_quote_aligns_integer_and_decimal_prices(self) -> None:
        tick = quote_tick_from_bitget(
            ARG,
            {"bid1Price": "80735.9", "bid1Size": "1.5", "ask1Price": "80736", "ask1Size": "2"},
            ts_init=7,
            ts_ms=1_700_000_000_000,
        )

        self.assertIsInstance(tick, QuoteTick)
        self.assertEqual(tick.instrument_id, BTC)
        self.assertEqual(tick.bid_price.precision, tick.ask_price.precision)
        self.assertEqual(str(tick.ask_price), "80736.0")
        self.assertEqual(tick.ts_event, 1_700_000_000_000_000_000)

    def test_futures_ticker_mark_price_is_parsed_and_spot_is_ignored(self) -> None:
        mark = mark_price_from_bitget(
            ARG,
            {"markPrice": "75310.5", "bid1Price": "75310"},
            ts_init=9,
        )
        missing = mark_price_from_bitget(ARG, {"bid1Price": "75310"}, ts_init=9)
        spot = mark_price_from_bitget(
            {"instType": "spot", "topic": "ticker", "symbol": "BTCUSDT"},
            {"markPrice": "75310.5"},
            ts_init=9,
        )

        self.assertIsInstance(mark, MarkPriceUpdate)
        self.assertEqual(mark.instrument_id, BTC)
        self.assertEqual(str(mark.value), "75310.5")
        self.assertEqual(mark.ts_event, 9)
        self.assertIsNone(missing)
        self.assertIsNone(spot)

    def test_trade_side_is_the_taker_side(self) -> None:
        ticks = trade_ticks_from_bitget(
            {**ARG, "topic": "publicTrade"},
            [{"i": "9", "p": "100.5", "v": "1.25", "S": "sell", "T": "1700000000000"}],
            ts_init=7,
        )

        self.assertEqual(len(ticks), 1)
        self.assertEqual(ticks[0].aggressor_side, AggressorSide.SELLER)
        self.assertEqual(str(ticks[0].trade_id), "9")

    def test_order_book_snapshot_clears_then_adds_levels(self) -> None:
        arg = {**ARG, "topic": "books5"}
        payload = {
            "a": [["101.0", "2"], ["102", "3"]],
            "b": [["100.0", "1"]],
            "seq": 1304314508780744705,
            "ts": "1700000000000",
        }
        deltas = order_book_deltas_from_bitget(arg, payload, ts_init=7)

        self.assertEqual(deltas.deltas[0].action, BookAction.CLEAR)
        self.assertEqual(deltas.deltas[0].flags, RecordFlag.F_SNAPSHOT)
        self.assertEqual(deltas.deltas[-1].flags, RecordFlag.F_SNAPSHOT | RecordFlag.F_LAST)
        self.assertEqual(deltas.deltas[1].order.side, OrderSide.BUY)
        self.assertEqual(str(deltas.deltas[2].order.price), "101.0")
        self.assertEqual(deltas.deltas[0].sequence, 1304314508780744705)

    def test_depth10_pads_to_ten_levels(self) -> None:
        depth = order_book_depth10_from_bitget(
            {**ARG, "topic": "books5"},
            {"a": [["101.0", "2"]], "b": [["100.0", "1"]], "seq": 5, "ts": "1700000000000"},
            ts_init=7,
        )

        self.assertIsInstance(depth, OrderBookDepth10)
        self.assertEqual(len(depth.bids), 10)
        self.assertEqual(len(depth.asks), 10)
        self.assertEqual(str(depth.bids[0].price), "100.0")

    def test_closed_candle_is_stamped_on_the_close(self) -> None:
        bar_type = BarType.from_str("BTCUSDT-USDT-FUTURES.BITGET-1-MINUTE-LAST-EXTERNAL")
        bar = bar_from_bitget(
            bar_type,
            {
                "start": "1700000000000",
                "open": "1.0",
                "high": "2",
                "low": "1",
                "close": "2",
                "volume": "3",
            },
            ts_init=7,
            instrument=_Instrument(),  # type: ignore[arg-type]
        )

        self.assertIsInstance(bar, Bar)
        self.assertEqual(bar.open.precision, 1)
        self.assertEqual(str(bar.volume), "3.000")
        self.assertEqual(bar.ts_event, 1_700_000_060_000_000_000)

    def test_tracker_emits_the_previous_candle_when_the_window_advances(self) -> None:
        tracker = BitgetCandleTracker()
        first = {"start": "1000", "close": "1"}
        same = {"start": "1000", "close": "2"}
        second = {"start": "61000", "close": "3"}

        self.assertEqual(tracker.push("BTC", "1m", first), [])
        self.assertEqual(tracker.push("BTC", "1m", same), [])
        self.assertEqual(tracker.push("BTC", "1m", second), [same])
        self.assertEqual(tracker.push("BTC", "1m", {"start": "121000", "close": "4"}), [second])

    def test_history_snapshot_does_not_publish_the_backlog(self) -> None:
        tracker = BitgetCandleTracker()
        history = [
            {"start": "1000", "close": "1"},
            {"start": "61000", "close": "2"},
            {"start": "121000", "close": "3"},
        ]

        self.assertEqual(tracker.observe("BTC", "1m", history, history=True), [])
        self.assertEqual(
            tracker.push("BTC", "1m", {"start": "181000", "close": "4"}),
            [{"start": "121000", "close": "3"}],
        )

    def test_selects_live_and_demo_websocket_urls(self) -> None:
        self.assertEqual(bitget_public_ws_url(demo=False), "wss://ws.bitget.com/v3/ws/public")
        self.assertIn("wspap.bitget.com", bitget_public_ws_url(demo=True))
        self.assertEqual(
            bitget_public_ws_url(demo=True, override="wss://example.test/ws"),
            "wss://example.test/ws",
        )


class BitgetPublicWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_subscribe_waits_for_the_matching_ack_and_sends_text_pings(self) -> None:
        from nautilus_trader.adapters.bitget import websocket as bitget_ws

        recorded: dict[str, Any] = {}
        socket = _Socket()

        class _RecordingConfig:
            def __init__(self, *_args: Any, **kwargs: Any) -> None:
                recorded.update(kwargs)

        async def connector(**kwargs: Any) -> _Socket:
            socket.handler = kwargs["handler"]
            return socket

        original = bitget_ws.WebSocketConfig
        bitget_ws.WebSocketConfig = _RecordingConfig  # type: ignore[misc, assignment]
        try:
            client = BitgetPublicWebSocketClient(
                loop=asyncio_loop(),
                url="wss://example.test/ws",
                handler=lambda _message: None,
                connector=connector,
                proxy_url="http://proxy.example:8080",
            )
            await client.connect()
        finally:
            bitget_ws.WebSocketConfig = original
        await client.subscribe({"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"})

        sent = json.loads(socket.sent[0])
        self.assertEqual(sent["op"], "subscribe")
        self.assertEqual(sent["args"][0]["topic"], "ticker")
        self.assertEqual(recorded["proxy_url"], "http://proxy.example:8080")
        self.assertEqual(recorded["heartbeat_msg"], "ping")
        await client.subscribe({"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"})
        self.assertEqual(len(socket.sent), 1)
        socket.handler(b"ping")
        for _ in range(3):
            await asyncio.sleep(0)
        self.assertEqual(socket.sent[-1], b"pong")
        await client.disconnect()

    async def test_a_rejected_subscribe_is_not_kept(self) -> None:
        socket = _Socket()

        async def send_text(data: bytes, keys: Any = None) -> None:
            socket.sent.append(data)
            message = json.loads(data)
            socket.handler(
                json.dumps(
                    {
                        "event": "error",
                        "arg": message["args"][0],
                        "code": "30001",
                        "msg": "no",
                    },
                ).encode(),
            )

        socket.send_text = send_text  # type: ignore[method-assign]

        async def connector(**kwargs: Any) -> _Socket:
            socket.handler = kwargs["handler"]
            return socket

        client = BitgetPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=lambda _message: None,
            connector=connector,
        )
        await client.connect()
        with self.assertRaises(BitgetSubscriptionError):
            await client.subscribe({"instType": "spot", "topic": "ticker", "symbol": "BTCUSDT"})

        self.assertEqual(client._subscriptions, {})
        await client.disconnect()


class BitgetDataClientStreamingTests(unittest.IsolatedAsyncioTestCase):
    def client(self) -> tuple[BitgetDataClient, _WebSocket, list[Any]]:
        published: list[Any] = []
        data_client = BitgetDataClient.__new__(BitgetDataClient)
        log = _Log()
        data_client._stream_error = log.error  # type: ignore[method-assign]
        data_client._errors = log  # type: ignore[attr-defined]
        data_client._timestamp_ns = lambda: 42  # type: ignore[method-assign]
        data_client._instrument_finder = lambda _instrument_id: None  # type: ignore[method-assign]
        data_client._bar_types = {}
        data_client._book_modes = {}
        data_client._candles = BitgetCandleTracker()
        socket = _WebSocket()
        data_client._ws_client = socket  # type: ignore[attr-defined]
        data_client._publish = published.append  # type: ignore[method-assign]
        return data_client, socket, published

    async def test_quote_trade_bar_and_book_subscriptions_use_public_topics(self) -> None:
        data_client, socket, _published = self.client()
        quote = type("Command", (), {"instrument_id": BTC})()
        bar_type = BarType.from_str("BTCUSDT-USDT-FUTURES.BITGET-1-MINUTE-LAST-EXTERNAL")
        bars = type("Command", (), {"bar_type": bar_type})()

        await data_client._subscribe_quote_ticks(quote)  # type: ignore[arg-type]
        await data_client._subscribe_trade_ticks(quote)  # type: ignore[arg-type]
        await data_client._subscribe_bars(bars)  # type: ignore[arg-type]
        await data_client._subscribe_order_book_deltas(  # type: ignore[arg-type]
            type("Command", (), {"instrument_id": BTC, "book_type": BookType.L2_MBP})(),
        )
        await data_client._subscribe_order_book_depth(  # type: ignore[arg-type]
            type("Command", (), {"instrument_id": BTC, "book_type": BookType.L2_MBP})(),
        )

        self.assertEqual(
            socket.subscribed,
            [
                {"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"},
                {"instType": "usdt-futures", "topic": "publicTrade", "symbol": "BTCUSDT"},
                {
                    "instType": "usdt-futures",
                    "topic": "kline",
                    "symbol": "BTCUSDT",
                    "interval": "1m",
                },
                {"instType": "usdt-futures", "topic": "books5", "symbol": "BTCUSDT"},
            ],
        )

    async def test_margin_and_non_last_bars_are_not_subscribed(self) -> None:
        data_client, socket, _published = self.client()
        margin = InstrumentId.from_str("BTCUSDT-MARGIN.BITGET")
        await data_client._subscribe_quote_ticks(  # type: ignore[arg-type]
            type("Command", (), {"instrument_id": margin})(),
        )
        bar_type = BarType.from_str("BTCUSDT-USDT-FUTURES.BITGET-1-MINUTE-MID-EXTERNAL")
        await data_client._subscribe_bars(  # type: ignore[arg-type]
            type("Command", (), {"bar_type": bar_type})(),
        )

        self.assertEqual(socket.subscribed, [])
        self.assertEqual(len(data_client._errors.errors), 2)  # type: ignore[attr-defined]

    async def test_mark_price_shares_the_ticker_and_survives_a_quote_unsubscribe(self) -> None:
        data_client, socket, published = self.client()
        command = type("Command", (), {"instrument_id": BTC})()

        await data_client._subscribe_quote_ticks(command)  # type: ignore[arg-type]
        await data_client._subscribe_mark_prices(command)  # type: ignore[arg-type]
        data_client._handle_ws_message(
            {
                "arg": ARG,
                "ts": 1_700_000_000_000,
                "data": [
                    {
                        "bid1Price": "100.0",
                        "bid1Size": "1",
                        "ask1Price": "101.0",
                        "ask1Size": "2",
                        "markPrice": "100.5",
                    },
                ],
            },
        )
        await data_client._unsubscribe_quote_ticks(command)  # type: ignore[arg-type]

        self.assertEqual(
            socket.subscribed,
            [{"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"}],
        )
        self.assertEqual(socket.unsubscribed, [])
        self.assertIsInstance(published[0], QuoteTick)
        self.assertIsInstance(published[1], MarkPriceUpdate)
        self.assertEqual(str(published[1].value), "100.5")

        await data_client._unsubscribe_mark_prices(command)  # type: ignore[arg-type]
        self.assertEqual(
            socket.unsubscribed,
            [{"instType": "usdt-futures", "topic": "ticker", "symbol": "BTCUSDT"}],
        )

    async def test_messages_publish_quotes_trades_books_and_only_closed_bars(self) -> None:
        data_client, _socket, published = self.client()
        bar_type = BarType.from_str("BTCUSDT-USDT-FUTURES.BITGET-1-MINUTE-LAST-EXTERNAL")
        data_client._bar_types[(BTC, "1m")] = [bar_type]
        data_client._book_modes[BTC] = {"deltas", "depth"}
        kline = {
            "instType": "usdt-futures",
            "topic": "kline",
            "symbol": "BTCUSDT",
            "interval": "1m",
        }

        data_client._handle_ws_message(
            {
                "arg": ARG,
                "action": "snapshot",
                "ts": 1_700_000_000_000,
                "data": [
                    {"bid1Price": "100.0", "bid1Size": "1", "ask1Price": "101.0", "ask1Size": "2"},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "arg": {**ARG, "topic": "publicTrade"},
                "data": [{"i": "9", "p": "100.5", "v": "1", "S": "buy", "T": "1700000000000"}],
            },
        )
        data_client._handle_ws_message(
            {
                "arg": kline,
                "data": [
                    {
                        "start": "1700000000000",
                        "open": "1",
                        "high": "2",
                        "low": "1",
                        "close": "2",
                        "volume": "3",
                    },
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "arg": {**ARG, "topic": "books5"},
                "action": "update",
                "data": [
                    {"a": [["101", "1"]], "b": [["100", "1"]], "seq": 1, "ts": "1700000000000"},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "arg": {**ARG, "topic": "books5"},
                "action": "snapshot",
                "data": [
                    {"a": [["101", "1"]], "b": [["100", "1"]], "seq": 2, "ts": "1700000000000"},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "arg": kline,
                "data": [
                    {
                        "start": "1700000060000",
                        "open": "2",
                        "high": "3",
                        "low": "2",
                        "close": "3",
                        "volume": "4",
                    },
                ],
            },
        )

        self.assertIsInstance(published[0], QuoteTick)
        self.assertEqual(published[1].aggressor_side, AggressorSide.BUYER)
        self.assertEqual(published[2].deltas[0].action, BookAction.CLEAR)
        self.assertIsInstance(published[3], OrderBookDepth10)
        self.assertIsInstance(published[4], Bar)
        self.assertEqual(published[4].ts_event, 1_700_000_060_000_000_000)
        self.assertEqual(len(published), 5)


def asyncio_loop() -> Any:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.new_event_loop()
