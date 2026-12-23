"""Unit tests for Gate.io public market-data parsing and subscriptions."""

from __future__ import annotations

import asyncio
import json
import unittest
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.gateio.constants import gateio_futures_ws_url
from nautilus_trader.adapters.gateio.data import GateioDataClient
from nautilus_trader.adapters.gateio.parsing import GateioCandleTracker
from nautilus_trader.adapters.gateio.parsing import bar_from_gateio
from nautilus_trader.adapters.gateio.parsing import mark_price_from_gateio
from nautilus_trader.adapters.gateio.parsing import order_book_deltas_from_gateio
from nautilus_trader.adapters.gateio.parsing import order_book_depth10_from_gateio
from nautilus_trader.adapters.gateio.parsing import quote_tick_from_gateio
from nautilus_trader.adapters.gateio.parsing import trade_ticks_from_gateio
from nautilus_trader.adapters.gateio.websocket import GateioPublicWebSocketClient
from nautilus_trader.adapters.gateio.websocket import GateioSubscriptionError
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


BTC = InstrumentId.from_str("BTC_USDT-PERP.GATEIO")


class _Instrument:
    price_precision = 1
    size_precision = 0

    def make_price(self, value: Decimal) -> Price:
        return Price(Decimal(value), self.price_precision)

    def make_qty(self, value: Decimal) -> Quantity:
        return Quantity(Decimal(value), self.size_precision)


class _Log:
    def __init__(self) -> None:
        self.errors: list[str] = []

    def error(self, message: str, *args: Any, **kwargs: Any) -> None:
        self.errors.append(message)

    def info(self, message: str, *args: Any, **kwargs: Any) -> None:
        return None

    def warning(self, message: str, *args: Any, **kwargs: Any) -> None:
        return None


class _WebSocket:
    def __init__(self) -> None:
        self.subscribed: list[tuple[str, list[str]]] = []
        self.unsubscribed: list[tuple[str, list[str]]] = []

    async def subscribe(self, channel: str, payload: list[str]) -> None:
        self.subscribed.append((channel, list(payload)))

    async def unsubscribe(self, channel: str, payload: list[str]) -> None:
        self.unsubscribed.append((channel, list(payload)))


class _Socket:
    def __init__(self) -> None:
        self.sent: list[bytes] = []
        self.handler: Any = None
        self.closed = False

    async def send_text(self, data: bytes, keys: Any = None) -> None:
        self.sent.append(data)
        message = json.loads(data)
        if message["channel"] == "futures.ping":
            return
        ack = {
            "channel": message["channel"],
            "event": message["event"],
            "payload": message["payload"],
            "result": {"status": "success"},
            "error": None,
        }
        self.handler(json.dumps(ack).encode())

    def is_active(self) -> bool:
        return not self.closed

    def is_disconnecting(self) -> bool:
        return False

    def is_closed(self) -> bool:
        return self.closed

    async def disconnect(self) -> None:
        self.closed = True


class GateioParsingTests(unittest.TestCase):
    def test_quote_aligns_integer_and_decimal_prices(self) -> None:
        tick = quote_tick_from_gateio(
            {"t": 1_792_824_631_799, "s": "BTC_USDT", "b": "80735.9", "B": "58129", "a": "80736", "A": "16586"},
            ts_init=7,
        )

        self.assertIsInstance(tick, QuoteTick)
        self.assertEqual(tick.instrument_id, BTC)
        self.assertEqual(tick.bid_price.precision, tick.ask_price.precision)
        self.assertEqual(str(tick.bid_price), "80735.9")
        self.assertEqual(str(tick.ask_price), "80736.0")
        self.assertEqual(str(tick.bid_size), "58129")
        self.assertEqual(tick.ts_event, 1_792_824_631_799_000_000)

    def test_quote_uses_instrument_precision(self) -> None:
        tick = quote_tick_from_gateio(
            {"t": 1_700_000_000_000, "s": "btc_usdt", "b": "100", "B": 2, "a": "101", "A": 3},
            ts_init=7,
            instrument=_Instrument(),  # type: ignore[arg-type]
        )

        self.assertEqual(tick.bid_price.precision, 1)
        self.assertEqual(str(tick.bid_price), "100.0")
        self.assertEqual(tick.bid_size.precision, 0)

    def test_ticker_row_is_the_exchange_mark(self) -> None:
        update = mark_price_from_gateio(
            {"contract": "BTC_USDT", "last": "75300", "mark_price": "75310.5"},
            ts_init=9,
            instrument=_Instrument(),  # type: ignore[arg-type]
        )

        self.assertIsInstance(update, MarkPriceUpdate)
        self.assertEqual(update.instrument_id, BTC)
        self.assertEqual(str(update.value), "75310.5")
        self.assertEqual(update.ts_event, 9)
        self.assertIsNone(mark_price_from_gateio({"contract": "BTC_USDT", "mark_price": "0"}, ts_init=9))
        self.assertIsNone(mark_price_from_gateio({"contract": "BTC_USDT"}, ts_init=9))

    def test_trade_size_sign_is_the_taker_side(self) -> None:
        ticks = trade_ticks_from_gateio(
            [
                {
                    "id": 859496257,
                    "size": "-2585",
                    "create_time": 1_792_824_649,
                    "create_time_ms": 1_792_824_649_552,
                    "price": "80738.9",
                    "contract": "BTC_USDT",
                },
                {
                    "id": 2,
                    "size": "0",
                    "create_time_ms": 1_792_824_649_552,
                    "price": "1",
                    "contract": "BTC_USDT",
                },
            ],
            ts_init=7,
        )

        self.assertEqual(len(ticks), 1)
        self.assertEqual(ticks[0].aggressor_side, AggressorSide.SELLER)
        self.assertEqual(str(ticks[0].size), "2585")
        self.assertEqual(str(ticks[0].trade_id), "859496257")
        self.assertEqual(ticks[0].ts_event, 1_792_824_649_552_000_000)

    def test_order_book_snapshot_clears_then_adds_string_levels(self) -> None:
        deltas = order_book_deltas_from_gateio(
            {
                "t": 1_792_824_631_363,
                "id": 128848826237,
                "contract": "BTC_USDT",
                "asks": [{"p": "80736", "s": "18440"}, {"p": "80737", "s": "0"}],
                "bids": [{"p": "80735.9", "s": "58129"}],
            },
            ts_init=7,
            instrument=_Instrument(),  # type: ignore[arg-type]
        )

        self.assertEqual(
            [delta.action for delta in deltas.deltas],
            [BookAction.CLEAR, BookAction.ADD, BookAction.ADD],
        )
        self.assertEqual(deltas.deltas[0].flags, RecordFlag.F_SNAPSHOT)
        self.assertEqual(deltas.deltas[-1].flags, RecordFlag.F_SNAPSHOT | RecordFlag.F_LAST)
        self.assertEqual(deltas.deltas[1].order.side, OrderSide.BUY)
        self.assertEqual(str(deltas.deltas[1].order.price), "80735.9")
        self.assertEqual(str(deltas.deltas[2].order.price), "80736.0")
        self.assertEqual(deltas.deltas[0].sequence, 128848826237)

    def test_depth10_pads_the_short_side(self) -> None:
        depth = order_book_depth10_from_gateio(
            {
                "t": 1_700_000_000_000,
                "id": 5,
                "contract": "BTC_USDT",
                "bids": [{"p": "100.0", "s": "1"}],
                "asks": [{"p": "101.0", "s": "2"}, {"p": "102.0", "s": "3"}],
            },
            ts_init=7,
        )

        self.assertIsInstance(depth, OrderBookDepth10)
        self.assertEqual(str(depth.bids[0].price), "100.0")
        self.assertEqual(str(depth.asks[1].price), "102.0")
        self.assertEqual(depth.sequence, 5)

    def test_closed_candle_is_stamped_on_the_close(self) -> None:
        bar_type = BarType.from_str("BTC_USDT-PERP.GATEIO-1-MINUTE-LAST-EXTERNAL")
        bar = bar_from_gateio(
            bar_type,
            {"t": 1_792_824_600, "o": "80733.4", "h": "80739.3", "l": "80733.3", "c": "80739.3", "v": "17539"},
            ts_init=7,
            instrument=_Instrument(),  # type: ignore[arg-type]
        )

        self.assertIsInstance(bar, Bar)
        self.assertEqual(str(bar.open), "80733.4")
        self.assertEqual(bar.open.precision, 1)
        self.assertEqual(str(bar.volume), "17539")
        self.assertEqual(bar.ts_event, 1_792_824_660_000_000_000)
        self.assertEqual(bar.ts_init, 7)

    def test_tracker_emits_a_candle_once_when_it_closes(self) -> None:
        tracker = GateioCandleTracker()
        forming = {"t": 100, "w": False, "c": "1"}
        closed = {"t": 100, "w": True, "c": "2"}
        nxt = {"t": 160, "w": False, "c": "3"}

        self.assertEqual(tracker.push("BTC", "1m", [forming]), [])
        self.assertEqual(tracker.push("BTC", "1m", [closed]), [closed])
        self.assertEqual(tracker.push("BTC", "1m", [closed]), [])
        self.assertEqual(tracker.push("BTC", "1m", [nxt]), [])

    def test_tracker_emits_the_previous_candle_when_its_close_flag_never_arrives(self) -> None:
        tracker = GateioCandleTracker()
        first = {"t": 100, "c": "1"}
        second = {"t": 160, "c": "2"}

        self.assertEqual(tracker.push("BTC", "1m", [first]), [])
        self.assertEqual(tracker.push("BTC", "1m", [second]), [first])

    def test_selects_live_and_testnet_websocket_urls(self) -> None:
        self.assertEqual(gateio_futures_ws_url(demo=False), "wss://fx-ws.gateio.ws/v4/ws/usdt")
        self.assertIn("testnet", gateio_futures_ws_url(demo=True))
        self.assertEqual(gateio_futures_ws_url(demo=True, override="wss://example.test/ws"), "wss://example.test/ws")


class GateioPublicWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_subscribe_waits_for_the_matching_ack(self) -> None:
        socket = _Socket()

        async def connector(**kwargs: Any) -> _Socket:
            socket.handler = kwargs["handler"]
            return socket

        received: list[dict[str, Any]] = []
        client = GateioPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=received.append,
            connector=connector,
            clock=lambda: 100,
        )
        await client.connect()
        await client.subscribe("futures.book_ticker", ["BTC_USDT"])

        sent = json.loads(socket.sent[0])
        self.assertEqual(sent["event"], "subscribe")
        self.assertEqual(sent["payload"], ["BTC_USDT"])
        self.assertEqual(sent["time"], 100)
        await client.subscribe("futures.book_ticker", ["BTC_USDT"])
        self.assertEqual(len(socket.sent), 1)
        await client.disconnect()

    async def test_connect_passes_the_configured_proxy(self) -> None:
        from nautilus_trader.adapters.gateio import websocket as gateio_ws

        recorded: dict[str, Any] = {}

        class _RecordingConfig:
            def __init__(self, *_args: Any, **kwargs: Any) -> None:
                recorded.update(kwargs)

        async def connector(**kwargs: Any) -> _Socket:
            socket = _Socket()
            socket.handler = kwargs["handler"]
            return socket

        original = gateio_ws.WebSocketConfig
        gateio_ws.WebSocketConfig = _RecordingConfig  # type: ignore[misc, assignment]
        try:
            client = GateioPublicWebSocketClient(
                loop=asyncio_loop(),
                url="wss://example.test/ws",
                handler=lambda _message: None,
                connector=connector,
                proxy_url="http://proxy.example:8080",
            )
            await client.connect()
        finally:
            gateio_ws.WebSocketConfig = original
        self.assertEqual(recorded["proxy_url"], "http://proxy.example:8080")
        await client.disconnect()

    async def test_update_is_delivered_and_a_rejected_subscribe_is_not_kept(self) -> None:
        socket = _Socket()

        async def send_text(data: bytes, keys: Any = None) -> None:
            socket.sent.append(data)
            message = json.loads(data)
            socket.handler(
                json.dumps(
                    {
                        "channel": message["channel"],
                        "event": "update",
                        "result": {"s": "BTC_USDT"},
                    },
                ).encode(),
            )
            socket.handler(
                json.dumps(
                    {
                        "channel": message["channel"],
                        "event": message["event"],
                        "payload": message["payload"],
                        "result": {"status": "fail"},
                        "error": {"code": 2, "message": "no"},
                    },
                ).encode(),
            )

        socket.send_text = send_text  # type: ignore[method-assign]

        async def connector(**kwargs: Any) -> _Socket:
            socket.handler = kwargs["handler"]
            return socket

        received: list[dict[str, Any]] = []
        client = GateioPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=received.append,
            connector=connector,
            clock=lambda: 100,
        )
        await client.connect()
        with self.assertRaises(GateioSubscriptionError):
            await client.subscribe("futures.trades", ["BTC_USDT"])

        self.assertEqual(received[0]["channel"], "futures.trades")
        self.assertEqual(client._subscriptions, {})
        await client.disconnect()

    async def test_a_quiet_stream_resubscribes_and_then_reconnects(self) -> None:
        sockets: list[_Socket] = []

        async def connector(**kwargs: Any) -> _Socket:
            socket = _Socket()
            socket.handler = kwargs["handler"]
            sockets.append(socket)
            return socket

        client = GateioPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=lambda _message: None,
            connector=connector,
            heartbeat_secs=30,
            silence_seconds=0.02,
            clock=lambda: 100,
        )
        await client.connect()
        await client.subscribe("futures.book_ticker", ["BTC_USDT"])
        for _ in range(50):
            if len(sockets) >= 2:
                break
            await asyncio.sleep(0.02)

        self.assertGreaterEqual(len(sockets), 2)
        subscribed = [
            json.loads(raw)["event"]
            for socket in sockets
            for raw in socket.sent
            if json.loads(raw).get("event") == "subscribe"
        ]
        self.assertGreaterEqual(len(subscribed), 2)
        await client.disconnect()

    async def test_server_ping_is_answered_and_a_missing_pong_reconnects(self) -> None:
        sockets: list[_Socket] = []

        async def connector(**kwargs: Any) -> _Socket:
            socket = _Socket()
            socket.handler = kwargs["handler"]
            sockets.append(socket)
            return socket

        client = GateioPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=lambda _message: None,
            connector=connector,
            heartbeat_secs=30,
            silence_seconds=30,
            clock=lambda: 100,
        )
        await client.connect()
        sockets[0].handler(json.dumps({"time": 5, "channel": "futures.ping"}).encode())
        await asyncio.sleep(0)
        self.assertEqual(json.loads(sockets[0].sent[-1])["channel"], "futures.pong")
        self.assertEqual(json.loads(sockets[0].sent[-1])["time"], 5)

        dead = GateioPublicWebSocketClient(
            loop=asyncio_loop(),
            url="wss://example.test/ws",
            handler=lambda _message: None,
            connector=connector,
            heartbeat_secs=15,
            ping_interval_secs=0.05,
            subscription_timeout_secs=0.05,
            silence_seconds=30,
            clock=lambda: 100,
        )
        await dead.connect()
        started = len(sockets)
        for _ in range(40):
            if len(sockets) > started:
                break
            await asyncio.sleep(0.02)
        self.assertGreater(len(sockets), started)
        await client.disconnect()
        await dead.disconnect()


class GateioDataClientStreamingTests(unittest.IsolatedAsyncioTestCase):
    def client(self) -> tuple[GateioDataClient, _WebSocket, list[Any]]:
        published: list[Any] = []
        data_client = GateioDataClient.__new__(GateioDataClient)
        log = _Log()
        data_client._stream_error = log.error  # type: ignore[method-assign]
        data_client._errors = log
        data_client._timestamp_ns = lambda: 42
        data_client._instrument_finder = lambda instrument_id: None
        data_client._bar_types = {}
        data_client._book_modes = {}
        data_client._candles = GateioCandleTracker()
        socket = _WebSocket()
        data_client._ws_client = socket  # type: ignore[attr-defined]
        data_client._publish = published.append  # type: ignore[method-assign]
        return data_client, socket, published

    async def test_quote_trade_and_bar_subscriptions_use_public_channels(self) -> None:
        data_client, socket, _published = self.client()
        quote = type("Command", (), {"instrument_id": BTC})()
        bar_type = BarType.from_str("BTC_USDT-PERP.GATEIO-1-MINUTE-LAST-EXTERNAL")
        bars = type("Command", (), {"bar_type": bar_type})()

        await data_client._subscribe_quote_ticks(quote)  # type: ignore[arg-type]
        await data_client._subscribe_trade_ticks(quote)  # type: ignore[arg-type]
        await data_client._subscribe_bars(bars)  # type: ignore[arg-type]
        await data_client._subscribe_order_book_deltas(  # type: ignore[arg-type]
            type("Command", (), {"instrument_id": BTC, "book_type": BookType.L2_MBP, "depth": 20})(),
        )
        await data_client._subscribe_order_book_depth(  # type: ignore[arg-type]
            type("Command", (), {"instrument_id": BTC, "book_type": BookType.L2_MBP, "depth": 10})(),
        )

        self.assertEqual(
            socket.subscribed,
            [
                ("futures.book_ticker", ["BTC_USDT"]),
                ("futures.trades", ["BTC_USDT"]),
                ("futures.candlesticks", ["1m", "BTC_USDT"]),
                ("futures.order_book", ["BTC_USDT", "20", "0"]),
            ],
        )

    async def test_spot_and_non_last_bars_are_not_subscribed(self) -> None:
        data_client, socket, _published = self.client()
        spot = InstrumentId.from_str("BTC_USDT-SPOT.GATEIO")
        await data_client._subscribe_quote_ticks(type("Command", (), {"instrument_id": spot})())  # type: ignore[arg-type]
        bar_type = BarType.from_str("BTC_USDT-PERP.GATEIO-1-MINUTE-MID-EXTERNAL")
        await data_client._subscribe_bars(type("Command", (), {"bar_type": bar_type})())  # type: ignore[arg-type]

        self.assertEqual(socket.subscribed, [])
        self.assertEqual(len(data_client._errors.errors), 2)

    async def test_mark_prices_subscribe_to_tickers_and_publish_the_mark(self) -> None:
        data_client, socket, published = self.client()
        await data_client._subscribe_mark_prices(type("Command", (), {"instrument_id": BTC})())  # type: ignore[arg-type]

        self.assertEqual(socket.subscribed, [("futures.tickers", ["BTC_USDT"])])
        data_client._handle_ws_message(
            {
                "channel": "futures.tickers",
                "event": "update",
                "result": [
                    {"contract": "BTC_USDT", "mark_price": ""},
                    {"contract": "BTC_USDT", "last": "75300", "mark_price": "75310.5"},
                ],
            },
        )

        self.assertEqual(len(published), 1)
        self.assertIsInstance(published[0], MarkPriceUpdate)
        self.assertEqual(str(published[0].value), "75310.5")
        self.assertEqual(published[0].instrument_id, BTC)

    async def test_messages_publish_quotes_trades_books_and_only_closed_bars(self) -> None:
        data_client, _socket, published = self.client()
        bar_type = BarType.from_str("BTC_USDT-PERP.GATEIO-1-MINUTE-LAST-EXTERNAL")
        data_client._bar_types[(BTC, "1m")] = [bar_type]
        data_client._book_modes[BTC] = {"deltas", "depth"}

        data_client._handle_ws_message(
            {
                "channel": "futures.book_ticker",
                "event": "update",
                "result": {"t": 1_700_000_000_000, "s": "BTC_USDT", "b": "100.0", "B": "1", "a": "101.0", "A": "2"},
            },
        )
        data_client._handle_ws_message(
            {
                "channel": "futures.trades",
                "event": "update",
                "result": [
                    {"id": 9, "size": "1", "create_time_ms": 1_700_000_000_000, "price": "100.5", "contract": "BTC_USDT"},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "channel": "futures.candlesticks",
                "event": "update",
                "result": [
                    {"t": 1_700_000_000, "o": "1", "h": "2", "l": "1", "c": "2", "v": "3", "n": "1m_BTC_USDT", "w": False},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "channel": "futures.candlesticks",
                "event": "update",
                "result": [
                    {"t": 1_700_000_000, "o": "1", "h": "3", "l": "1", "c": "3", "v": "4", "n": "1m_BTC_USDT", "w": True},
                ],
            },
        )
        data_client._handle_ws_message(
            {
                "channel": "futures.order_book",
                "event": "all",
                "result": {
                    "t": 1_700_000_000_000,
                    "id": 11,
                    "contract": "BTC_USDT",
                    "bids": [{"p": "100", "s": "1"}],
                    "asks": [{"p": "101", "s": "2"}],
                },
            },
        )

        self.assertIsInstance(published[0], QuoteTick)
        self.assertEqual(published[1].aggressor_side, AggressorSide.BUYER)
        self.assertIsInstance(published[2], Bar)
        self.assertEqual(published[2].ts_event, 1_700_000_060_000_000_000)
        self.assertEqual(str(published[2].close), "3")
        self.assertEqual(published[3].deltas[0].action, BookAction.CLEAR)
        self.assertIsInstance(published[4], OrderBookDepth10)


def asyncio_loop() -> Any:
    import asyncio

    return asyncio.get_running_loop()


if __name__ == "__main__":
    unittest.main()
