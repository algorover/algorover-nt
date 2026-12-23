"""A dead private trade socket is replaced, and an uncertain order is looked up once."""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from types import MethodType

from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.adapters.trade_channel import TradeChannelGuard
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import VenueOrderId

from tests.unit_tests.adapters.bitget.test_place_restrictions import _ONE_WAY
from tests.unit_tests.adapters.bitget.test_place_restrictions import _order


_RESET = RuntimeError(
    "websocket transport error: WebSocket protocol error: Connection reset without closing handshake",
)


class _Log:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def error(self, message: object, *args: object, **kwargs: object) -> None:
        self.lines.append(str(message))

    def warning(self, message: object, *args: object, **kwargs: object) -> None:
        self.lines.append(str(message))

    def info(self, message: object, *args: object, **kwargs: object) -> None:
        self.lines.append(str(message))


class _Socket:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.places = 0
        self.cancels = 0
        self.closed = False

    async def place_order(self, **kwargs: object) -> dict[str, str]:
        self.places += 1
        if self.error is not None:
            raise self.error
        return {"orderId": "from-socket"}

    async def cancel_order(self, **kwargs: object) -> None:
        self.cancels += 1
        if self.error is not None:
            raise self.error

    async def close(self) -> None:
        self.closed = True

    async def ping(self) -> None:
        if self.error is not None:
            raise self.error


class _Query:
    def __init__(self, found: str | None = None, error: Exception | None = None) -> None:
        self.found = found
        self.error = error
        self.calls = 0

    async def get_order(self, product_type: str, symbol: str, order_id: str = "", client_oid: str | None = None) -> dict:
        self.calls += 1
        if self.error is not None:
            raise self.error
        if self.found:
            return {"data": {"orderId": self.found}}
        return {"data": None}

    async def get_account_settings(self) -> dict:
        return {"data": {}}


def _bind(client: SimpleNamespace, cls: type, *names: str) -> None:
    for name in names:
        setattr(client, name, MethodType(getattr(cls, name), client))


def _armed(socket: _Socket, query: _Query) -> tuple[SimpleNamespace, _Socket]:
    client = SimpleNamespace(
        _ws_client=socket,
        _http_client=query,
        _account_settings=dict(_ONE_WAY),
        _ws_place_unsupported=False,
        _place_blocked_reason=None,
        _log=_Log(),
        _clock=SimpleNamespace(timestamp_ns=lambda: 0),
        oms_type=OmsType.NETTING,
        denied=[],
        rejected=[],
        submitted=[],
        accepted=[],
        flags=[],
        cancel_rejected=[],
        canceled=[],
    )
    client.generate_order_denied = lambda **kwargs: client.denied.append(kwargs)
    client.generate_order_rejected = lambda **kwargs: client.rejected.append(kwargs)
    client.generate_order_submitted = lambda **kwargs: client.submitted.append(kwargs)
    client.generate_order_accepted = lambda **kwargs: client.accepted.append(kwargs)
    client.generate_order_cancel_rejected = lambda **kwargs: client.cancel_rejected.append(kwargs)
    client.generate_order_canceled = lambda **kwargs: client.canceled.append(kwargs)
    client._set_connected = lambda value: client.flags.append(value)
    _bind(
        client,
        BitgetExecutionClient,
        "_validate_order",
        "_place",
        "_order_id_for_client",
        "_cancel",
        "_cancel_on_venue",
        "_cancel_official_order",
        "_official_orders",
        "_reject_cancel",
        "_submit_order",
    )
    client._trade_channel = TradeChannelGuard(client)
    client._trade_channel.connected = True
    client._trade_channel.announced = True
    replacement = _Socket()

    async def connect() -> None:
        client._ws_client = replacement

    client._connect_ws_trade_client = connect
    return client, replacement


class TradeChannelRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_ping_failure_drops_the_closed_socket_and_logs_in_again(self) -> None:
        dead = _Socket(_RESET)
        owner = SimpleNamespace(_ws_client=dead, _log=_Log(), flags=[])
        owner._set_connected = lambda value: owner.flags.append(value)
        live = _Socket()

        async def connect() -> None:
            owner._ws_client = live

        owner._connect_ws_trade_client = connect
        guard = TradeChannelGuard(owner)
        guard.connected = True
        guard.announced = True

        await guard.ping_once()

        self.assertTrue(dead.closed)
        self.assertIs(owner._ws_client, live)
        self.assertEqual(owner.flags, [False, True])
        self.assertTrue(any("Reconnected and authenticated" in line for line in owner._log.lines))

    async def test_reset_order_is_accepted_from_the_original_client_id_without_a_second_place(self) -> None:
        client, replacement = _armed(_Socket(_RESET), _Query(found="venue-9"))

        await client._submit_order(SimpleNamespace(order=_order()))

        self.assertEqual(client._ws_client, replacement)
        self.assertEqual(replacement.places, 0)
        self.assertEqual(client.accepted[0]["venue_order_id"], VenueOrderId("venue-9"))
        self.assertEqual(client.rejected, [])
        self.assertIn(False, client.flags)

    async def test_reset_order_absent_at_the_venue_is_rejected_once(self) -> None:
        first = _Socket(_RESET)
        client, replacement = _armed(first, _Query(found=None))

        await client._submit_order(SimpleNamespace(order=_order()))

        self.assertEqual(first.places, 1)
        self.assertEqual(replacement.places, 0)
        self.assertEqual(len(client.rejected), 1)
        self.assertIn("Connection reset", client.rejected[0]["reason"])
        self.assertEqual(client.accepted, [])

    async def test_lookup_failure_leaves_the_order_unconfirmed(self) -> None:
        client, replacement = _armed(_Socket(_RESET), _Query(error=RuntimeError("rest down")))

        await client._submit_order(SimpleNamespace(order=_order()))

        self.assertEqual(replacement.places, 0)
        self.assertEqual(client.rejected, [])
        self.assertEqual(client.accepted, [])
        self.assertTrue(any("unconfirmed" in line for line in client._log.lines))

    def test_a_dead_socket_object_does_not_count_as_connected(self) -> None:
        client, _replacement = _armed(_Socket(), _Query())
        client._trade_channel.connected = False

        reason = client._validate_order(_order())

        self.assertEqual(reason, "WEBSOCKET_TRADE_CHANNEL_NOT_CONNECTED")

    async def test_cancel_lookup_failure_is_unconfirmed_and_not_rejected(self) -> None:
        client, _replacement = _armed(_Socket(_RESET), _Query(error=RuntimeError("rest down")))

        await client._cancel(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            client_order_id=SimpleNamespace(value="probe-1"),
            venue_order_id=VenueOrderId("venue-9"),
            strategy_id="Probe-BITGET",
        )

        self.assertEqual(client.cancel_rejected, [])
        self.assertEqual(client.canceled, [])
        self.assertTrue(any("unconfirmed" in line for line in client._log.lines))


class _GateOrder:
    is_closed = False
    instrument_id = InstrumentId.from_str("BTC_USDT-PERP.GATEIO")
    order_type = OrderType.MARKET
    side = OrderSide.SELL
    quantity = "1"
    is_reduce_only = True
    is_post_only = False
    has_price = False
    time_in_force = TimeInForce.GTC
    client_order_id = SimpleNamespace(value="probe-1")
    strategy_id = "Probe-GATEIO"


class GateTradeChannelTests(unittest.IsolatedAsyncioTestCase):
    async def test_reset_order_is_not_sent_again_when_the_lookup_fails(self) -> None:
        first = _Socket(_RESET)
        client = SimpleNamespace(
            _ws_client=first,
            _http_client=_Query(error=RuntimeError("rest down")),
            _log=_Log(),
            _clock=SimpleNamespace(timestamp_ns=lambda: 0),
            rejected=[],
            accepted=[],
            submitted=[],
        )
        client.generate_order_denied = lambda **kwargs: None
        client.generate_order_rejected = lambda **kwargs: client.rejected.append(kwargs)
        client.generate_order_accepted = lambda **kwargs: client.accepted.append(kwargs)
        client.generate_order_submitted = lambda **kwargs: client.submitted.append(kwargs)
        client._validate_order = lambda order: None
        _bind(client, GateioExecutionClient, "_submit_order", "_lookup_order", "_settle_for")
        client._trade_channel = TradeChannelGuard(client)
        client._trade_channel.connected = True
        client._trade_channel.announced = True
        replacement = _Socket()

        async def connect() -> None:
            client._ws_client = replacement

        client._connect_ws_trade_client = connect

        await client._submit_order(SimpleNamespace(order=_GateOrder()))

        self.assertEqual(first.places, 1)
        self.assertEqual(replacement.places, 0)
        self.assertEqual(client.rejected, [])
        self.assertEqual(client.accepted, [])
        self.assertTrue(any("unconfirmed" in line for line in client._log.lines))
