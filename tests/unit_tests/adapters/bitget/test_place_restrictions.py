"""Bitget one-way orders are not sent when the account cannot accept them.

A matching one-way limit is still sent. If the private trade channel answers 25002,
the same order is placed over REST, and a second 25002 is denied before the next send.
"""

from __future__ import annotations

import unittest
from types import SimpleNamespace

from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.adapters.bitget.execution import bitget_error_code
from nautilus_trader.adapters.bitget.execution import place_restriction
from nautilus_trader.adapters.bitget.execution import rest_place_body
from nautilus_trader.adapters.bitget.execution import unsupported_place_reason
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import InstrumentId


_ONE_WAY = {
    "accountMode": "hybrid",
    "accountLevel": "advanced",
    "holdMode": "one_way_mode",
    "symbolConfigList": [
        {"category": "USDT-FUTURES", "symbol": "BTCUSDT", "marginMode": "crossed"},
    ],
}


def _submit() -> dict:
    return {
        "side": "buy",
        "order_type": "limit",
        "qty": "0.001",
        "price": "100",
        "time_in_force": "gtc",
        "client_oid": "probe-1",
        "reduce_only": False,
    }


class PlaceRestrictionTests(unittest.TestCase):
    def test_one_way_open_is_allowed(self) -> None:
        reason = place_restriction(
            _ONE_WAY,
            client_order_id="O-20261028-163552-001-BITGET-1",
            futures=True,
            pos_side=None,
        )
        self.assertIsNone(reason)
        self.assertEqual(len("O-20261028-163552-001-BITGET-1"), 30)

    def test_client_oid_over_32_characters_is_denied(self) -> None:
        reason = place_restriction(None, client_order_id="x" * 33, futures=True, pos_side=None)
        self.assertIn("32", reason or "")

    def test_hedge_account_rejects_a_one_way_order_before_send(self) -> None:
        reason = place_restriction(
            {"holdMode": "hedge_mode"},
            client_order_id="probe-1",
            futures=True,
            pos_side=None,
        )
        self.assertIn("40774", reason or "")

    def test_one_way_account_rejects_a_hedge_order_before_send(self) -> None:
        reason = place_restriction(
            {"holdMode": "one_way_mode"},
            client_order_id="probe-1",
            futures=True,
            pos_side="long",
        )
        self.assertIn("40774", reason or "")

    def test_switching_account_is_denied(self) -> None:
        reason = place_restriction(
            {"accountMode": "switching", "holdMode": "one_way_mode"},
            client_order_id="probe-1",
            futures=True,
            pos_side=None,
        )
        self.assertIn("switching", reason or "")

    def test_rest_body_uses_uppercase_category_and_symbol_margin_mode(self) -> None:
        body = rest_place_body("USDT-FUTURES", "btcusdt", _submit(), _ONE_WAY)
        self.assertEqual(body["category"], "USDT-FUTURES")
        self.assertEqual(body["symbol"], "BTCUSDT")
        self.assertNotIn("marginMode", body)
        self.assertNotIn("reduceOnly", body)
        self.assertNotIn("posSide", body)

        isolated = {
            "symbolConfigList": [
                {"category": "USDT-FUTURES", "symbol": "BTCUSDT", "marginMode": "isolated"},
            ],
        }
        self.assertEqual(
            rest_place_body("USDT-FUTURES", "BTCUSDT", _submit(), isolated)["marginMode"],
            "isolated",
        )

    def test_rest_close_uses_lowercase_reduce_only(self) -> None:
        submit = _submit()
        submit["reduce_only"] = True
        body = rest_place_body("USDT-FUTURES", "BTCUSDT", submit, None)
        self.assertEqual(body["reduceOnly"], "yes")

    def test_error_code_is_read_from_websocket_and_rest_text(self) -> None:
        self.assertEqual(
            bitget_error_code("Bitget websocket API error 25002: Unsupported operation"),
            "25002",
        )
        self.assertEqual(bitget_error_code("Bitget API error 25212: Duplicate clientOid"), "25212")
        self.assertIsNone(bitget_error_code("timeout"))

    def test_both_channels_name_the_account(self) -> None:
        reason = unsupported_place_reason(_ONE_WAY)
        self.assertIn("accountMode=hybrid", reason)
        self.assertIn("holdMode=one_way_mode", reason)
        self.assertIn("both refused", reason)


class _Log:
    def error(self, *args: object, **kwargs: object) -> None:
        return None

    def warning(self, *args: object, **kwargs: object) -> None:
        return None

    def info(self, *args: object, **kwargs: object) -> None:
        return None


class _Ws:
    def __init__(self, error: Exception | None = None) -> None:
        self.calls = 0
        self.error = error

    async def place_order(self, **kwargs: object) -> dict[str, str]:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return {"orderId": "ws-1"}


class _Http:
    def __init__(self, error: Exception | None = None) -> None:
        self.bodies: list[dict] = []
        self.error = error

    async def place_order(self, body_json: str) -> dict:
        import json

        self.bodies.append(json.loads(body_json))
        if self.error is not None:
            raise self.error
        return {"data": {"orderId": "rest-1"}}

    async def get_account_settings(self) -> dict:
        return {"data": _ONE_WAY}


def _client(ws: _Ws, http: _Http) -> BitgetExecutionClient:
    client = BitgetExecutionClient.__new__(BitgetExecutionClient)
    client._ws_client = ws
    client._http_client = http
    client._account_settings = dict(_ONE_WAY)
    client._ws_place_unsupported = False
    client._place_blocked_reason = None
    client._log = _Log()
    client._clock = SimpleNamespace(timestamp_ns=lambda: 0)
    client.oms_type = OmsType.NETTING
    client.denied: list[dict] = []
    client.rejected: list[dict] = []
    client.submitted: list[dict] = []
    client.accepted: list[dict] = []
    client.generate_order_denied = lambda **kwargs: client.denied.append(kwargs)  # type: ignore[method-assign]
    client.generate_order_rejected = lambda **kwargs: client.rejected.append(kwargs)  # type: ignore[method-assign]
    client.generate_order_submitted = lambda **kwargs: client.submitted.append(kwargs)  # type: ignore[method-assign]
    client.generate_order_accepted = lambda **kwargs: client.accepted.append(kwargs)  # type: ignore[method-assign]
    return client


def _order() -> SimpleNamespace:
    return SimpleNamespace(
        is_closed=False,
        instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
        order_type=OrderType.LIMIT,
        is_quote_quantity=False,
        is_reduce_only=False,
        is_post_only=False,
        side=OrderSide.BUY,
        quantity="0.001",
        has_price=True,
        price="100",
        time_in_force=TimeInForce.GTC,
        client_order_id=SimpleNamespace(value="probe-1"),
        strategy_id="Probe-BITGET",
        position_id=None,
        type_string=lambda: "LIMIT",
    )


class PlaceFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_25002_is_placed_over_rest_and_later_orders_skip_the_trade_channel(self) -> None:
        ws = _Ws(RuntimeError("Bitget websocket API error 25002: Unsupported operation"))
        http = _Http()
        client = _client(ws, http)

        await client._submit_order(SimpleNamespace(order=_order()))  # type: ignore[arg-type]
        await client._submit_order(SimpleNamespace(order=_order()))  # type: ignore[arg-type]

        self.assertEqual(ws.calls, 1)
        self.assertEqual(len(http.bodies), 2)
        self.assertEqual(http.bodies[0]["category"], "USDT-FUTURES")
        self.assertNotIn("reduceOnly", http.bodies[0])
        self.assertEqual(len(client.accepted), 2)
        self.assertEqual(client.accepted[0]["venue_order_id"].value, "rest-1")
        self.assertEqual(client.rejected, [])

    async def test_second_25002_is_denied_before_another_send(self) -> None:
        ws = _Ws(RuntimeError("Bitget websocket API error 25002: Unsupported operation"))
        http = _Http(RuntimeError("Bitget API error 25002: Unsupported operation"))
        client = _client(ws, http)

        await client._submit_order(SimpleNamespace(order=_order()))  # type: ignore[arg-type]
        await client._submit_order(SimpleNamespace(order=_order()))  # type: ignore[arg-type]

        self.assertEqual(ws.calls, 1)
        self.assertEqual(len(http.bodies), 1)
        self.assertEqual(len(client.rejected), 1)
        self.assertIn("accountMode=hybrid", client.rejected[0]["reason"])
        self.assertIn("holdMode=one_way_mode", client.rejected[0]["reason"])
        self.assertEqual(len(client.denied), 1)
        self.assertIn("25002", client.denied[0]["reason"])
        self.assertEqual(client.accepted, [])
