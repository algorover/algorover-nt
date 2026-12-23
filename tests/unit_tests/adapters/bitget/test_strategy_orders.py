"""Bitget strategy orders are read from the strategy endpoints and never counted twice."""

from __future__ import annotations

import asyncio
import json
import time
import unittest
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest import mock

from nautilus_trader.adapters.bitget import trade_http
from nautilus_trader.adapters.bitget.config import BitgetExecClientConfig
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.adapters.bitget.providers import BitgetInstrumentProvider
from nautilus_trader.adapters.bitget.strategy_orders import FAILED_REASON
from nautilus_trader.adapters.bitget.strategy_orders import HISTORY_PATH
from nautilus_trader.adapters.bitget.strategy_orders import SUB_ORDERS_PATH
from nautilus_trader.adapters.bitget.strategy_orders import UNFILLED_PATH
from nautilus_trader.adapters.bitget.strategy_orders import SubOrders
from nautilus_trader.adapters.bitget.strategy_orders import strategy_outcome
from nautilus_trader.adapters.bitget.strategy_orders import summarize_sub_orders
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common import component
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.stubs import events as event_stubs


# Not imported by name: pytest would collect a class called Test*.
_EVENTS = event_stubs.TestEventStubs
_INSTRUMENT_ID = InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET")
_FUTURES = BitgetProductType.USDT_FUTURES


def _instrument() -> SimpleNamespace:
    return SimpleNamespace(
        id=_INSTRUMENT_ID,
        quote_currency=Currency.from_str("USDT"),
        make_qty=lambda value: Quantity(float(value), precision=3),
        make_price=lambda value: Price(float(value), precision=1),
    )


class _Official:
    """Answers the signed strategy GETs from canned rows and records every call."""

    def __init__(
        self,
        unfilled: list[dict[str, Any]] | None = None,
        history: list[dict[str, Any]] | None = None,
        sub_orders: dict[str, list[dict[str, Any]]] | None = None,
        fail: str | None = None,
    ) -> None:
        self.unfilled = unfilled or []
        self.history = history or []
        self.sub_orders = sub_orders or {}
        self.fail = fail
        self.calls: list[tuple[str, dict[str, Any]]] = []

    async def __call__(self, path: str, params: dict[str, Any]) -> dict[str, Any]:
        self.calls.append((path, dict(params)))
        if self.fail == path:
            raise RuntimeError(f"GET {path} failed: 500")
        if path == UNFILLED_PATH:
            rows = [row for row in self.unfilled if row.get("type", "trigger") == params["type"]]
            return {"code": "00000", "data": rows}
        if path == HISTORY_PATH:
            rows = [row for row in self.history if row.get("type", "trigger") == params["type"]]
            return {"code": "00000", "data": {"list": rows, "cursor": "1"}}
        if path == SUB_ORDERS_PATH:
            return {"code": "00000", "data": {"list": self.sub_orders.get(params["orderId"], []), "cursor": 1}}
        raise AssertionError(path)

    def paths(self) -> list[str]:
        return [path for path, _ in self.calls]


def _client(official: _Official, http: Any = None) -> BitgetExecutionClient:
    clock = LiveClock()
    execution = BitgetExecutionClient(
        loop=asyncio.new_event_loop(),
        client=http if http is not None else object(),
        msgbus=MessageBus(trader_id=TraderId("TESTER-001"), clock=clock),
        cache=Cache(),
        clock=clock,
        instrument_provider=BitgetInstrumentProvider(object(), (_FUTURES,)),
        config=BitgetExecClientConfig(),
    )
    execution._find_instrument = lambda _instrument_id: _instrument()  # type: ignore[method-assign]
    execution._get_official = official  # type: ignore[method-assign]
    return execution


_FACTORY = OrderFactory(
    trader_id=TraderId("TESTER-001"),
    strategy_id=StrategyId("S-001"),
    clock=component.TestClock(),
)


def _accepted_stop(execution: BitgetExecutionClient, venue_order_id: str, quantity: str = "0.003") -> Any:
    order = _FACTORY.stop_market(
        instrument_id=_INSTRUMENT_ID,
        order_side=OrderSide.SELL,
        quantity=Quantity.from_str(quantity),
        trigger_price=Price.from_str("60000.0"),
        reduce_only=True,
    )
    execution._cache.add_order(order)
    order.apply(_EVENTS.order_submitted(order))
    order.apply(_EVENTS.order_accepted(order, venue_order_id=VenueOrderId(venue_order_id)))
    execution._cache.update_order(order)
    return order


def _accepted_limit(execution: BitgetExecutionClient, venue_order_id: str) -> Any:
    order = _FACTORY.limit(
        instrument_id=_INSTRUMENT_ID,
        order_side=OrderSide.SELL,
        quantity=Quantity.from_str("0.003"),
        price=Price.from_str("61000.0"),
        reduce_only=True,
    )
    execution._cache.add_order(order)
    order.apply(_EVENTS.order_submitted(order))
    order.apply(_EVENTS.order_accepted(order, venue_order_id=VenueOrderId(venue_order_id)))
    execution._cache.update_order(order)
    return order


def _strategy_row(order_id: str, status: str, **fields: Any) -> dict[str, Any]:
    return {
        "orderId": order_id,
        "clientOid": "",
        "category": "USDT-FUTURES",
        "symbol": "BTCUSDT",
        "qty": "0.003",
        "side": "sell",
        "status": status,
        "type": "trigger",
        "triggerBy": "market",
        "triggerPrice": "60000",
        "triggerOrderType": "market",
        "createdTime": "1730186725663",
        "updatedTime": "1730186725691",
        **fields,
    }


def _history_row(order_id: str, status: str, **fields: Any) -> dict[str, Any]:
    row = _strategy_row(order_id, status, **fields)
    del row["side"]  # the history list does not return it
    return row


def _sub_order(order_id: str, status: str = "filled", filled: str = "0.003", **fields: Any) -> dict[str, Any]:
    return {
        "subOrderId": order_id,
        "symbol": "BTCUSDT",
        "qty": "0.003",
        "cumExecQty": filled,
        "avgPrice": "59990.5",
        "side": "sell",
        "status": status,
        "createdTime": "1730186726000",
        "updatedTime": "1730186726100",
        **fields,
    }


def _regular_row(order_id: str, **fields: Any) -> dict[str, Any]:
    return {
        "orderId": order_id,
        "clientOid": "",
        "symbol": "BTCUSDT",
        "orderStatus": "filled",
        "side": "sell",
        "orderType": "market",
        "timeInForce": "ioc",
        "qty": "0.003",
        "cumExecQty": "0.003",
        "avgPrice": "59990.5",
        "createdTime": "1730186726000",
        "updatedTime": "1730186726100",
        **fields,
    }


def _query(order: Any = None, *, venue_order_id: str | None = None, client_order_id: str | None = None) -> Any:
    return SimpleNamespace(
        instrument_id=_INSTRUMENT_ID,
        client_order_id=order.client_order_id if order is not None else (
            ClientOrderId(client_order_id) if client_order_id else None
        ),
        venue_order_id=VenueOrderId(venue_order_id) if venue_order_id else None,
    )


class StrategyOutcomeTests(unittest.TestCase):
    def test_sub_orders_are_added_up(self) -> None:
        sub = summarize_sub_orders([
            _sub_order("c1", filled="0.001", avgPrice="100"),
            _sub_order("c2", filled="0.003", avgPrice="200"),
        ])

        self.assertEqual(sub.ids, ("c1", "c2"))
        self.assertEqual(sub.filled, Decimal("0.004"))
        self.assertEqual(sub.avg_px, Decimal("175"))
        self.assertTrue(sub.settled)
        self.assertFalse(sub.failed)
        self.assertEqual(sub.side, "sell")

    def test_no_sub_order_is_not_settled(self) -> None:
        self.assertFalse(summarize_sub_orders([]).settled)

    def test_each_venue_status_has_one_outcome(self) -> None:
        quantity = Decimal("0.003")
        none = SubOrders()
        full = summarize_sub_orders([_sub_order("c1")])
        part = summarize_sub_orders([_sub_order("c1", status="cancelled", filled="0.001")])
        dead = summarize_sub_orders([_sub_order("c1", status="failed", filled="0")])
        gone = summarize_sub_orders([_sub_order("c1", status="cancelled", filled="0")])
        cases = [
            ("pending", none, False, (OrderStatus.ACCEPTED, Decimal(0), None)),
            ("submitting", none, False, (OrderStatus.ACCEPTED, Decimal(0), None)),
            ("cancelled", none, False, (OrderStatus.CANCELED, Decimal(0), None)),
            ("failed", none, False, (OrderStatus.REJECTED, Decimal(0), FAILED_REASON)),
            ("success", full, False, (OrderStatus.FILLED, Decimal("0.003"), None)),
            ("success", part, False, (OrderStatus.FILLED, Decimal("0.001"), None)),
            ("success", gone, False, (OrderStatus.CANCELED, Decimal(0), None)),
            # Triggered, the sub-order list is still empty: a market order is about to trade,
            # a limit order may rest.
            ("success", none, False, (OrderStatus.ACCEPTED, Decimal(0), None)),
            ("success", none, True, (OrderStatus.TRIGGERED, Decimal(0), None)),
        ]
        for status, sub, limit, expected in cases:
            with self.subTest(status=status, sub=sub.ids, limit=limit):
                self.assertEqual(strategy_outcome(status, quantity, sub, limit=limit), expected)

        rejected = strategy_outcome("success", quantity, dead, limit=False)
        assert rejected is not None
        self.assertEqual(rejected[0], OrderStatus.REJECTED)
        self.assertIsNone(strategy_outcome("paused", quantity, none, limit=False))


class StrategyRequestTests(unittest.TestCase):
    def test_trigger_and_trailing_bodies_carry_the_client_order_id(self) -> None:
        trigger = trade_http.trigger_order_body(
            category="USDT-FUTURES", symbol="btcusdt", side="sell", qty="0.003",
            order_type=OrderType.STOP_MARKET, trigger_price="60000", limit_price=None,
            reduce_only=True, pos_side=None, client_oid="O-1",
        )
        trailing = trade_http.trailing_order_body(
            category="USDT-FUTURES", symbol="btcusdt", side="sell", qty="0.003",
            order_type=OrderType.TRAILING_STOP_MARKET, activation_price="60000", trail_type="ratio",
            trail_variance="1", limit_price=None, reduce_only=True, pos_side=None, client_oid="O-2",
        )

        self.assertEqual(trigger["clientOid"], "O-1")
        self.assertEqual(trigger["reduceOnly"], "yes")
        self.assertEqual(trailing["clientOid"], "O-2")

    def test_only_a_refusal_of_the_field_itself_allows_a_resend(self) -> None:
        self.assertTrue(trade_http.refuses_client_oid("40017 Parameter clientOid error"))
        self.assertFalse(trade_http.refuses_client_oid("25212 Duplicate clientOid"))
        self.assertFalse(trade_http.refuses_client_oid("40017 clientOid already exists"))
        self.assertFalse(trade_http.refuses_client_oid("25227 No position available to close"))

    def test_signed_get_puts_the_query_in_the_url_and_in_the_signature(self) -> None:
        seen: dict[str, Any] = {}

        class _Response:
            def __enter__(self) -> _Response:
                return self

            def __exit__(self, *_exc: object) -> None:
                return None

            def read(self) -> bytes:
                return json.dumps({"code": "00000", "data": []}).encode()

        def _urlopen(request: Any, timeout: float) -> _Response:
            seen["url"] = request.full_url
            seen["method"] = request.get_method()
            seen["headers"] = {name.upper(): value for name, value in request.header_items()}
            seen["body"] = request.data
            return _Response()

        with mock.patch.object(trade_http, "urlopen", _urlopen), \
                mock.patch.object(trade_http, "asyncio_time_ms", lambda: 1700000000000):
            payload = trade_http.get_trade(
                api_key="key", api_secret="secret", api_passphrase="pass",
                path="/api/v3/trade/history-strategy-orders",
                params={"category": "USDT-FUTURES", "type": "trigger", "startTime": 5, "cursor": None},
                demo=True,
            )

        query = "category=USDT-FUTURES&type=trigger&startTime=5"
        self.assertEqual(payload["data"], [])
        self.assertEqual(seen["method"], "GET")
        self.assertIsNone(seen["body"])
        self.assertEqual(seen["url"], f"https://api.bitget.com/api/v3/trade/history-strategy-orders?{query}")
        self.assertEqual(seen["headers"]["PAPTRADING"], "1")
        self.assertEqual(
            seen["headers"]["ACCESS-SIGN"],
            trade_http.sign(
                "secret", "1700000000000", "GET", "/api/v3/trade/history-strategy-orders", query, "",
            ),
        )


class StrategySubmitTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_order_id_refusal_is_sent_once_more_without_it(self) -> None:
        bodies: list[dict[str, Any]] = []

        async def _post(path: str, body: dict[str, Any]) -> dict[str, Any]:
            bodies.append(body)
            if "clientOid" in body:
                raise RuntimeError("40017 Parameter clientOid error")
            return {"code": "00000", "data": {"orderId": "900"}}

        execution = _client(_Official())
        execution._post_official = _post  # type: ignore[method-assign]

        payload = await execution._place_strategy_order({"symbol": "BTCUSDT", "clientOid": "O-1"})

        self.assertEqual(payload["data"]["orderId"], "900")
        self.assertEqual(bodies, [{"symbol": "BTCUSDT", "clientOid": "O-1"}, {"symbol": "BTCUSDT"}])

    async def test_duplicate_client_order_id_is_never_sent_again(self) -> None:
        bodies: list[dict[str, Any]] = []

        async def _post(path: str, body: dict[str, Any]) -> dict[str, Any]:
            bodies.append(body)
            raise RuntimeError("25212 Duplicate clientOid")

        execution = _client(_Official())
        execution._post_official = _post  # type: ignore[method-assign]

        with self.assertRaises(RuntimeError):
            await execution._place_strategy_order({"symbol": "BTCUSDT", "clientOid": "O-1"})
        self.assertEqual(len(bodies), 1)


class StrategyOrderQueryTests(unittest.IsolatedAsyncioTestCase):
    async def test_waiting_stop_is_read_from_the_strategy_list_not_order_info(self) -> None:
        official = _Official(unfilled=[_strategy_row("900", "pending")])
        execution = _client(official)  # the http client is a bare object: order-info would raise
        order = _accepted_stop(execution, "900")

        report = await execution.generate_order_status_report(_query(order))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.ACCEPTED)
        self.assertEqual(report.order_type, OrderType.STOP_MARKET)
        self.assertEqual(report.client_order_id, order.client_order_id)
        self.assertEqual(report.trigger_price, order.trigger_price)
        self.assertEqual(report.quantity, order.quantity)
        self.assertTrue(report.reduce_only)
        self.assertEqual(official.calls, [(UNFILLED_PATH, {"category": "USDT-FUTURES", "type": "trigger"})])

    async def test_failed_stop_ends_as_rejected_with_a_reason(self) -> None:
        official = _Official(history=[_history_row("900", "failed")])
        execution = _client(official)
        order = _accepted_stop(execution, "900")

        report = await execution.generate_order_status_report(_query(order))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.REJECTED)
        self.assertEqual(report.cancel_reason, FAILED_REASON)
        self.assertEqual(report.order_side, OrderSide.SELL)  # from the local order
        self.assertEqual(report.filled_qty, Quantity(0, precision=3))
        history = [params for path, params in official.calls if path == HISTORY_PATH]
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["type"], "trigger")
        self.assertLessEqual(history[0]["endTime"] - history[0]["startTime"], 30 * 24 * 60 * 60 * 1000)
        self.assertNotIn(SUB_ORDERS_PATH, official.paths())

    async def test_cancelled_stop_ends_as_canceled(self) -> None:
        execution = _client(_Official(history=[_history_row("900", "cancelled")]))
        order = _accepted_stop(execution, "900")

        report = await execution.generate_order_status_report(_query(order))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.CANCELED)

    async def test_executed_stop_is_filled_by_its_sub_orders(self) -> None:
        official = _Official(
            history=[_history_row("900", "success")],
            sub_orders={"900": [_sub_order("c1")]},
        )
        execution = _client(official)
        order = _accepted_stop(execution, "900")

        report = await execution.generate_order_status_report(_query(order))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.FILLED)
        self.assertEqual(report.filled_qty, order.quantity)
        self.assertEqual(report.avg_px, Decimal("59990.5"))
        self.assertEqual(execution._strategy_children(), {"c1": "900"})

    async def test_executed_stop_without_a_sub_order_yet_stays_open(self) -> None:
        execution = _client(_Official(history=[_history_row("900", "success")]))
        order = _accepted_stop(execution, "900")

        report = await execution.generate_order_status_report(_query(order))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.ACCEPTED)

    async def test_stop_in_neither_list_is_not_found(self) -> None:
        execution = _client(_Official())
        order = _accepted_stop(execution, "900")

        self.assertIsNone(await execution.generate_order_status_report(_query(order)))

    async def test_failed_strategy_read_is_raised(self) -> None:
        for path in (UNFILLED_PATH, HISTORY_PATH):
            with self.subTest(path=path):
                execution = _client(_Official(fail=path))
                order = _accepted_stop(execution, "900")

                with self.assertRaises(RuntimeError):
                    await execution.generate_order_status_report(_query(order))

    async def test_25204_with_nothing_local_looks_for_a_strategy_order(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                raise RuntimeError("Bitget API error 25204: Order does not exist")

        official = _Official(history=[_history_row("900", "cancelled", clientOid="O-RESTART")])
        execution = _client(official, _Http())

        report = await execution.generate_order_status_report(_query(client_order_id="O-RESTART"))

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.CANCELED)
        self.assertEqual(report.client_order_id, ClientOrderId("O-RESTART"))
        self.assertEqual(str(report.venue_order_id), "900")
        # The history list has no side and nothing local knows it.
        self.assertEqual(report.order_side, OrderSide.NO_ORDER_SIDE)
        # Both kinds were looked for, and the id is now known as a strategy order.
        self.assertEqual(
            [params["type"] for path, params in official.calls if path == UNFILLED_PATH],
            ["trigger", "trailing_stop"],
        )
        self.assertEqual(execution._official_orders()["900"], "trigger")

    async def test_journaled_venue_id_finds_an_order_placed_without_a_client_order_id(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                raise RuntimeError("Bitget API error 25204: Order does not exist")

        official = _Official(
            history=[_history_row("900", "success")],
            sub_orders={"900": [_sub_order("c1")]},
        )
        execution = _client(official, _Http())

        report = await execution.generate_order_status_report(
            _query(venue_order_id="900", client_order_id="O-OLD"),
        )

        assert report is not None
        self.assertEqual(report.order_status, OrderStatus.FILLED)
        self.assertEqual(report.order_side, OrderSide.SELL)  # from the sub-order
        self.assertEqual(report.filled_qty, Quantity(0.003, precision=3))

    async def test_25204_without_a_strategy_order_is_still_a_failed_read(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                raise RuntimeError("Bitget API error 25204: Order does not exist")

        execution = _client(_Official(), _Http())

        with self.assertRaises(RuntimeError):
            await execution.generate_order_status_report(_query(client_order_id="O-GONE"))

    async def test_25204_for_a_local_regular_order_reads_no_strategy_list(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                raise RuntimeError("Bitget API error 25204: Order does not exist")

        official = _Official()
        execution = _client(official, _Http())
        order = _accepted_limit(execution, "700")

        with self.assertRaises(RuntimeError):
            await execution.generate_order_status_report(_query(order))
        self.assertEqual(official.calls, [])

    async def test_preset_bracket_leg_is_not_a_strategy_order(self) -> None:
        seen: list[str] = []

        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                seen.append(order_id)
                raise RuntimeError("Bitget API error 25204: Order does not exist")

        official = _Official()
        execution = _client(official, _Http())
        order = _accepted_stop(execution, "800:sl")
        execution._official_orders()["800:sl"] = "sl"

        with self.assertRaises(RuntimeError):
            await execution.generate_order_status_report(_query(order))
        self.assertEqual(seen, ["800:sl"])
        self.assertEqual(official.calls, [])


class _RegularHttp:
    def __init__(
        self,
        open_rows: list[dict[str, Any]] | None = None,
        history_rows: list[dict[str, Any]] | None = None,
        fill_rows: list[dict[str, Any]] | None = None,
    ) -> None:
        self.open_rows = open_rows or []
        self.history_rows = history_rows or []
        self.fill_rows = fill_rows or []
        self.fill_order_ids: list[str | None] = []

    async def get_open_orders(self, product_type, symbol):
        return {"code": "00000", "data": {"list": self.open_rows, "cursor": ""}}

    async def get_history_orders(self, product_type, symbol, start_ms, end_ms, limit, cursor):
        if cursor is None:
            return {"code": "00000", "data": {"list": self.history_rows, "cursor": "1"}}
        return {"code": "00000", "data": {"list": [], "cursor": "1"}}

    async def get_order_fills(self, product_type, order_id, start_ms, end_ms, limit, cursor):
        self.fill_order_ids.append(order_id)
        rows = [row for row in self.fill_rows if order_id is None or row["orderId"] == order_id]
        if cursor is None:
            return {"code": "00000", "data": {"list": rows, "cursor": "1"}}
        return {"code": "00000", "data": {"list": [], "cursor": "1"}}


def _bulk(open_only: bool) -> Any:
    return SimpleNamespace(instrument_id=_INSTRUMENT_ID, open_only=open_only, start=None, end=None)


def _fills(venue_order_id: str | None = None) -> Any:
    return SimpleNamespace(
        instrument_id=_INSTRUMENT_ID,
        venue_order_id=VenueOrderId(venue_order_id) if venue_order_id else None,
        start=None,
        end=None,
    )


def _fill_row(order_id: str, exec_id: str, created_ms: int | None = None) -> dict[str, Any]:
    return {
        "execId": exec_id,
        "orderId": order_id,
        "clientOid": "",
        "symbol": "BTCUSDT",
        "side": "sell",
        "execPrice": "59990.5",
        "execQty": "0.003",
        "tradeScope": "taker",
        "feeDetail": [{"feeCoin": "USDT", "fee": "0.1"}],
        "createdTime": str(created_ms if created_ms is not None else 1730186726100),
    }


class StrategyOrderListTests(unittest.IsolatedAsyncioTestCase):
    async def test_open_list_holds_waiting_strategy_orders_and_remembers_their_kind(self) -> None:
        official = _Official(unfilled=[
            _strategy_row("900", "pending", clientOid="O-STOP"),
            _strategy_row("901", "pending", type="trailing_stop", triggerPrice=""),
            _strategy_row("902", "pending", symbol="ETHUSDT"),
        ])
        regular = _regular_row("111", orderStatus="live", orderType="limit", timeInForce="gtc", price="61000")
        execution = _client(official, _RegularHttp(open_rows=[regular]))
        trailing = _accepted_stop(execution, "901")

        reports = await execution.generate_order_status_reports(_bulk(open_only=True))

        by_id = {str(report.venue_order_id): report for report in reports}
        self.assertEqual(set(by_id), {"900", "901", "111"})
        self.assertEqual(by_id["900"].client_order_id, ClientOrderId("O-STOP"))
        self.assertEqual(by_id["900"].order_type, OrderType.STOP_MARKET)
        self.assertEqual(by_id["900"].trigger_price, Price(60000.0, precision=1))
        self.assertEqual(by_id["901"].client_order_id, trailing.client_order_id)
        self.assertNotIn(HISTORY_PATH, official.paths())
        # Cancel and modify choose the strategy endpoints from this, also after a restart.
        self.assertEqual(execution._official_orders()["900"], "trigger")
        self.assertEqual(execution._official_orders()["901"], "trailing")

    async def test_ended_stop_held_open_locally_is_reported_from_history(self) -> None:
        official = _Official(history=[
            _history_row("900", "failed"),
            _history_row("950", "success"),  # not an order of this node
        ])
        execution = _client(official, _RegularHttp())
        order = _accepted_stop(execution, "900")
        closed = _accepted_stop(execution, "960")
        closed.apply(_EVENTS.order_canceled(closed))
        execution._cache.update_order(closed)
        official.history.append(_history_row("960", "cancelled"))

        reports = await execution.generate_order_status_reports(_bulk(open_only=False))

        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0].client_order_id, order.client_order_id)
        self.assertEqual(reports[0].order_status, OrderStatus.REJECTED)
        self.assertNotIn(SUB_ORDERS_PATH, official.paths())

    async def test_sub_order_of_a_triggered_stop_is_not_a_second_order(self) -> None:
        official = _Official(
            history=[_history_row("900", "success")],
            sub_orders={"900": [_sub_order("c1")]},
        )
        execution = _client(official, _RegularHttp(history_rows=[_regular_row("c1")]))
        order = _accepted_stop(execution, "900")

        reports = await execution.generate_order_status_reports(_bulk(open_only=False))

        self.assertEqual([str(report.venue_order_id) for report in reports], ["900"])
        self.assertEqual(reports[0].order_status, OrderStatus.FILLED)
        self.assertEqual(reports[0].filled_qty, order.quantity)

    async def test_unrelated_order_is_reported_and_checked_only_once(self) -> None:
        official = _Official(unfilled=[_strategy_row("900", "pending")])
        execution = _client(official, _RegularHttp(history_rows=[_regular_row("manual-1")]))
        _accepted_stop(execution, "900")

        first = await execution.generate_order_status_reports(_bulk(open_only=False))
        second = await execution.generate_order_status_reports(_bulk(open_only=False))

        self.assertEqual({str(report.venue_order_id) for report in first}, {"900", "manual-1"})
        self.assertEqual({str(report.venue_order_id) for report in second}, {"900", "manual-1"})
        self.assertEqual(official.paths().count(SUB_ORDERS_PATH), 1)

    async def test_fresh_order_beside_an_open_stop_waits_for_the_sub_order_list(self) -> None:
        now_ms = int(time.time() * 1000)
        official = _Official(unfilled=[_strategy_row("900", "pending")])
        fresh = _regular_row("c1", createdTime=str(now_ms), updatedTime=str(now_ms))
        execution = _client(official, _RegularHttp(history_rows=[fresh]))
        _accepted_stop(execution, "900")

        held = await execution.generate_order_status_reports(_bulk(open_only=False))
        official.sub_orders["900"] = [_sub_order("c1")]
        official.unfilled = []
        official.history = [_history_row("900", "success")]
        told = await execution.generate_order_status_reports(_bulk(open_only=False))

        self.assertEqual([str(report.venue_order_id) for report in held], ["900"])
        self.assertEqual(held[0].order_status, OrderStatus.ACCEPTED)
        self.assertEqual([str(report.venue_order_id) for report in told], ["900"])
        self.assertEqual(told[0].order_status, OrderStatus.FILLED)

    async def test_failed_strategy_read_keeps_the_regular_orders(self) -> None:
        regular = _regular_row("111", orderStatus="live", orderType="limit", timeInForce="gtc", price="61000")
        execution = _client(_Official(fail=UNFILLED_PATH), _RegularHttp(open_rows=[regular]))

        reports = await execution.generate_order_status_reports(_bulk(open_only=True))

        self.assertEqual([str(report.venue_order_id) for report in reports], ["111"])


class StrategyFillTests(unittest.IsolatedAsyncioTestCase):
    async def test_sub_order_fill_is_reported_on_the_strategy_order(self) -> None:
        official = _Official(sub_orders={"900": [_sub_order("c1")]})
        http = _RegularHttp(fill_rows=[_fill_row("c1", "t1"), _fill_row("manual-1", "t2")])
        execution = _client(official, http)
        order = _accepted_stop(execution, "900")

        reports = await execution.generate_fill_reports(_fills())

        by_trade = {str(report.trade_id): report for report in reports}
        self.assertEqual(str(by_trade["t1"].venue_order_id), "900")
        self.assertEqual(by_trade["t1"].client_order_id, order.client_order_id)
        self.assertEqual(str(by_trade["t2"].venue_order_id), "manual-1")
        self.assertIsNone(by_trade["t2"].client_order_id)

    async def test_fills_of_one_strategy_order_are_read_through_its_sub_orders(self) -> None:
        official = _Official(sub_orders={"900": [_sub_order("c1"), _sub_order("c2")]})
        http = _RegularHttp(fill_rows=[_fill_row("c1", "t1"), _fill_row("c2", "t2"), _fill_row("x", "t3")])
        execution = _client(official, http)
        _accepted_stop(execution, "900", quantity="0.006")
        execution._official_orders()["900"] = "trigger"

        reports = await execution.generate_fill_reports(_fills("900"))

        self.assertEqual(http.fill_order_ids[0], "c1")
        self.assertIn("c2", http.fill_order_ids)
        self.assertNotIn("900", http.fill_order_ids)
        self.assertEqual({str(report.trade_id) for report in reports}, {"t1", "t2"})
        self.assertEqual({str(report.venue_order_id) for report in reports}, {"900"})

    async def test_fresh_fill_beside_an_open_stop_waits_for_the_sub_order_list(self) -> None:
        now_ms = int(time.time() * 1000)
        official = _Official()
        http = _RegularHttp(fill_rows=[_fill_row("c1", "t1", created_ms=now_ms)])
        execution = _client(official, http)
        _accepted_stop(execution, "900")

        held = await execution.generate_fill_reports(_fills())
        official.sub_orders["900"] = [_sub_order("c1")]
        told = await execution.generate_fill_reports(_fills())

        self.assertEqual(held, [])
        self.assertEqual([str(report.venue_order_id) for report in told], ["900"])

    async def test_fills_without_open_strategy_orders_cost_no_extra_request(self) -> None:
        official = _Official()
        execution = _client(official, _RegularHttp(fill_rows=[_fill_row("manual-1", "t1")]))

        reports = await execution.generate_fill_reports(_fills())

        self.assertEqual(len(reports), 1)
        self.assertEqual(official.calls, [])
