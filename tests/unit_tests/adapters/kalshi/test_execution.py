"""Unit tests for Kalshi order state, recovery and reports (acceptance table of the venue onboarding standard)."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import asyncio
import unittest
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

from nautilus_trader.adapters.kalshi import execution as execution_module
from nautilus_trader.adapters.kalshi.config import KalshiExecClientConfig
from nautilus_trader.adapters.kalshi.execution import KalshiExecutionClient
from nautilus_trader.adapters.kalshi.execution import balances_from_kalshi
from nautilus_trader.adapters.kalshi.execution import order_status_from_counts
from nautilus_trader.adapters.kalshi.http import KalshiNotFoundError
from nautilus_trader.adapters.kalshi.http import KalshiRequestError
from nautilus_trader.adapters.kalshi.http import KalshiTransportError
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Currency
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs

from tests.unit_tests.adapters.kalshi.test_http import PEM


MARKET = {"ticker": "KXBTCPERP1", "tick_size": "0.0001", "contract_size": "0.000100", "fractional_trading_enabled": False}
BOOK = {"orderbook": {"bids": [["7.0000", "1"], ["8.0000", "5"]], "asks": [["9.0000", "1"], ["8.0010", "5"]]}}
EVENTS = ("submitted", "accepted", "rejected", "denied", "filled", "canceled", "updated", "cancel_rejected", "modify_rejected")


class FakeHttp:
    has_credentials = True

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any, Any]] = []
        self.answers: dict[tuple[str, str], list[Any]] = {}

    def answer(self, method: str, path: str, *answers: Any) -> None:
        self.answers[(method, path)] = list(answers)

    async def request(self, method, path, params=None, body=None, private=False):
        self.calls.append((method, path, params, body))
        queue = self.answers.get((method, path), [])
        answer = queue.pop(0) if len(queue) > 1 else (queue[0] if queue else {})
        if isinstance(answer, Exception):
            raise answer
        return answer

    def bodies(self, method: str, path: str) -> list[Any]:
        return [call[3] for call in self.calls if call[0] == method and call[1] == path]


class KalshiExecutionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.http = FakeHttp()
        self.instrument = instrument_from_kalshi_market(MARKET, 0)
        provider = KalshiInstrumentProvider(self.http)  # type: ignore[arg-type]
        provider.add(self.instrument)
        clock = LiveClock()
        self.cache = TestComponentStubs.cache()
        self.cache.add_instrument(self.instrument)
        self.client = KalshiExecutionClient(
            loop=asyncio.get_running_loop(),
            client=self.http,  # type: ignore[arg-type]
            msgbus=MessageBus(TestIdStubs.trader_id(), clock),
            cache=self.cache,
            clock=clock,
            instrument_provider=provider,
            config=KalshiExecClientConfig(api_key="key", api_secret=PEM),
            websocket_client=MagicMock(),
        )
        self.events: list[tuple[str, dict[str, Any]]] = []
        for name in EVENTS:
            method = f"generate_order_{name}"
            setattr(self.client, method, lambda name=name, **kwargs: self.events.append((name, kwargs)))
        self.client.generate_account_state = MagicMock()
        self.factory = OrderFactory(TestIdStubs.trader_id(), StrategyId("S-001"), clock)

    def names(self) -> list[str]:
        return [name for name, _ in self.events]

    def _market(self, side=OrderSide.BUY, quantity=1, reduce_only=False):
        order = self.factory.market(self.instrument.id, side, self.instrument.make_qty(quantity), time_in_force=TimeInForce.IOC, reduce_only=reduce_only)
        self.cache.add_order(order, None)
        return order

    def _limit(self, quantity=1, price=70000, tif=TimeInForce.GTC, reduce_only=False):
        order = self.factory.limit(self.instrument.id, OrderSide.BUY, self.instrument.make_qty(quantity), self.instrument.make_price(price), time_in_force=tif, reduce_only=reduce_only)
        self.cache.add_order(order, None)
        return order

    async def _submit(self, order) -> None:
        await self.client._submit_order(SimpleNamespace(order=order))

    def _fill(self, order, trade_id="t1", count="1.00", price="8.1000", order_id="v1") -> None:
        self.client._handle_ws_message({"type": "fill", "msg": {
            "trade_id": trade_id, "order_id": order_id, "client_order_id": order.client_order_id.value, "price": price,
            "count": count, "fee_cost": "0.0098", "is_taker": True, "ts_ms": 1000, "subaccount": 0}})

    def _user_order(self, order, fill_count, remaining, order_id="v1", reason="") -> None:
        self.client._handle_ws_message({"type": "user_order", "msg": {
            "order_id": order_id, "client_order_id": order.client_order_id.value, "fill_count": fill_count,
            "remaining_count": remaining, "last_update_reason": reason, "subaccount_number": 0}})

    # -- order parameters ----------------------------------------------------------------------

    async def test_market_buy_is_an_ioc_limit_at_the_touch_plus_the_slippage_cap(self) -> None:
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", BOOK)
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "0.00", "remaining_count": "1.00"})
        await self._submit(self._market())
        body = self.http.bodies("POST", "/margin/orders")[0]
        self.assertEqual((body["ticker"], body["side"], body["count"], body["time_in_force"]), ("KXBTCPERP1", "bid", "1", "immediate_or_cancel"))
        self.assertEqual(Decimal(body["price"]), Decimal("8.1611"))  # 8.0010 * 1.02, rounded up to the tick
        self.assertNotIn("reduce_only", body)

    async def test_market_sell_prices_from_the_best_bid_and_forwards_reduce_only(self) -> None:
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", BOOK)
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "1.00", "remaining_count": "0.00"})
        await self._submit(self._market(OrderSide.SELL, reduce_only=True))
        body = self.http.bodies("POST", "/margin/orders")[0]
        self.assertEqual(Decimal(body["price"]), Decimal("7.8400"))
        self.assertIs(body["reduce_only"], True)

    async def test_limit_price_goes_out_per_contract(self) -> None:
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "0.00", "remaining_count": "1.00"})
        await self._submit(self._limit(price=70000))
        self.assertEqual(Decimal(self.http.bodies("POST", "/margin/orders")[0]["price"]), Decimal("7.0000"))

    async def test_market_without_liquidity_is_denied_not_sent(self) -> None:
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", {"orderbook": {"bids": [], "asks": []}})
        await self._submit(self._market())
        self.assertEqual(self.names(), ["denied"])
        self.assertEqual(self.http.bodies("POST", "/margin/orders"), [])

    async def test_gtc_reduce_only_is_denied_with_the_reason(self) -> None:
        await self._submit(self._limit(reduce_only=True))
        self.assertEqual(self.names(), ["denied"])
        self.assertIn("IOC or FOK", self.events[0][1]["reason"])

    async def test_stop_orders_and_bad_client_ids_are_denied(self) -> None:
        stop = self.factory.stop_market(self.instrument.id, OrderSide.SELL, self.instrument.make_qty(1), self.instrument.make_price(70000))
        self.cache.add_order(stop, None)
        await self._submit(stop)
        self.assertEqual(self.names(), ["denied"])
        self.events.clear()
        with patch.object(execution_module, "_MAX_CLIENT_ORDER_ID", 3):
            await self._submit(self._limit())
        self.assertEqual(self.names(), ["denied"])

    # -- order state ---------------------------------------------------------------------------

    async def test_full_fill_ends_without_a_cancel_and_converts_price_and_fee(self) -> None:
        order = self._market()
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", BOOK)
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "1.00", "remaining_count": "0.00"})
        await self._submit(order)
        self._fill(order, price="8.1197")
        self.assertEqual(self.names(), ["submitted", "accepted", "filled"])
        filled = self.events[-1][1]
        self.assertEqual(filled["last_px"].as_decimal(), Decimal(81197))
        self.assertEqual(filled["commission"].currency.code, "USD")

    async def test_fill_before_the_rest_reply_accepts_once(self) -> None:
        order = self._limit()
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "1.00", "remaining_count": "0.00"})
        self.client._track_order(order)
        self._fill(order)
        await self._submit(order)
        self.assertEqual(self.names().count("accepted"), 1)
        self.assertEqual(self.names().count("canceled"), 0)

    async def test_ioc_remainder_is_canceled_only_after_its_fills_arrive(self) -> None:
        order = self._limit(quantity=3, tif=TimeInForce.IOC)
        with patch.object(self.client, "_recover_fills", lambda tracked: asyncio.sleep(0)):
            self._user_order(order, "1.00", "0.00")
            self.assertEqual(self.names(), ["accepted"])
        self._fill(order)
        self.assertEqual(self.names(), ["accepted", "filled", "canceled"])

    async def test_missing_fills_are_read_back_from_rest(self) -> None:
        order = self._limit()
        self.http.answer("GET", "/margin/fills", {"fills": [{
            "fill_id": "t9", "order_id": "v1", "ticker": "KXBTCPERP1", "price": "8.1000", "count": "1.00", "fees": "0.0098",
            "is_taker": True, "created_time": "2026-11-05T00:00:00Z"}]})
        with patch.object(execution_module, "_READ_LAG_SECS", 0):
            self._user_order(order, "1.00", "0.00")
            await asyncio.sleep(0.05)
        self.assertEqual(self.names(), ["accepted", "filled"])

    async def test_a_repeated_fill_counts_once(self) -> None:
        order = self._limit(quantity=2)
        self._fill(order, trade_id="same")
        self._fill(order, trade_id="same")
        self.assertEqual(self.names().count("filled"), 1)

    async def test_reduce_only_with_nothing_to_reduce_ends_in_a_rejection(self) -> None:
        # The venue answers 201 with both counts zero; a flatten waiting on this order must get an event.
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", BOOK)
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "0.00", "remaining_count": "0.00"})
        await self._submit(self._market(OrderSide.SELL, reduce_only=True))
        self.assertEqual(self.names(), ["submitted", "rejected"])

    async def test_ioc_that_misses_is_accepted_then_canceled(self) -> None:
        self.http.answer("GET", "/margin/markets/KXBTCPERP1/orderbook", BOOK)
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "0.00", "remaining_count": "0.00"})
        await self._submit(self._market())
        self.assertEqual(self.names(), ["submitted", "accepted", "canceled"])

    async def test_venue_refusal_is_a_rejection_with_its_text(self) -> None:
        self.http.answer("POST", "/margin/orders", KalshiRequestError("available_balance_too_low", status=400, code="available_balance_too_low"))
        await self._submit(self._limit())
        self.assertEqual(self.names(), ["submitted", "rejected"])
        self.assertIn("available_balance_too_low", self.events[-1][1]["reason"])

    async def test_lost_reply_resends_and_a_known_client_id_finds_the_live_order(self) -> None:
        order = self._limit()
        self.http.answer("POST", "/margin/orders", KalshiTransportError("timed out"),
                         KalshiRequestError("exists", status=409, code="order_already_exists"))
        self.http.answer("GET", "/margin/orders", {"orders": [{
            "order_id": "v1", "client_order_id": order.client_order_id.value, "fill_count": "0.00", "remaining_count": "1.00"}]})
        with patch.object(execution_module, "_READ_LAG_SECS", 0):
            await self._submit(order)
        self.assertEqual(self.names(), ["submitted", "accepted"])

    async def test_lost_reply_twice_stays_unresolved_rather_than_rejected(self) -> None:
        self.http.answer("POST", "/margin/orders", KalshiTransportError("timed out"))
        with patch.object(execution_module, "_READ_LAG_SECS", 0):
            await self._submit(self._limit())
        self.assertEqual(self.names(), ["submitted"])

    async def test_cancel_acknowledged_then_pushed_is_one_event(self) -> None:
        order = self._limit()
        self.http.answer("POST", "/margin/orders", {"order_id": "v1", "fill_count": "0.00", "remaining_count": "1.00"})
        await self._submit(order)
        self.http.answer("DELETE", "/margin/orders/v1", {"order_id": "v1", "reduced_by": "1.00"})
        await self.client._cancel(order.strategy_id, order.instrument_id, order.client_order_id, VenueOrderId("v1"))
        self._user_order(order, "0.00", "0.00", reason="Decrease")
        self.assertEqual(self.names(), ["submitted", "accepted", "canceled"])

    async def test_cancel_of_a_gone_order_is_refused(self) -> None:
        order = self._limit()
        self.http.answer("DELETE", "/margin/orders/v1", KalshiNotFoundError("gone", status=404))
        await self.client._cancel(order.strategy_id, order.instrument_id, order.client_order_id, VenueOrderId("v1"))
        self.assertEqual(self.names(), ["cancel_rejected"])

    async def test_amend_sends_the_total_quantity_and_venue_price(self) -> None:
        order = self._limit(quantity=1)
        self.cache.add_venue_order_id(order.client_order_id, VenueOrderId("v1"))
        self.http.answer("POST", "/margin/orders/v1/amend", {"order_id": "v1"})
        command = SimpleNamespace(client_order_id=order.client_order_id, venue_order_id=VenueOrderId("v1"), instrument_id=order.instrument_id,
                                  strategy_id=order.strategy_id, quantity=self.instrument.make_qty(2), price=self.instrument.make_price(71000))
        await self.client._modify_order(command)
        body = self.http.bodies("POST", "/margin/orders/v1/amend")[0]
        self.assertEqual((body["count"], Decimal(body["price"]), body["client_order_id"]), ("2", Decimal("7.1000"), order.client_order_id.value))
        self.assertEqual(self.names(), ["updated"])

    async def test_amend_refusal_is_a_modify_rejection(self) -> None:
        order = self._limit()
        self.http.answer("POST", "/margin/orders/v1/amend", KalshiRequestError("AMEND_ORDER_NO_OP", status=400))
        command = SimpleNamespace(client_order_id=order.client_order_id, venue_order_id=VenueOrderId("v1"), instrument_id=order.instrument_id,
                                  strategy_id=order.strategy_id, quantity=None, price=None)
        await self.client._modify_order(command)
        self.assertEqual(self.names(), ["modify_rejected"])

    # -- reports -------------------------------------------------------------------------------

    def test_status_comes_from_the_counts(self) -> None:
        one = Decimal(1)
        zero = Decimal(0)
        self.assertEqual(order_status_from_counts(zero, one, one), OrderStatus.ACCEPTED)
        self.assertEqual(order_status_from_counts(one, one, Decimal(2)), OrderStatus.PARTIALLY_FILLED)
        self.assertEqual(order_status_from_counts(one, zero, one), OrderStatus.FILLED)
        self.assertEqual(order_status_from_counts(one, zero, Decimal(3)), OrderStatus.CANCELED)
        self.assertEqual(order_status_from_counts(zero, zero, one), OrderStatus.CANCELED)

    def test_rounding_keeps_the_account_identity_with_margin_in_use(self) -> None:
        balance, margin = balances_from_kalshi({"account_equity": "4999.8964", "available_balance": "4998.7731",
                                                "initial_margin": "1.1233", "maintenance_margin": "0.9097"}, Currency.from_str("USD"))
        self.assertEqual(balance.total.as_decimal() - balance.locked.as_decimal(), balance.free.as_decimal())
        self.assertEqual(margin.initial.as_decimal(), Decimal("1.12"))

    def _lookup(self, venue_order_id=None, client_order_id=None) -> GenerateOrderStatusReport:
        return GenerateOrderStatusReport(instrument_id=self.instrument.id, client_order_id=client_order_id, venue_order_id=venue_order_id,
                                         command_id=UUID4(), ts_init=0)

    async def test_lookup_by_venue_id_reports_the_order(self) -> None:
        order = self._limit(quantity=3)
        self.http.answer("GET", "/margin/orders/v1", {"order": {
            "order_id": "v1", "client_order_id": order.client_order_id.value, "ticker": "KXBTCPERP1", "side": "bid", "price": "7.0000",
            "fill_count": "1.00", "remaining_count": "2.00", "created_time": "2026-11-05T00:00:00Z", "last_update_time": "2026-11-05T00:00:01Z"}})
        self.http.answer("GET", "/margin/fills", {"fills": [{"order_id": "v1", "count": "1.00", "price": "7.0000"}]})
        report = await self.client.generate_order_status_report(self._lookup(VenueOrderId("v1")))
        self.assertEqual(report.order_status, OrderStatus.PARTIALLY_FILLED)
        self.assertEqual((report.quantity.as_decimal(), report.filled_qty.as_decimal(), report.price.as_decimal()), (Decimal(3), Decimal(1), Decimal(70000)))
        self.assertEqual(report.avg_px, Decimal(70000))

    async def test_lookup_finds_a_client_id_by_listing_because_the_venue_cannot_filter_on_it(self) -> None:
        order = self._limit()
        self.http.answer("GET", "/margin/orders", {"orders": [
            {"order_id": "other", "client_order_id": "other", "ticker": "KXBTCPERP1", "fill_count": "0.00", "remaining_count": "1.00"},
            {"order_id": "v1", "client_order_id": order.client_order_id.value, "ticker": "KXBTCPERP1", "side": "bid", "price": "7.0000",
             "fill_count": "0.00", "remaining_count": "1.00"}]})
        report = await self.client.generate_order_status_report(self._lookup(client_order_id=order.client_order_id))
        self.assertEqual(report.venue_order_id, VenueOrderId("v1"))

    async def test_lookup_distinguishes_missing_order_from_failed_read(self) -> None:
        self.http.answer("GET", "/margin/orders/v1", KalshiNotFoundError("nf", status=404))
        self.assertIsNone(await self.client.generate_order_status_report(self._lookup(VenueOrderId("v1"))))
        self.http.answer("GET", "/margin/orders/v1", KalshiTransportError("down"))
        with self.assertRaises(KalshiTransportError):
            await self.client.generate_order_status_report(self._lookup(VenueOrderId("v1")))

    async def test_report_failures_propagate_without_becoming_empty(self) -> None:
        commands = (
            ("/margin/orders", self.client.generate_order_status_reports,
             GenerateOrderStatusReports(instrument_id=None, start=None, end=None, open_only=True, command_id=UUID4(), ts_init=0)),
            ("/margin/fills", self.client.generate_fill_reports,
             GenerateFillReports(instrument_id=None, venue_order_id=None, start=None, end=None, command_id=UUID4(), ts_init=0)),
            ("/margin/positions", self.client.generate_position_status_reports, self._positions()),
        )
        for path, method, command in commands:
            for error in (KalshiTransportError("timeout"), KalshiRequestError("denied", status=403)):
                with self.subTest(path=path, error=type(error).__name__):
                    self.http.answer("GET", path, error)
                    with self.assertRaises(type(error)) as caught:
                        await method(command)
                    self.assertIs(caught.exception, error)
            field = path.rsplit("/", 1)[-1]
            self.http.answer("GET", path, {field: []})
            self.assertEqual(await method(command), [])

    async def test_orders_with_fills_require_successful_average_read(self) -> None:
        self.http.answer("GET", "/margin/orders", {"orders": [{"fill_count": "1"}]})
        self.http.answer("GET", "/margin/fills", KalshiTransportError("fill read failed"))
        command = GenerateOrderStatusReports(instrument_id=None, start=None, end=None, open_only=True, command_id=UUID4(), ts_init=0)
        with self.assertRaises(KalshiTransportError):
            await self.client.generate_order_status_reports(command)

    async def test_partial_pages_and_page_limit_are_failures(self) -> None:
        # 不返回第一页的部分成功，也不把页数上限降级为空结果。
        self.http.answer("GET", "/margin/fills", {"fills": [], "cursor": "next"}, KalshiTransportError("page 2"))
        command = GenerateFillReports(instrument_id=None, venue_order_id=None, start=None, end=None, command_id=UUID4(), ts_init=0)
        with self.assertRaises(KalshiTransportError):
            await self.client.generate_fill_reports(command)
        self.http.answer("GET", "/margin/fills", {"fills": [], "cursor": "next"})
        with patch.object(execution_module, "_PAGE_LIMIT", 1):
            with self.assertRaises(KalshiTransportError):
                await self.client._read_pages("/margin/fills", "fills", {}, max_pages=execution_module._MAX_PAGES)

    async def test_mass_status_failure_resets_active_and_recovers(self) -> None:
        self.http.answer("GET", "/margin/orders", KalshiTransportError("timeout"))
        self.assertIsNone(await self.client.generate_mass_status())
        self.assertFalse(self.client.reconciliation_active)
        for path, field in (("/margin/orders", "orders"), ("/margin/fills", "fills"), ("/margin/positions", "positions")):
            self.http.answer("GET", path, {field: []})
        self.assertIsNotNone(await self.client.generate_mass_status())
        self.assertFalse(self.client.reconciliation_active)

    async def test_cancelled_mass_status_resets_active_flag(self) -> None:
        # 取消不转成成功空快照，且不能留下永久活动标记。
        with patch.object(self.client, "generate_order_status_reports", AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await self.client.generate_mass_status()
        self.assertFalse(self.client.reconciliation_active)

    async def test_unknown_filtered_instrument_is_not_an_empty_report(self) -> None:
        from nautilus_trader.model.identifiers import InstrumentId
        unknown = InstrumentId.from_str("UNKNOWN.KALSHI")
        with self.assertRaises(ValueError):
            await self.client.generate_position_status_reports(self._positions(unknown))
        command = GenerateOrderStatusReports(instrument_id=unknown, start=None, end=None, open_only=True, command_id=UUID4(), ts_init=0)
        with self.assertRaises(ValueError):
            await self.client.generate_order_status_reports(command)

    async def test_reports_replay_oldest_first_although_the_venue_lists_newest_first(self) -> None:
        def order(order_id: str, side: str, created: str) -> dict[str, Any]:
            return {"order_id": order_id, "client_order_id": order_id, "ticker": "KXBTCPERP1", "side": side, "price": "7.0000",
                    "fill_count": "1.00", "remaining_count": "0.00", "created_time": created, "last_update_time": created}

        def fill(fill_id: str, order_id: str, side: str, created: str) -> dict[str, Any]:
            return {"fill_id": fill_id, "order_id": order_id, "ticker": "KXBTCPERP1", "side": side, "price": "7.0000", "count": "1.00",
                    "fees": "0.0030", "is_taker": True, "created_time": created}

        self.http.answer("GET", "/margin/orders", {"orders": [order("close", "ask", "2026-11-05T01:46:00Z"), order("open", "bid", "2026-11-05T01:38:00Z")]})
        fills = [fill("t2", "close", "ask", "2026-11-05T01:46:00Z"), fill("t1", "open", "bid", "2026-11-05T01:38:00Z")]
        self.http.answer("GET", "/margin/fills", {"fills": fills})
        orders = await self.client.generate_order_status_reports(
            GenerateOrderStatusReports(instrument_id=self.instrument.id, start=None, end=None, open_only=False, command_id=UUID4(), ts_init=0),
        )
        self.assertEqual([report.venue_order_id.value for report in orders], ["open", "close"])
        reports = await self.client.generate_fill_reports(
            GenerateFillReports(instrument_id=self.instrument.id, venue_order_id=None, start=None, end=None, command_id=UUID4(), ts_init=0),
        )
        self.assertEqual([report.trade_id.value for report in reports], ["t1", "t2"])

    async def test_a_rest_fill_has_the_timestamp_of_its_push(self) -> None:
        self.http.answer("GET", "/margin/fills", {"fills": [{
            "fill_id": "t1", "order_id": "v1", "ticker": "KXBTCPERP1", "side": "ask", "price": "7.0000", "count": "1.00", "fees": "0.0030",
            "is_taker": True, "created_time": "1970-01-01T00:00:03.519067Z"}]})
        reports = await self.client.generate_fill_reports(
            GenerateFillReports(instrument_id=self.instrument.id, venue_order_id=None, start=None, end=None, command_id=UUID4(), ts_init=0),
        )
        self.assertEqual(reports[0].ts_event, 3_519 * 1_000_000)  # the push carries ts_ms=3519

    def _positions(self, instrument_id=None) -> GeneratePositionStatusReports:
        return GeneratePositionStatusReports(instrument_id=instrument_id, start=None, end=None, command_id=UUID4(), ts_init=0)

    async def test_positions_drop_the_zero_rows_the_venue_keeps(self) -> None:
        self.http.answer("GET", "/margin/positions", {"positions": [
            {"market_ticker": "KXBTCPERP1", "position": "-2.00", "entry_price": "8.1000"},
            {"market_ticker": "KXETHPERP1", "position": "0.00", "entry_price": "0.0000"}]})
        reports = await self.client.generate_position_status_reports(self._positions())
        self.assertEqual([(report.position_side, report.quantity.as_decimal()) for report in reports], [(PositionSide.SHORT, Decimal(2))])
        self.assertEqual(reports[0].avg_px_open, Decimal(81000))

    async def test_a_filtered_position_read_reports_flat(self) -> None:
        self.http.answer("GET", "/margin/positions", {"positions": []})
        reports = await self.client.generate_position_status_reports(self._positions(self.instrument.id))
        self.assertEqual([report.position_side for report in reports], [PositionSide.FLAT])

    async def test_available_balance_is_computed_for_the_account_state(self) -> None:
        self.http.answer("GET", "/margin/balance", {"subaccount_balances": [
            {"subaccount": 0, "account_equity": "100.00", "available_balance": "90.00", "initial_margin": "10", "maintenance_margin": "5"}]})
        await self.client._update_account_state()
        self.assertEqual(self.http.calls[-1][2], {"compute_available_balance": "true"})
        self.client.generate_account_state.assert_called_once()
