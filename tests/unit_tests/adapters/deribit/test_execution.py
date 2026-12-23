"""AlgoRover additions to the Deribit execution client: single-order lookup and fill delivery."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
import unittest

from nautilus_trader.adapters.deribit import execution as execution_module
from nautilus_trader.adapters.deribit.config import DeribitExecClientConfig
from nautilus_trader.adapters.deribit.execution import DeribitExecutionClient
from nautilus_trader.adapters.deribit.providers import DeribitInstrumentProvider
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.model.currencies import USDC
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TriggerType
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import OrderListId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.model.orders import OrderList
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


INSTRUMENT_ID = InstrumentId.from_str("BTC_USDC-PERPETUAL.DERIBIT")
ACCOUNT_ID = AccountId("DERIBIT-master")


def _instrument() -> CryptoPerpetual:
    return CryptoPerpetual(
        instrument_id=INSTRUMENT_ID, raw_symbol=Symbol("BTC_USDC-PERPETUAL"),
        base_currency=Currency.from_str("BTC"), quote_currency=USDC, settlement_currency=USDC,
        is_inverse=False, price_precision=1, size_precision=4,
        price_increment=Price.from_str("0.1"), size_increment=Quantity.from_str("0.0001"),
        min_quantity=Quantity.from_str("0.0001"), multiplier=Quantity.from_int(1),
        margin_init=Decimal(0), margin_maint=Decimal(0),
        maker_fee=Decimal("0.00015"), taker_fee=Decimal("0.00035"), ts_event=0, ts_init=0,
    )


def _status_report(client_order_id: str | None, venue_order_id: str, status=OrderStatus.CANCELED) -> OrderStatusReport:
    return OrderStatusReport(
        account_id=ACCOUNT_ID, instrument_id=INSTRUMENT_ID,
        client_order_id=ClientOrderId(client_order_id) if client_order_id else None,
        venue_order_id=VenueOrderId(venue_order_id), order_side=OrderSide.BUY, order_type=OrderType.LIMIT,
        time_in_force=TimeInForce.GTC, order_status=status, quantity=Quantity.from_str("0.0010"),
        filled_qty=Quantity.from_str("0.0000"), report_id=UUID4(), ts_accepted=1, ts_last=2, ts_init=3,
        price=Price.from_str("50000.0"),
    )


class DeribitExecutionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        clock = LiveClock()
        self.instrument = _instrument()
        self.cache = TestComponentStubs.cache()
        self.cache.add_instrument(self.instrument)
        self.http = MagicMock()
        self.http.request_order_status_reports = AsyncMock(return_value=[])
        self.http.request_order_status_report = AsyncMock(return_value=None)
        provider = DeribitInstrumentProvider(client=self.http)
        with patch.object(execution_module.nautilus_pyo3.DeribitWebSocketClient, "with_credentials",
                          return_value=MagicMock()):
            self.client = DeribitExecutionClient(
                loop=asyncio.get_running_loop(),
                http_client=self.http,  # type: ignore[arg-type]
                msgbus=MessageBus(TestIdStubs.trader_id(), clock),
                cache=self.cache,
                clock=clock,
                instrument_provider=provider,
                config=DeribitExecClientConfig(api_key="key", api_secret="secret"),
                name=None,
            )
        self.fills: list[dict[str, Any]] = []
        self.client.generate_order_filled = lambda **kwargs: self.fills.append(kwargs)
        self.client._send_fill_report = MagicMock()
        self.factory = OrderFactory(TestIdStubs.trader_id(), StrategyId("S-001"), clock)

    def _order(self):
        order = self.factory.limit(INSTRUMENT_ID, OrderSide.BUY, Quantity.from_str("0.0010"),
                                   Price.from_str("50000.0"))
        self.cache.add_order(order, None)
        return order

    def _lookup(self, client_order_id=None, venue_order_id=None):
        return self.client.generate_order_status_report(GenerateOrderStatusReport(
            instrument_id=INSTRUMENT_ID, client_order_id=client_order_id, venue_order_id=venue_order_id,
            command_id=UUID4(), ts_init=0))

    # --- single-order lookup -------------------------------------------------------------------

    async def test_an_open_order_is_found_without_reading_the_history(self) -> None:
        order = self._order()
        report = _status_report(order.client_order_id.value, "USDC-1", OrderStatus.ACCEPTED)
        self.http.request_order_status_reports.return_value = [report]
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            found = await self._lookup(order.client_order_id)
        self.assertIs(found, report)
        self.assertEqual([call.kwargs["open_only"] for call in self.http.request_order_status_reports.await_args_list],
                         [True])
        self.assertEqual(str(self.http.request_order_status_reports.await_args.kwargs["instrument_id"]),
                         "BTC_USDC-PERPETUAL.DERIBIT")

    async def test_a_closed_order_is_found_in_the_history_by_its_label(self) -> None:
        order = self._order()
        report = _status_report(order.client_order_id.value, "USDC-2")
        other = _status_report("O-OTHER", "USDC-3")
        self.http.request_order_status_reports.side_effect = [[other], [other, report]]
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            found = await self._lookup(order.client_order_id)
        self.assertIs(found, report)
        self.assertEqual([call.kwargs["open_only"] for call in self.http.request_order_status_reports.await_args_list],
                         [True, False])

    async def test_the_cached_venue_order_id_matches_an_order_without_a_label(self) -> None:
        order = self._order()
        self.cache.add_venue_order_id(order.client_order_id, VenueOrderId("USDC-4"))
        report = _status_report(None, "USDC-4")
        self.http.request_order_status_reports.side_effect = [[], [report]]
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            self.assertIs(await self._lookup(order.client_order_id), report)

    async def test_an_unlisted_order_remains_unknown(self) -> None:
        with (
            patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value),
            self.assertRaisesRegex(RuntimeError, "unknown"),
        ):
            await self._lookup(ClientOrderId("O-NEVER-SENT"))
        self.assertEqual(self.http.request_order_status_reports.await_count, 2)

    async def test_report_failures_do_not_become_empty_successes(self) -> None:
        # 对账的三个读取入口都必须保留未知状态,不能把异常改成空仓/无单。
        command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=True, log_receipt_level=LogLevel.INFO)
        for name in ("order_status", "position_status", "fill"):
            with self.subTest(report=name):
                setattr(self.http, f"request_{name}_reports", AsyncMock(side_effect=RuntimeError("read failed")))
                with self.assertRaisesRegex(RuntimeError, "read failed"):
                    await getattr(self.client, f"generate_{name}_reports")(command)

    async def test_scoped_periodic_reports_query_only_missing_cached_orders(self) -> None:
        order = self._order()
        order.apply(TestEventStubs.order_accepted(order=order, venue_order_id=VenueOrderId("USDC-4")))
        self.client._config = SimpleNamespace(report_instrument_ids=(str(INSTRUMENT_ID),))
        self.client.reconciliation_active = False
        report = _status_report(order.client_order_id.value, "USDC-4", OrderStatus.FILLED)
        self.http.request_order_status_report = AsyncMock(return_value=report)
        command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=False,
                                  log_receipt_level=LogLevel.INFO)
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            reports = await self.client.generate_order_status_reports(command)
        self.assertEqual(reports, [report])
        # 正常周期只读全账户当前挂单,缺失的本地订单走单笔查询,不扫描全档。
        self.assertEqual([c.kwargs["open_only"] for c in self.http.request_order_status_reports.await_args_list], [True])
        self.http.request_order_status_report.assert_awaited_once()

    async def test_recent_cancelled_order_is_still_checked_for_missed_fills(self) -> None:
        order = self._order()
        order.apply(TestEventStubs.order_accepted(order=order, venue_order_id=VenueOrderId("USDC-4")))
        order.apply(TestEventStubs.order_canceled(order=order))
        self.client._config = SimpleNamespace(report_instrument_ids=(str(INSTRUMENT_ID),))
        self.client.reconciliation_active = False
        report = _status_report(order.client_order_id.value, "USDC-4", OrderStatus.CANCELED)
        self.http.request_order_status_report = AsyncMock(return_value=report)
        command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=False,
                                  log_receipt_level=LogLevel.INFO)
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            self.assertEqual(await self.client.generate_order_status_reports(command), [report])
        self.http.request_order_status_report.assert_awaited_once()

    async def test_periodic_archive_without_label_matches_the_known_venue_id(self) -> None:
        order = self._order()
        order.apply(TestEventStubs.order_accepted(order=order, venue_order_id=VenueOrderId("USDC-4")))
        self.client._config = SimpleNamespace(report_instrument_ids=(str(INSTRUMENT_ID),))
        self.client.reconciliation_active = False
        report = _status_report(None, "USDC-4", OrderStatus.CANCELED)
        self.http.request_order_status_reports.side_effect = [[], [report]]
        command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=False,
                                  log_receipt_level=LogLevel.INFO)
        with patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value):
            self.assertEqual(await self.client.generate_order_status_reports(command), [report])

    async def test_a_nonempty_conflicting_label_is_not_accepted(self) -> None:
        self.http.request_order_status_report.return_value = _status_report("O-OTHER", "USDC-4")
        with (
            patch.object(execution_module.OrderStatusReport, "from_pyo3", side_effect=lambda value: value),
            self.assertRaisesRegex(RuntimeError, "identity"),
        ):
            await self._lookup(ClientOrderId("O-MINE"), VenueOrderId("USDC-4"))

    async def test_local_unsent_and_fully_accounted_orders_need_no_periodic_query(self) -> None:
        for filled in (False, True):
            with self.subTest(filled=filled):
                order = self._order()
                if filled:
                    order.apply(TestEventStubs.order_accepted(order=order, venue_order_id=VenueOrderId("USDC-4")))
                    order.apply(OrderFilled.from_dict(self._filled(order, "USDC-DONE", venue_order_id="USDC-4").to_dict()))
                self.client._config = SimpleNamespace(report_instrument_ids=(str(INSTRUMENT_ID),))
                self.client.reconciliation_active = False
                self.http.request_order_status_reports.reset_mock()
                self.http.request_order_status_report.reset_mock()
                command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=False,
                                          log_receipt_level=LogLevel.INFO)
                self.assertEqual(await self.client.generate_order_status_reports(command), [])
                self.http.request_order_status_report.assert_not_awaited()
                self.assertEqual([c.kwargs["open_only"] for c in self.http.request_order_status_reports.await_args_list], [True])

    async def test_scoped_startup_and_fill_history_keep_the_declared_instruments(self) -> None:
        self.client._config = SimpleNamespace(report_instrument_ids=(str(INSTRUMENT_ID),))
        self.client.reconciliation_active = True
        self.http.request_fill_reports = AsyncMock(return_value=[])
        command = SimpleNamespace(instrument_id=None, start=None, end=None, open_only=False,
                                  log_receipt_level=LogLevel.INFO)
        await self.client.generate_order_status_reports(command)
        calls = self.http.request_order_status_reports.await_args_list
        self.assertEqual([(str(c.kwargs["instrument_id"]), c.kwargs["open_only"]) for c in calls],
                         [("None", True), (str(INSTRUMENT_ID), False)])
        await self.client.generate_fill_reports(command)
        self.assertEqual(str(self.http.request_fill_reports.await_args.kwargs["instrument_id"]), str(INSTRUMENT_ID))

    async def test_stop_amendments_keep_price_and_trigger_units(self) -> None:
        for stop_limit in (False, True):
            with self.subTest(stop_limit=stop_limit):
                kwargs = {"trigger_price": Price.from_str("49000.0")}
                if stop_limit:
                    kwargs["price"] = Price.from_str("48900.0")
                order = (self.factory.stop_limit if stop_limit else self.factory.stop_market)(
                    INSTRUMENT_ID, OrderSide.SELL, Quantity.from_str("0.0010"), **kwargs)
                self.cache.add_order(order, None)
                order.apply(TestEventStubs.order_accepted(order=order, venue_order_id=VenueOrderId("USDC-STOP")))
                self.client._ws_client.modify_order = AsyncMock()
                self.client.generate_order_modify_rejected = MagicMock()
                command = SimpleNamespace(client_order_id=order.client_order_id, quantity=Quantity.from_str("0.0005"),
                                          price=None, trigger_price=Price.from_str("48000.0"))
                await self.client._modify_order(command)
                sent = self.client._ws_client.modify_order.await_args.kwargs
                self.assertEqual(str(sent["quantity"]), "0.0005")
                self.assertEqual(str(sent["trigger_price"]), "48000.0")
                self.assertEqual(str(sent["price"]) if stop_limit else sent["price"], "48900.0" if stop_limit else None)
                self.client.generate_order_modify_rejected.assert_not_called()

    async def test_a_failed_read_raises_instead_of_reporting_the_order_absent(self) -> None:
        self.http.request_order_status_reports.side_effect = RuntimeError("Deribit HTTP 502")
        with self.assertRaises(RuntimeError):
            await self._lookup(ClientOrderId("O-1"))

    # --- submission ----------------------------------------------------------------------------

    async def test_order_list_submits_stop_market_and_limit_protection(self) -> None:
        quantity = Quantity.from_str("0.0010")
        stop_loss = self.factory.stop_market(
            INSTRUMENT_ID,
            OrderSide.SELL,
            quantity,
            trigger_price=Price.from_str("49000.0"),
            trigger_type=TriggerType.LAST_PRICE,
            reduce_only=True,
        )
        take_profit = self.factory.limit(
            INSTRUMENT_ID,
            OrderSide.SELL,
            quantity,
            price=Price.from_str("51000.0"),
            reduce_only=True,
        )
        command = SubmitOrderList(
            trader_id=stop_loss.trader_id,
            strategy_id=stop_loss.strategy_id,
            order_list=OrderList(OrderListId("L-1"), [stop_loss, take_profit]),
            command_id=UUID4(),
            ts_init=0,
        )
        self.client._ws_client.submit_order = AsyncMock()
        self.client.generate_order_rejected = MagicMock()

        await self.client._submit_order_list(command)

        self.client.generate_order_rejected.assert_not_called()
        self.assertEqual(self.client._ws_client.submit_order.await_count, 2)
        stop_payload, limit_payload = (
            call.kwargs for call in self.client._ws_client.submit_order.await_args_list
        )
        self.assertEqual(stop_payload["client_order_id"].value, stop_loss.client_order_id.value)
        self.assertEqual(str(stop_payload["order_type"]), "STOP_MARKET")
        self.assertIsNone(stop_payload["price"])
        self.assertEqual(str(stop_payload["trigger_price"]), "49000.0")
        self.assertTrue(stop_payload["reduce_only"])
        self.assertEqual(limit_payload["client_order_id"].value, take_profit.client_order_id.value)
        self.assertEqual(str(limit_payload["order_type"]), "LIMIT")
        self.assertEqual(str(limit_payload["price"]), "51000.0")
        self.assertIsNone(limit_payload["trigger_price"])
        self.assertTrue(limit_payload["reduce_only"])

    async def test_market_orders_are_sent_without_time_in_force(self) -> None:
        self.client._ws_client.submit_order = AsyncMock()
        self.client.generate_order_submitted = MagicMock()
        market = self.factory.market(INSTRUMENT_ID, OrderSide.BUY, Quantity.from_str("0.0010"),
                                     time_in_force=TimeInForce.IOC)
        limit = self._order()
        self.cache.add_order(market, None)
        for order in (market, limit):
            await self.client._submit_order(SimpleNamespace(order=order))
        sent = [call.kwargs for call in self.client._ws_client.submit_order.await_args_list]
        self.assertIsNone(sent[0]["time_in_force"])
        self.assertEqual(str(sent[1]["time_in_force"]), "GTC")
        self.assertEqual(sent[1]["client_order_id"].value, limit.client_order_id.value)

    # --- fills ---------------------------------------------------------------------------------

    def _filled(self, order, trade_id: str, venue_order_id: str = "USDC-9", qty: str = "0.0010", commission=True):
        event = OrderFilled(
            trader_id=TestIdStubs.trader_id(), strategy_id=order.strategy_id, instrument_id=INSTRUMENT_ID,
            client_order_id=order.client_order_id, venue_order_id=VenueOrderId(venue_order_id),
            account_id=ACCOUNT_ID, trade_id=TradeId(trade_id), position_id=None, order_side=order.side,
            order_type=order.order_type, last_qty=Quantity.from_str(qty), last_px=Price.from_str("50000.0"),
            currency=USDC, commission=Money(Decimal("0.0175"), USDC), liquidity_side=LiquiditySide.MAKER,
            event_id=UUID4(), ts_event=5, ts_init=6,
        )
        values = OrderFilled.to_dict(event)
        if not commission:
            values["commission"] = None
        return SimpleNamespace(client_order_id=SimpleNamespace(value=order.client_order_id.value),
                               to_dict=lambda: dict(values))

    def _fill_report(self, order, trade_id: str, venue_order_id: str = "USDC-9") -> FillReport:
        return FillReport(
            account_id=ACCOUNT_ID, instrument_id=INSTRUMENT_ID, venue_order_id=VenueOrderId(venue_order_id),
            trade_id=TradeId(trade_id), order_side=order.side, last_qty=Quantity.from_str("0.0010"),
            last_px=Price.from_str("50000.0"), commission=Money(Decimal("0.0175"), USDC),
            liquidity_side=LiquiditySide.MAKER, report_id=UUID4(), ts_event=5, ts_init=6,
            client_order_id=order.client_order_id,
        )

    async def test_order_filled_events_are_delivered_once_per_trade(self) -> None:
        order = self._order()
        with patch.object(execution_module.nautilus_pyo3, "OrderFilled", SimpleNamespace):
            # The order response and the user.trades channel both report the trade.
            self.client._handle_ws_message(self._filled(order, "USDC-100"))
            self.client._handle_ws_message(self._filled(order, "USDC-100"))
            self.client._handle_ws_message(self._filled(order, "USDC-101", qty="0.0005"))
        self.assertEqual([(str(fill["trade_id"]), str(fill["last_qty"])) for fill in self.fills],
                         [("USDC-100", "0.0010"), ("USDC-101", "0.0005")])
        self.assertEqual(self.fills[0]["client_order_id"], order.client_order_id)
        self.assertEqual(self.fills[0]["commission"], Money(Decimal("0.0175"), USDC))

    async def test_a_missing_commission_becomes_zero_in_the_quote_currency(self) -> None:
        order = self._order()
        self.client._handle_order_filled(self._filled(order, "USDC-102", commission=False))
        self.assertEqual(self.fills[0]["commission"], Money(0, USDC))

    async def test_a_fill_report_of_an_already_delivered_trade_is_skipped(self) -> None:
        order = self._order()
        self.client._handle_order_filled(self._filled(order, "USDC-103"))
        with patch.object(execution_module.FillReport, "from_pyo3", side_effect=lambda value: value):
            self.client._handle_fill_report(self._fill_report(order, "USDC-103"))
            self.client._handle_fill_report(self._fill_report(order, "USDC-104"))
        self.assertEqual([str(fill["trade_id"]) for fill in self.fills], ["USDC-103", "USDC-104"])

    async def test_the_same_trade_id_on_another_venue_order_is_a_distinct_fill(self) -> None:
        order = self._order()
        self.client._handle_order_filled(self._filled(order, "USDC-105", venue_order_id="USDC-9"))
        self.client._handle_order_filled(self._filled(order, "USDC-105", venue_order_id="USDC-10"))
        self.assertEqual(len(self.fills), 2)

    async def test_a_fill_before_instrument_recovery_is_delivered_on_replay(self) -> None:
        # 先收到成交、后恢复合约缓存时,第一次处理失败不能消耗成交去重标记。
        order = self._order()
        report = self._fill_report(order, "USDC-RECOVERY")
        self.cache.reset()
        self.cache.add_order(order, None)
        with patch.object(execution_module.FillReport, "from_pyo3", side_effect=lambda value: value):
            self.client._handle_fill_report(report)
            self.assertEqual(self.fills, [])
            self.cache.add_instrument(self.instrument)
            self.client._handle_fill_report(report)
            self.client._handle_fill_report(report)
        self.assertEqual([str(fill["trade_id"]) for fill in self.fills], ["USDC-RECOVERY"])

    async def test_native_order_filled_event_is_decoded(self) -> None:
        # 使用真实 PyO3 事件跨过 Rust/Python 字典边界,避免只验证测试替身。
        order = self._order()
        msg = nautilus_pyo3.OrderFilled.from_dict(self._filled(order, "USDC-NATIVE").to_dict())
        self.client._handle_ws_message(msg)
        self.assertEqual([str(fill["trade_id"]) for fill in self.fills], ["USDC-NATIVE"])

    async def test_a_trade_already_applied_to_the_order_is_skipped_after_a_restart(self) -> None:
        # A restarted node reloads the order with its fills; a replayed trade must not fill it again.
        order = self._order()
        order.apply(TestEventStubs.order_submitted(order))
        order.apply(TestEventStubs.order_accepted(order, venue_order_id=VenueOrderId("USDC-9")))
        order.apply(TestEventStubs.order_filled(order, self.instrument, trade_id=TradeId("USDC-106"),
                                                last_qty=Quantity.from_str("0.0005")))
        self.client._handle_order_filled(self._filled(order, "USDC-106", qty="0.0005"))
        self.assertEqual(self.fills, [])

    async def test_the_memory_of_delivered_trades_is_bounded(self) -> None:
        with patch.object(execution_module, "_EMITTED_TRADES_LIMIT", 2):
            for trade in ("A", "B", "C"):
                self.assertTrue(self.client._first_fill(VenueOrderId("USDC-1"), TradeId(trade)))
            self.assertEqual(list(self.client._emitted_trades), [("USDC-1", "B"), ("USDC-1", "C")])
            self.assertFalse(self.client._first_fill(VenueOrderId("USDC-1"), TradeId("C")))


if __name__ == "__main__":
    unittest.main()
