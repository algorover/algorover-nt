"""Offline LighterExecutionClient tests (fake PyO3 HTTP/WS clients, no network, no credentials)."""

from __future__ import annotations

import asyncio
import unittest
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from itertools import product
from typing import Any
from unittest.mock import patch

from nautilus_trader.accounting.accounts.margin import MarginAccount
from nautilus_trader.adapters.lighter import execution as execution_module
from nautilus_trader.adapters.lighter.config import LighterExecClientConfig
from nautilus_trader.adapters.lighter.execution import LighterExecutionClient
from nautilus_trader.adapters.lighter.execution import best_prices_from_deltas
from nautilus_trader.adapters.lighter.execution import lighter_app_error
from nautilus_trader.adapters.lighter.execution import lighter_order_denial_reason
from nautilus_trader.adapters.lighter.ids import derive_client_order_index
from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.config import StrategyConfig
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_engine import LiveExecutionEngine
from nautilus_trader.model.currencies import BTC
from nautilus_trader.model.currencies import USDC
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.events import OrderAccepted
from nautilus_trader.model.events import OrderCanceled
from nautilus_trader.model.events import OrderCancelRejected
from nautilus_trader.model.events import OrderDenied
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.events import OrderRejected
from nautilus_trader.model.events import OrderSubmitted
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import OrderListId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.model.orders import OrderList
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs
from nautilus_trader.trading.strategy import Strategy


BTC_PERP_ID = InstrumentId.from_str("BTC-PERP.LIGHTER")
ACCOUNT_INDEX = 123_456


def btc_perp() -> CryptoPerpetual:
    return CryptoPerpetual(
        instrument_id=BTC_PERP_ID,
        raw_symbol=Symbol("BTC"),
        base_currency=BTC,
        quote_currency=USDC,
        settlement_currency=USDC,
        is_inverse=False,
        price_precision=1,
        price_increment=Price.from_str("0.1"),
        size_precision=5,
        size_increment=Quantity.from_str("0.00001"),
        max_quantity=None,
        min_quantity=Quantity.from_str("0.00020"),
        max_notional=None,
        min_notional=Money(10, USDC),
        max_price=None,
        min_price=None,
        margin_init=Decimal("0.05"),
        margin_maint=Decimal("0.03"),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=0,
    )


class FakeHttpClient:
    """
    Stands in for ``nautilus_pyo3.LighterHttpClient``; records calls.
    """

    def __init__(self) -> None:
        self.account_index = ACCOUNT_INDEX
        self.has_credentials = True
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self.submit_error: Exception | None = None
        self.approval_error: Exception | None = None
        self.book_error: Exception | None = RuntimeError("offline")
        self.cancel_error: Exception | None = None
        self.lookup_error: Exception | None = None
        self.lookup_report: OrderStatusReport | None = None
        self.fills: list[FillReport] = []
        self.order_reports: list[OrderStatusReport] = []
        self.cancel_tx_status: dict | None = None

    def auth_token(self) -> str:
        return "token"

    def cache_instrument(self, instrument: Any) -> None:
        self.calls.append(("cache_instrument", {}))

    def market_index(self, instrument_id: Any) -> int:
        return 1

    async def refresh_nonce(self) -> int:
        self.calls.append(("refresh_nonce", {}))
        return 10

    async def submit_integrator_approval(self) -> str:
        self.calls.append(("submit_integrator_approval", {}))
        if self.approval_error is not None:
            raise self.approval_error
        return "0xapproval"

    async def submit_order(self, **kwargs: Any) -> str:
        self.calls.append(("submit_order", kwargs))
        if self.submit_error is not None:
            raise self.submit_error
        return "0xcreate"

    async def cancel_order(self, instrument_id: Any, venue_order_id: Any) -> str:
        self.calls.append(("cancel_order", {"venue_order_id": str(venue_order_id)}))
        if self.cancel_error is not None:
            raise self.cancel_error
        return "0xcancel"

    async def request_order_book_snapshot(self, instrument_id: Any, limit: int) -> Any:
        raise self.book_error  # type: ignore[misc]

    async def request_tx_status(self, tx_hash: str) -> dict | None:
        return self.cancel_tx_status if tx_hash == "0xcancel" else None

    async def request_order_status_report(self, *args: Any) -> Any:
        self.calls.append(("lookup_order", {}))
        await asyncio.sleep(0)
        if self.lookup_error is not None:
            raise self.lookup_error
        return self.lookup_report.to_pyo3() if self.lookup_report is not None else None

    async def request_fill_reports(self, *args: Any) -> list[Any]:
        self.calls.append(("lookup_fills", {}))
        return [report.to_pyo3() for report in self.fills]

    async def request_order_status_reports(self, *args: Any) -> list[Any]:
        return [report.to_pyo3() for report in self.order_reports]


class FakeWsClient:
    url = "wss://fake/stream"

    def __init__(self) -> None:
        self.callback: Any = None
        self.calls: list[str] = []
        self.client: LighterExecutionClient | None = None

    def cache_instrument(self, market_index: int, instrument: Any) -> None:
        self.calls.append("cache_instrument")

    async def connect(self, loop: Any, callback: Any) -> None:
        self.callback = callback
        self.calls.append("connect")

    async def set_execution_context(self, account_id: Any, account_index: int) -> None:
        self.calls.append("set_execution_context")

    async def subscribe_account_streams(self, account_index: int, token: str) -> None:
        self.calls.append("subscribe_account_streams")
        for stream in ("orders", "trades", "positions", "assets", "user_stats"):
            self.callback(("account_stream_ready", stream))
        assert self.client is not None
        self.callback(("positions_snapshot", [], True))
        self.client._handle_account_state(
            TestEventStubs.margin_account_state(account_id=self.client.account_id),
        )

    async def close(self) -> None:
        self.calls.append("close")


class LighterExecutionClientTests(unittest.TestCase):
    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.clock = LiveClock()
        self.msgbus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=self.clock)
        self.cache = Cache(database=None)
        self.instrument = btc_perp()
        self.cache.add_instrument(self.instrument)
        self.events: list[Any] = []
        self.msgbus.register(endpoint="ExecEngine.process", handler=self._process)
        self.msgbus.register(endpoint="Portfolio.update_account", handler=self.events.append)
        self.http = FakeHttpClient()
        self.ws = FakeWsClient()
        self.client = self._make_client(LighterExecClientConfig())
        self.client._handle_control(("positions_snapshot", [], True))

    def tearDown(self) -> None:
        pending = asyncio.all_tasks(self.loop)
        for task in pending:
            task.cancel()
        if pending:
            self.loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
        self.loop.close()

    def _make_client(self, config: LighterExecClientConfig) -> LighterExecutionClient:
        provider = LighterInstrumentProvider(client=self.http)
        provider.add(self.instrument)
        provider._market_indices[BTC_PERP_ID] = 1
        client = LighterExecutionClient(
            loop=self.loop,
            client=self.http,
            ws_client=self.ws,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
            instrument_provider=provider,
            config=config,
        )
        self.ws.client = client
        return client

    def _process(self, event: Any) -> None:
        self.events.append(event)
        order = self.cache.order(event.client_order_id)
        if order is not None:
            order.apply(event)
            self.cache.update_order(order)

    def _run(self, coro: Any) -> Any:
        return self.loop.run_until_complete(coro)

    def _order(self, order_type: OrderType = OrderType.LIMIT, reduce_only: bool = False) -> Any:
        if order_type == OrderType.MARKET:
            order = TestExecStubs.market_order(
                instrument=self.instrument,
                order_side=OrderSide.BUY,
                quantity=Quantity.from_str("0.01000"),
            )
        else:
            order = TestExecStubs.limit_order(
                instrument=self.instrument,
                order_side=OrderSide.SELL,
                price=Price.from_str("60000.0"),
                quantity=Quantity.from_str("0.01000"),
                reduce_only=reduce_only,
            )
        self.cache.add_order(order)
        return order

    def _submit(self, order: Any, params: dict | None = None) -> None:
        command = SubmitOrder(
            trader_id=order.trader_id,
            strategy_id=order.strategy_id,
            order=order,
            command_id=UUID4(),
            ts_init=0,
            params=params,
        )
        self._run(self.client._submit_order(command))

    def _status_report(
        self,
        client_order_id: str | None,
        status: OrderStatus,
        filled: str = "0.00000",
    ) -> OrderStatusReport:
        return OrderStatusReport(
            account_id=self.client.account_id,
            instrument_id=BTC_PERP_ID,
            client_order_id=ClientOrderId(client_order_id) if client_order_id else None,
            venue_order_id=VenueOrderId("281474976710657"),
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=status,
            quantity=Quantity.from_str("0.01000"),
            filled_qty=Quantity.from_str(filled),
            report_id=UUID4(),
            ts_accepted=1,
            ts_last=2,
            ts_init=3,
            price=Price.from_str("60000.0"),
        )

    def _event_types(self) -> list[type]:
        return [type(e) for e in self.events]

    # -- tests ------------------------------------------------------------------------------------

    def test_account_id_uses_account_index(self) -> None:
        assert self.client.account_id == AccountId(f"LIGHTER-{ACCOUNT_INDEX}")

    def test_connect_waits_for_streams_and_submits_integrator_approval(self) -> None:
        self.client = self._make_client(
            LighterExecClientConfig(
                integrator_attribution=True,
                submit_integrator_approval=True,
            )
        )
        self._run(self.client._connect())
        names = [name for name, _ in self.http.calls]
        assert "refresh_nonce" in names
        assert "submit_integrator_approval" in names
        assert self.ws.calls[-3:] == [
            "connect",
            "set_execution_context",
            "subscribe_account_streams",
        ]
        self._run(self.client._disconnect())

    def test_connect_skips_approval_when_attribution_disabled(self) -> None:
        self.client = self._make_client(LighterExecClientConfig(integrator_attribution=False))
        self._run(self.client._connect())
        assert "submit_integrator_approval" not in [n for n, _ in self.http.calls]
        self._run(self.client._disconnect())

    def test_connect_fails_when_integrator_not_approved(self) -> None:
        self.client = self._make_client(
            LighterExecClientConfig(
                integrator_attribution=True,
                submit_integrator_approval=True,
            )
        )
        self.http.approval_error = ValueError("Lighter sendTx rejected: venue error 21149: x")
        with self.assertRaises(RuntimeError):  # noqa: PT027 - 支持标准库独立测试入口
            self._run(self.client._connect())

    def test_connect_tolerates_other_approval_failures(self) -> None:
        self.client = self._make_client(
            LighterExecClientConfig(
                integrator_attribution=True,
                submit_integrator_approval=True,
            )
        )
        self.http.approval_error = ValueError("Lighter sendTx rejected: venue error 62007: x")
        self._run(self.client._connect())
        self._run(self.client._disconnect())

    def test_submit_limit_forwards_reduce_only_and_client_order_index(self) -> None:
        order = self._order(reduce_only=True)
        self._submit(order)
        _, kwargs = next(c for c in self.http.calls if c[0] == "submit_order")
        assert kwargs["client_order_index"] == derive_client_order_index(order.client_order_id)
        assert kwargs["reduce_only"]
        assert str(kwargs["price"]) == "60000.0"
        assert OrderSubmitted in self._event_types()
        assert OrderRejected not in self._event_types()

    def _assert_conditional_contract(
        self, order_type: str, factory_method: str, *, limit: bool
    ) -> None:
        # 离线核对 Python→原生接口边界, 不代表签名后 wire 数据或测试网触发成交。
        factory = OrderFactory(TestIdStubs.trader_id(), TestIdStubs.strategy_id(), self.clock)
        # 条件市价单在场所上用 IOC 表示触发后的执行，Nautilus IOC 由本地拒绝。
        tifs = (TimeInForce.GTC, TimeInForce.GTD)
        if limit:
            tifs = (*tifs, TimeInForce.IOC)
        for side, reduce_only, tif in product(
            (OrderSide.BUY, OrderSide.SELL),
            (False, True),
            tifs,
        ):
            with self.subTest(order_type=order_type, side=side, reduce_only=reduce_only, tif=tif):
                kwargs = {
                    "instrument_id": BTC_PERP_ID,
                    "order_side": side,
                    "quantity": Quantity.from_str("0.01000"),
                    "trigger_price": Price.from_str("61000.0"),
                    "time_in_force": tif,
                    "reduce_only": reduce_only,
                }
                if limit:
                    kwargs["price"] = Price.from_str("61001.0")
                if tif == TimeInForce.GTD:
                    kwargs["expire_time"] = datetime(2100, 1, 1, tzinfo=UTC)
                order = getattr(factory, factory_method)(**kwargs)
                self.cache.add_order(order)
                count_before = sum(name == "submit_order" for name, _ in self.http.calls)
                self._submit(order, params={"market_order_slippage_bps": 25})
                calls = [params for name, params in self.http.calls if name == "submit_order"]
                assert len(calls) == count_before + 1
                forwarded = calls[-1]
                assert forwarded["order_type"] == getattr(nautilus_pyo3.OrderType, order_type)
                assert forwarded["order_side"] == getattr(nautilus_pyo3.OrderSide, side.name)
                assert forwarded["time_in_force"] == getattr(nautilus_pyo3.TimeInForce, tif.name)
                assert str(forwarded["trigger_price"]) == "61000.0"
                assert str(forwarded["quantity"]) == "0.01000"
                assert forwarded["reduce_only"] is reduce_only
                assert not forwarded["post_only"]
                assert forwarded["slippage_bps"] == 25
                assert forwarded["client_order_index"] == derive_client_order_index(
                    order.client_order_id
                )
                if limit:
                    assert str(forwarded["price"]) == "61001.0"
                else:
                    assert forwarded["price"] is None
                if tif == TimeInForce.GTD:
                    assert forwarded["expire_time_ns"] == order.expire_time_ns
                    assert forwarded["expire_time_ns"] > self.clock.timestamp_ns()
                else:
                    assert forwarded["expire_time_ns"] is None
                assert order.status == OrderStatus.SUBMITTED

    def test_stop_market_native_contract(self) -> None:
        self._assert_conditional_contract("STOP_MARKET", "stop_market", limit=False)

    def test_stop_limit_native_contract(self) -> None:
        self._assert_conditional_contract("STOP_LIMIT", "stop_limit", limit=True)

    def test_market_if_touched_native_contract(self) -> None:
        self._assert_conditional_contract("MARKET_IF_TOUCHED", "market_if_touched", limit=False)

    def test_limit_if_touched_native_contract(self) -> None:
        self._assert_conditional_contract("LIMIT_IF_TOUCHED", "limit_if_touched", limit=True)

    def test_submit_market_uses_quote_far_side_and_param_slippage(self) -> None:
        self.cache.add_quote_tick(
            QuoteTick(
                instrument_id=BTC_PERP_ID,
                bid_price=Price.from_str("59999.0"),
                ask_price=Price.from_str("60001.0"),
                bid_size=Quantity.from_str("1.00000"),
                ask_size=Quantity.from_str("1.00000"),
                ts_event=0,
                ts_init=0,
            ),
        )
        order = self._order(OrderType.MARKET)
        self._submit(order, params={"market_order_slippage_bps": 25})
        _, kwargs = next(c for c in self.http.calls if c[0] == "submit_order")
        assert str(kwargs["price"]) == "60001.0"
        assert kwargs["slippage_bps"] == 25

    def test_submit_market_without_reference_price_is_rejected(self) -> None:
        order = self._order(OrderType.MARKET)
        self._submit(order)
        assert OrderRejected in self._event_types()
        assert "submit_order" not in [n for n, _ in self.http.calls]

    def test_definite_venue_rejection_rejects_order(self) -> None:
        self.http.submit_error = ValueError("Lighter sendTx rejected: venue error 21702: price")
        order = self._order()
        self._submit(order)
        assert self.cache.order(order.client_order_id).status == OrderStatus.REJECTED

    def test_unknown_outcome_keeps_order_submitted(self) -> None:
        self.http.submit_error = RuntimeError("Lighter sendTx outcome unknown")
        order = self._order()
        self._submit(order)
        assert self.cache.order(order.client_order_id).status == OrderStatus.SUBMITTED

    def test_duplicate_submission_is_not_resent(self) -> None:
        order = self._order()
        self._submit(order)
        self._submit(order)
        assert [name for name, _ in self.http.calls].count("submit_order") == 1

    def test_order_list_is_denied_without_partial_submission(self) -> None:
        order = self._order()
        command = SubmitOrderList(
            trader_id=order.trader_id,
            strategy_id=order.strategy_id,
            order_list=OrderList(OrderListId("L-1"), [order]),
            command_id=UUID4(),
            ts_init=0,
        )
        self._run(self.client._submit_order_list(command))
        assert OrderDenied in self._event_types()
        assert "submit_order" not in [name for name, _ in self.http.calls]

    def test_recovering_private_stream_blocks_new_orders(self) -> None:
        self.client._reconnecting = True
        order = self._order()
        self._submit(order)
        assert OrderDenied in self._event_types()
        assert "submit_order" not in [name for name, _ in self.http.calls]

    def _fill(self, order: Any, quantity: str = "0.00500") -> FillReport:
        return FillReport(
            account_id=self.client.account_id,
            instrument_id=BTC_PERP_ID,
            venue_order_id=VenueOrderId("281474976710657"),
            trade_id=TradeId("T-delayed"),
            order_side=OrderSide.SELL,
            last_qty=Quantity.from_str(quantity),
            last_px=Price.from_str("60000.0"),
            commission=Money(0, USDC),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=4,
            ts_init=5,
            client_order_id=ClientOrderId(str(derive_client_order_index(order.client_order_id))),
        )

    def test_cancel_before_missing_fill_stays_unresolved_until_trade_arrives(self) -> None:
        # 成交历史暂时没有返回时不发撤销终态, 随后成交回报仍须计入。
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.client._handle_order_status_report(
            self._status_report(index, OrderStatus.CANCELED, filled="0.00500"),
        )
        with patch.object(execution_module, "_TERMINAL_FILL_WAIT_SECS", 0):
            self._run(asyncio.sleep(0))
        assert OrderCanceled not in self._event_types()
        assert order.status == OrderStatus.ACCEPTED
        self.client._handle_fill_report(self._fill(order))
        assert order.filled_qty == Quantity.from_str("0.00500")
        assert order.status == OrderStatus.CANCELED

    def test_duplicate_fill_is_applied_once(self) -> None:
        order = self._order()
        self._submit(order)
        report = self._fill(order)
        self.client._handle_fill_report(report)
        self.client._handle_fill_report(report)
        assert self._event_types().count(OrderFilled) == 1
        assert order.filled_qty == Quantity.from_str("0.00500")

    def test_reconnect_refreshes_private_stream_and_recovers_filled_order(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.http.lookup_report = self._status_report(index, OrderStatus.FILLED, filled="0.01000")
        self.http.fills = [self._fill(order, "0.01000")]
        self.ws.callback = self.client._handle_msg
        self.client._handle_control(("reconnected", 2))
        self._run(self.client._reconnect_task)
        assert "subscribe_account_streams" in self.ws.calls
        assert order.status == OrderStatus.FILLED
        assert not self.client._reconnecting

    def test_reconnect_missing_fills_keeps_new_orders_blocked(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.http.lookup_report = self._status_report(index, OrderStatus.FILLED, filled="0.01000")
        self.ws.callback = self.client._handle_msg
        self.client._handle_control(("reconnected", 2))
        self._run(self.client._reconnect_task)
        assert self.client._reconnecting
        assert order.filled_qty == Quantity.from_str("0.00000")

    def test_reconnect_query_failure_keeps_new_orders_blocked(self) -> None:
        order = self._order()
        self._submit(order)
        self.http.lookup_error = RuntimeError("offline")
        self.ws.callback = self.client._handle_msg
        self.client._handle_control(("reconnected", 2))
        self._run(self.client._reconnect_task)
        assert self.client._reconnecting
        assert order.status == OrderStatus.SUBMITTED

    def test_unknown_cancel_does_not_emit_canceled(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.http.cancel_error = RuntimeError("response lost")
        self._run(self.client._cancel(order, order.venue_order_id))
        assert OrderCanceled not in self._event_types()
        assert order.status == OrderStatus.ACCEPTED

    def test_numeric_client_index_echo_resolves_to_order(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        accepted = [e for e in self.events if isinstance(e, OrderAccepted)]
        assert len(accepted) == 1
        assert accepted[0].client_order_id == order.client_order_id

    def test_mapping_survives_restart(self) -> None:
        order = self._order()
        self._submit(order)
        restarted = self._make_client(LighterExecClientConfig())
        assert restarted._rebuild_client_order_index_map() == 1
        index = str(derive_client_order_index(order.client_order_id))
        report = restarted._translate_report(self._status_report(index, OrderStatus.ACCEPTED))
        assert report.client_order_id == order.client_order_id

    def test_fill_then_cancel_emits_filled_and_canceled(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.client._handle_fill_report(
            FillReport(
                account_id=self.client.account_id,
                instrument_id=BTC_PERP_ID,
                venue_order_id=VenueOrderId("281474976710657"),
                trade_id=TradeId("T-1"),
                order_side=OrderSide.SELL,
                last_qty=Quantity.from_str("0.00500"),
                last_px=Price.from_str("60000.0"),
                commission=Money(0, USDC),
                liquidity_side=LiquiditySide.MAKER,
                report_id=UUID4(),
                ts_event=4,
                ts_init=5,
                client_order_id=ClientOrderId(index),
            ),
        )
        self.client._handle_order_status_report(
            self._status_report(index, OrderStatus.CANCELED, filled="0.00500"),
        )
        types = self._event_types()
        assert OrderFilled in types
        assert OrderCanceled in types
        assert self.cache.order(order.client_order_id).status == OrderStatus.CANCELED

    def test_unknown_cancel_duplicate_only_reconciles(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.http.cancel_error = RuntimeError("response lost")
        self._run(self.client._cancel(order, None))
        self._run(self.client._cancel(order, None))
        assert sum(name == "cancel_order" for name, _ in self.http.calls) == 1
        assert order.client_order_id in self.client._pending_cancels
        self.http.lookup_report = self._status_report(index, OrderStatus.CANCELED)
        self._run(self.client._cancel(order, None))
        assert order.status == OrderStatus.CANCELED
        assert order.client_order_id not in self.client._pending_cancels

    def test_explicit_cancel_rejection_allows_new_attempt(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.http.cancel_error = ValueError("explicit rejection")
        self._run(self.client._cancel(order, None))
        assert order.client_order_id not in self.client._pending_cancels
        self.http.cancel_error = None
        self._run(self.client._cancel(order, None))
        assert sum(name == "cancel_order" for name, _ in self.http.calls) == 2

    def test_concurrent_cancel_without_venue_id_sends_once(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.http.lookup_report = self._status_report(index, OrderStatus.ACCEPTED)
        self._run(
            asyncio.gather(self.client._cancel(order, None), self.client._cancel(order, None))
        )
        assert sum(name == "cancel_order" for name, _ in self.http.calls) == 1

    def test_sequencer_cancel_failure_releases_pending(self) -> None:
        self.client = self._make_client(
            LighterExecClientConfig(
                submit_probe_delay_secs=0.001,
                submit_probe_attempts=1,
            )
        )
        self.client._handle_control(("positions_snapshot", [], True))
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.http.cancel_tx_status = {"status": "FAILED", "event_info": '{"ae":"cancel refused"}'}
        self._run(self.client._cancel(order, None))
        self._run(asyncio.sleep(0.02))
        assert order.client_order_id not in self.client._pending_cancels
        assert self._event_types().count(OrderCancelRejected) == 1
        assert order.status == OrderStatus.ACCEPTED

    def test_cancel_uses_venue_order_id(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        command = CancelOrder(
            trader_id=order.trader_id,
            strategy_id=order.strategy_id,
            instrument_id=BTC_PERP_ID,
            client_order_id=order.client_order_id,
            venue_order_id=None,
            command_id=UUID4(),
            ts_init=0,
        )
        self._run(self.client._cancel_order(command))
        _, kwargs = next(c for c in self.http.calls if c[0] == "cancel_order")
        assert kwargs["venue_order_id"] == "281474976710657"

    def test_positions_snapshot_feeds_reconciliation(self) -> None:
        report = PositionStatusReport(
            account_id=self.client.account_id,
            instrument_id=BTC_PERP_ID,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_str("0.01000"),
            report_id=UUID4(),
            ts_last=1,
            ts_init=1,
        )
        self.client._apply_positions([report], snapshot=True, complete=True)
        command = GeneratePositionStatusReports(
            instrument_id=None,
            start=None,
            end=None,
            command_id=UUID4(),
            ts_init=0,
        )
        reports = self._run(self.client.generate_position_status_reports(command))
        assert reports == [report]
        self.client._apply_positions([], snapshot=True, complete=True)
        reports = self._run(self.client.generate_position_status_reports(command))
        assert len(reports) == 1
        assert reports[0].position_side == PositionSide.FLAT
        assert reports[0].quantity == Quantity.from_str("0.00000")

    def test_position_reports_require_complete_snapshot(self) -> None:
        self.client._positions_snapshot_ready.clear()
        command = GeneratePositionStatusReports(
            instrument_id=BTC_PERP_ID,
            start=None,
            end=None,
            command_id=UUID4(),
            ts_init=0,
        )
        for complete in (None, False):
            if complete is not None:
                self.client._apply_positions([], snapshot=True, complete=complete)
            with self.assertRaisesRegex(RuntimeError, "complete position snapshot"):
                self._run(self.client.generate_position_status_reports(command))
        self.client._apply_positions([], snapshot=True, complete=True)
        assert self._run(self.client.generate_position_status_reports(command))[0].quantity == 0
        self.client._apply_positions([], snapshot=True, complete=False)
        with self.assertRaisesRegex(RuntimeError, "complete position snapshot"):
            self._run(self.client.generate_position_status_reports(command))

    def test_unknown_instrument_is_not_reported_flat(self) -> None:
        self.client._apply_positions([], snapshot=True, complete=True)
        command = GeneratePositionStatusReports(
            instrument_id=InstrumentId.from_str("UNKNOWN-PERP.LIGHTER"),
            start=None,
            end=None,
            command_id=UUID4(),
            ts_init=0,
        )
        with self.assertRaisesRegex(RuntimeError, "not loaded"):
            self._run(self.client.generate_position_status_reports(command))

    def test_incomplete_position_update_invalidates_snapshot_until_new_snapshot(self) -> None:
        command = GeneratePositionStatusReports(
            instrument_id=BTC_PERP_ID,
            start=None,
            end=None,
            command_id=UUID4(),
            ts_init=0,
        )
        self.client._handle_control(("positions_snapshot", [], True))
        self.client._handle_control(("positions_update", [], False))
        self.client._handle_control(("positions_update", [], True))
        with self.assertRaisesRegex(RuntimeError, "complete position snapshot"):
            self._run(self.client.generate_position_status_reports(command))
        self.client._handle_control(("positions_snapshot", [], True))
        assert self._run(self.client.generate_position_status_reports(command))[0].quantity == 0
        self._run(self.client._disconnect())
        with self.assertRaisesRegex(RuntimeError, "complete position snapshot"):
            self._run(self.client.generate_position_status_reports(command))

    def test_account_stream_readiness_requires_complete_positions_snapshot(self) -> None:
        self.client._streams_ready = {"positions": asyncio.Event()}
        self.client._streams_ready["positions"].set()
        self.client._account_state_ready.set()
        self.client._handle_control(("positions_snapshot", [], False))
        with self.assertRaisesRegex(RuntimeError, "complete_positions_snapshot"):
            self._run(self.client._await_account_streams(0.001))
        self.client._handle_control(("positions_snapshot", [], True))
        self._run(self.client._await_account_streams(0.001))

    def test_readiness_rechecks_snapshot_cleared_after_waiter_wakes(self) -> None:
        async def race() -> None:
            self.client._streams_ready = {"positions": asyncio.Event()}
            self.client._positions_snapshot_ready.clear()
            waiter = asyncio.create_task(self.client._await_account_streams(1))
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            self.client._streams_ready["positions"].set()
            self.client._account_state_ready.set()
            self.client._handle_control(("positions_snapshot", [], True))
            self.client._handle_control(("positions_update", [], False))
            with self.assertRaisesRegex(RuntimeError, "invalidated"):
                await waiter

        self._run(race())
        self._submit(self._order())
        assert OrderDenied in self._event_types()
        assert "submit_order" not in [name for name, _ in self.http.calls]

    def test_invalid_snapshot_blocks_new_order_but_allows_cancel(self) -> None:
        order = self._order()
        self._submit(order)
        index = str(derive_client_order_index(order.client_order_id))
        self.client._handle_order_status_report(self._status_report(index, OrderStatus.ACCEPTED))
        self.http.calls.clear()
        self.client._handle_control(("positions_update", [], False))
        new_order = TestExecStubs.limit_order(
            instrument=self.instrument,
            client_order_id=ClientOrderId("O-AFTER-INCOMPLETE-SNAPSHOT"),
            price=Price.from_str("60000.0"),
            quantity=Quantity.from_str("0.01000"),
        )
        self.cache.add_order(new_order)
        self._submit(new_order)
        self._run(self.client._cancel(order, order.venue_order_id))
        assert OrderDenied in self._event_types()
        assert "submit_order" not in [name for name, _ in self.http.calls]
        assert "cancel_order" in [name for name, _ in self.http.calls]

    def test_snapshot_invalidated_during_market_price_lookup_blocks_native_submit(self) -> None:
        async def reference_price(order: Any) -> Price:
            await asyncio.sleep(0)
            self.client._handle_control(("positions_update", [], False))
            return Price.from_str("81775.3")

        with patch.object(self.client, "_reference_price", reference_price):
            self._submit(self._order(OrderType.MARKET))
        assert OrderRejected in self._event_types()
        assert "submit_order" not in [name for name, _ in self.http.calls]

    def _historical_reports(self) -> None:
        # 第一轮的平仓已在历史窗口之外，后面包含跨零、完整开平和部分成交撤单。
        history = [
            (OrderSide.BUY, "0.00020"),
            (OrderSide.SELL, "0.03648"),
            (OrderSide.BUY, "0.03648"),
            (OrderSide.BUY, "0.00020"),
            (OrderSide.SELL, "0.00020"),
        ]
        self.client._instrument_provider._load_ids_on_start = frozenset([BTC_PERP_ID])
        for index, (side, quantity) in enumerate(history, start=1):
            ts = index * 1_000_000_000
            order_id = VenueOrderId(str(index))
            qty = Quantity.from_str(quantity)
            self.http.order_reports.append(
                OrderStatusReport(
                    account_id=self.client.account_id,
                    instrument_id=BTC_PERP_ID,
                    venue_order_id=order_id,
                    order_side=side,
                    order_type=OrderType.LIMIT,
                    time_in_force=TimeInForce.GTC,
                    order_status=OrderStatus.CANCELED if index == 5 else OrderStatus.FILLED,
                    quantity=Quantity.from_str("0.00040") if index == 5 else qty,
                    filled_qty=qty,
                    price=Price.from_str("81775.3"),
                    avg_px=Decimal("81775.3"),
                    report_id=UUID4(),
                    ts_accepted=ts,
                    ts_last=ts + 1,
                    ts_init=100_000_000_000,
                )
            )
            # 同一订单也包含多个成交，验证引擎按订单分组后的时间顺序。
            parts = ("0.01824", "0.01824") if index == 2 else (quantity,)
            for part_index, part in enumerate(parts):
                self.http.fills.append(
                    FillReport(
                        account_id=self.client.account_id,
                        instrument_id=BTC_PERP_ID,
                        venue_order_id=order_id,
                        trade_id=TradeId(f"{index}-{part_index}"),
                        order_side=side,
                        last_qty=Quantity.from_str(part),
                        last_px=Price.from_str("81775.3"),
                        commission=Money(0, USDC),
                        liquidity_side=LiquiditySide.TAKER,
                        report_id=UUID4(),
                        ts_event=ts + part_index + 1,
                        ts_init=100_000_000_000,
                    )
                )
        self.http.order_reports.reverse()
        # 故意不是纯倒序，确保成交报告按时间排序，而非简单反转。
        self.http.fills = [self.http.fills[i] for i in (3, 2, 4, 0, 1, 5)]

    def test_history_reports_use_venue_timestamps(self) -> None:
        self._historical_reports()
        orders = self._run(
            self.client.generate_order_status_reports(
                GenerateOrderStatusReports(
                    instrument_id=BTC_PERP_ID,
                    start=None,
                    end=None,
                    open_only=False,
                    command_id=UUID4(),
                    ts_init=0,
                )
            )
        )
        fills = self._run(
            self.client.generate_fill_reports(
                GenerateFillReports(
                    instrument_id=BTC_PERP_ID,
                    venue_order_id=None,
                    start=None,
                    end=None,
                    command_id=UUID4(),
                    ts_init=0,
                )
            )
        )
        assert [r.venue_order_id.value for r in orders] == ["1", "2", "3", "4", "5"]
        assert [r.trade_id.value for r in fills] == ["1-0", "2-0", "2-1", "3-0", "4-0", "5-0"]

    def test_history_report_timestamp_ties_are_deterministic(self) -> None:
        self._historical_reports()
        for report in self.http.order_reports:
            report.ts_accepted = 1
        for report in self.http.fills:
            report.ts_event = 1
        orders = self._run(
            self.client.generate_order_status_reports(
                GenerateOrderStatusReports(
                    instrument_id=BTC_PERP_ID,
                    start=None,
                    end=None,
                    open_only=False,
                    command_id=UUID4(),
                    ts_init=0,
                )
            )
        )
        fills = self._run(
            self.client.generate_fill_reports(
                GenerateFillReports(
                    instrument_id=BTC_PERP_ID,
                    venue_order_id=None,
                    start=None,
                    end=None,
                    command_id=UUID4(),
                    ts_init=0,
                )
            )
        )
        assert [r.venue_order_id.value for r in orders] == ["1", "2", "3", "4", "5"]
        assert [r.trade_id.value for r in fills] == ["1-0", "2-0", "2-1", "3-0", "4-0", "5-0"]

    def test_real_engine_reconciles_truncated_history_to_confirmed_flat(self) -> None:
        self._replay_history_with_position_snapshot([])

    def test_real_engine_preserves_confirmed_nonzero_position(self) -> None:
        report = PositionStatusReport(
            account_id=self.client.account_id,
            instrument_id=BTC_PERP_ID,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_str("0.00020"),
            avg_px_open=Decimal("81775.3"),
            report_id=UUID4(),
            ts_last=10_000_000_000,
            ts_init=100_000_000_000,
        )
        self._replay_history_with_position_snapshot([report])

    def _replay_history_with_position_snapshot(self, reports: list[PositionStatusReport]) -> None:
        self._historical_reports()
        self.cache.add_account(
            MarginAccount(
                TestEventStubs.margin_account_state(account_id=self.client.account_id),
            )
        )
        self.client._handle_control(("positions_snapshot", [r.to_pyo3() for r in reports], True))
        self.msgbus.deregister(endpoint="ExecEngine.process", handler=self._process)
        engine = LiveExecutionEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
            config=LiveExecEngineConfig(),
        )
        strategy = Strategy(
            config=StrategyConfig(
                strategy_id="LighterRecovery",
                oms_type="NETTING",
                external_order_claims=[BTC_PERP_ID],
            )
        )
        engine.register_client(self.client)
        engine.register_oms_type(strategy)
        engine.register_external_order_claims(strategy)
        mass_status = self._run(self.client.generate_mass_status())
        assert mass_status is not None
        try:
            assert engine._reconcile_execution_mass_status(mass_status)
            if reports:
                positions = self.cache.positions_open()
                assert len(positions) == 1
                assert positions[0].quantity == reports[0].quantity
                assert positions[0].side == reports[0].position_side
            else:
                assert not self.cache.positions_open(), "历史截断残量必须由真实账户 FLAT 报告校正"
            assert not self.cache.orders_open()
            assert self.cache.positions(), "必须确实重放历史，不能通过跳过对账得到空仓"
            assert all(p.strategy_id == strategy.id for p in self.cache.positions())
            assert not [
                call for call in self.http.calls if call[0] in ("submit_order", "cancel_order")
            ]
        finally:
            engine.dispose()


class LighterExecutionHelperTests(unittest.TestCase):
    def test_app_error_parsing(self) -> None:
        assert lighter_app_error('{"ae":"not enough margin"}') == "not enough margin"
        assert lighter_app_error('{"ae":""}') is None
        assert lighter_app_error("") is None
        assert lighter_app_error("not json") is None

    def test_denial_reasons(self) -> None:
        order = TestExecStubs.limit_order(
            instrument=btc_perp(),
            price=Price.from_str("1.0"),
            quantity=Quantity.from_str("1.00000"),
            time_in_force=TimeInForce.FOK,
        )
        assert "UNSUPPORTED_TIME_IN_FORCE" in (lighter_order_denial_reason(order) or "")

    def test_denial_reasons_match_native_tif_combinations(self) -> None:
        # EP-349: 原生 nautilus_to_lighter_tif 拒绝的订单类型与有效期组合须在本地先拒绝。
        factory = OrderFactory(TestIdStubs.trader_id(), TestIdStubs.strategy_id(), LiveClock())
        quantity = Quantity.from_str("0.01000")
        for tif, denied in (
            (TimeInForce.GTC, False),
            (TimeInForce.IOC, False),
            (TimeInForce.DAY, True),
        ):
            with self.subTest(order_type="MARKET", tif=tif):
                order = factory.market(BTC_PERP_ID, OrderSide.BUY, quantity, time_in_force=tif)
                reason = lighter_order_denial_reason(order)
                assert (reason is not None) is denied
                if denied:
                    assert reason.startswith("UNSUPPORTED_TIME_IN_FORCE: Lighter MARKET")
        for factory_method, tif in product(
            ("stop_market", "market_if_touched"),
            (TimeInForce.GTC, TimeInForce.IOC),
        ):
            with self.subTest(order_type=factory_method, tif=tif):
                order = getattr(factory, factory_method)(
                    instrument_id=BTC_PERP_ID,
                    order_side=OrderSide.SELL,
                    quantity=quantity,
                    trigger_price=Price.from_str("61000.0"),
                    time_in_force=tif,
                )
                reason = lighter_order_denial_reason(order)
                if tif == TimeInForce.IOC:
                    assert "needs a trigger expiry" in (reason or "")
                else:
                    assert reason is None
        for factory_method in ("stop_limit", "limit_if_touched"):
            with self.subTest(order_type=factory_method, tif=TimeInForce.IOC):
                order = getattr(factory, factory_method)(
                    instrument_id=BTC_PERP_ID,
                    order_side=OrderSide.SELL,
                    quantity=quantity,
                    price=Price.from_str("61001.0"),
                    trigger_price=Price.from_str("61000.0"),
                    time_in_force=TimeInForce.IOC,
                )
                assert lighter_order_denial_reason(order) is None

    def test_best_prices_empty_book(self) -> None:
        class _Deltas:
            deltas: list = []

        assert best_prices_from_deltas(_Deltas()) == (None, None)  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
