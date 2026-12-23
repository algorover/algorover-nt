"""真实执行引擎中 dYdX 启动私有流屏障的离线测试。"""

import asyncio
import importlib.util
from pathlib import Path
from types import MethodType
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.mocks.exec_clients import MockLiveExecutionClient
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


ROOT = Path(__file__).resolve().parents[4]


def source_module(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


EXECUTION = source_module("dydx_guard_execution", "nautilus_trader/adapters/dydx/execution.py")
ENGINE = source_module("dydx_guard_engine", "nautilus_trader/live/execution_engine.py")


async def run_reconciliation_with_stream_event(inject):
    loop = asyncio.get_running_loop()
    clock = LiveClock()
    cache = TestComponentStubs.cache()
    bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
    engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
    client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                     account_type=AccountType.MARGIN, base_currency=None,
                                     instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
    client._startup_reconciled = False
    client.dydx_demo_reconciliation_guard = True
    client._startup_stream_changed = False
    client._wallet_address = "dydx1test"
    client._subaccount = 0
    client._ws_client = SimpleNamespace(is_subaccount_ready=Mock(return_value=True))
    client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
    client._check_startup_stream = MethodType(EXECUTION.DydxExecutionClient._check_startup_stream, client)
    client._finish_startup_reconciliation = MethodType(EXECUTION.DydxExecutionClient._finish_startup_reconciliation, client)
    engine.register_client(client)
    entered, resume = asyncio.Event(), asyncio.Event()

    async def get_mass(_lookback):
        entered.set()
        await resume.wait()
        return ExecutionMassStatus(client_id=client.id, account_id=client.account_id, venue=client.venue,
                                   report_id=UUID4(), ts_init=clock.timestamp_ns())

    client.generate_mass_status = get_mass
    task = asyncio.create_task(engine.reconcile_execution_state())
    await entered.wait()
    if inject:
        # 使用真实 PyO3 仓位事件模拟 REST 快照查询期间的并发消息。
        native = nautilus_pyo3.PositionStatusReport(
            account_id=nautilus_pyo3.AccountId("DYDX-001"),
            instrument_id=nautilus_pyo3.InstrumentId.from_str("BTC-USD-PERP.DYDX"),
            position_side=nautilus_pyo3.PositionSide.LONG,
            quantity=nautilus_pyo3.Quantity.from_str("0.0001"), ts_last=1, ts_init=1,
        )
        EXECUTION.DydxExecutionClient._handle_msg(client, native)
    resume.set()
    result = await task
    assert not cache.orders()
    assert not cache.positions_open()
    assert not client._startup_reconciled
    assert not result
    if inject:
        assert client._startup_stream_changed
        assert engine.report_count == 0


def test_real_engine_refuses_concurrent_private_event_before_mutation():
    asyncio.run(run_reconciliation_with_stream_event(inject=True))


def test_real_engine_blocks_even_empty_startup_without_stream_continuity_proof():
    asyncio.run(run_reconciliation_with_stream_event(inject=False))


def test_other_venue_does_not_require_dydx_stream_gate():
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("SIM"), venue=Venue("SIM"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)

        async def get_mass(_lookback):
            return ExecutionMassStatus(client_id=client.id, account_id=client.account_id, venue=client.venue,
                                       report_id=UUID4(), ts_init=clock.timestamp_ns())

        client.generate_mass_status = get_mass
        assert not hasattr(client, "_check_startup_stream")
        assert await engine.reconcile_execution_state()

    asyncio.run(run())


def test_demo_rejects_bare_cancellation_without_fill_quantity():
    order = TestComponentStubs.order_factory().market(
        instrument_id=TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX")).id,
        order_side=OrderSide.BUY, quantity=Quantity.from_int(10),
    )
    event = TestEventStubs.order_canceled(order)
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _pending_accepted_events={},
                             _trip_stream_guard=Mock(), _trusted_stream_order_event=Mock(return_value=False))
    EXECUTION.DydxExecutionClient._handle_stream_order_event(client, event)
    client._trip_stream_guard.assert_called_once_with("unverified cancellation event")
    client._trusted_stream_order_event.assert_not_called()
    client.dydx_demo_reconciliation_guard = False
    client._trip_stream_guard.reset_mock()
    EXECUTION.DydxExecutionClient._handle_stream_order_event(client, event)
    client._trip_stream_guard.assert_not_called()
    client._trusted_stream_order_event.assert_called_once_with(event)


def test_conflicting_candidate_uuid_cannot_be_bound_by_later_acceptance():
    order = TestComponentStubs.order_factory().market(
        instrument_id=TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX")).id,
        order_side=OrderSide.BUY, quantity=Quantity.from_int(10),
    )
    venue = VenueOrderId("new-venue")
    event = TestEventStubs.order_accepted(order, venue_order_id=venue)
    identity = {"strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
                "side": order.side, "quantity": order.quantity}
    client = SimpleNamespace(
        dydx_demo_reconciliation_guard=True, account_id=event.account_id,
        _pending_accepted_events={}, _submitted_identities={order.client_order_id: identity},
        _pending_demo_candidates={order.client_order_id: "different-venue"}, _demo_order_candidates={},
        _demo_candidate_conflicts=set(), _freeze_pending_order_evidence=Mock(return_value=True),
        _cache=SimpleNamespace(client_order_id=Mock(return_value=None), order=Mock(return_value=order)),
        _ws_client=SimpleNamespace(is_verified_order_identity=Mock(return_value=True)),
        _trip_stream_guard=Mock(), _send_order_event=Mock(),
    )
    EXECUTION.DydxExecutionClient._handle_stream_order_event(client, event, accepted=True)
    assert order.client_order_id in client._demo_candidate_conflicts
    assert client._unverified_order_candidate
    client._freeze_pending_order_evidence.assert_called_once()
    client._send_order_event.assert_not_called()
    assert not client._pending_accepted_events


def test_verified_first_acceptance_precedes_fill_in_real_engine():
    async def run(delayed_fill):
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        client._startup_reconciled = True
        client._startup_stream_changed = False
        client._active_private_origin_epoch = 1
        client._private_origin_is_current = Mock(return_value=True)
        client._submitted_identities = {}
        client._pending_accepted_events = {}
        client._acceptance_tasks = set()
        client._ws_client = SimpleNamespace(is_verified_order_identity=Mock(return_value=True), remove_order_identity=Mock())
        client._order_contexts = {1: (None, None)}
        client._edgepilot_order_terminal = Mock(return_value=True)
        client.current_stream_cursor = Mock(return_value=(1, 3))
        for name in ("_trip_stream_guard", "_trusted_stream_order_event", "_handle_stream_order_event", "_handle_stream_report", "_flush_accepted_events", "_cleanup_confirmed_terminal"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        client._trusted_stream_report = Mock(return_value=True)
        client._cleanup_order_context = Mock()
        seen_status = []
        client._send_order_status_report = Mock(side_effect=lambda _report: seen_status.append(order.status))
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(1))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        client._submitted_identities[order.client_order_id] = {"strategy_id": order.strategy_id,
            "instrument_id": order.instrument_id, "side": order.side, "quantity": order.quantity,
            "encoded_client_id": 1}
        venue_id = VenueOrderId("venue-first-order")
        accepted = TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue_id)
        fill = TestEventStubs.order_filled(order, instrument, account_id=client.account_id, venue_order_id=venue_id)
        engine.start()
        try:
            client._handle_stream_order_event(accepted, accepted=True)
            assert cache.client_order_id(venue_id) is None
            assert client._pending_accepted_events[order.client_order_id]["origin_epoch"] == 1
            if delayed_fill:
                # 已建索引后的晚到成交也必须等待引擎落账，身份等待日志确认后清理。
                for _ in range(100):
                    if not client._pending_accepted_events:
                        break
                    await asyncio.sleep(0.01)
                assert cache.client_order_id(venue_id) == order.client_order_id
                assert client._submitted_identities
            client._handle_stream_order_event(fill)
            report = SimpleNamespace(client_order_id=order.client_order_id, venue_order_id=venue_id,
                                     account_id=client.account_id, instrument_id=order.instrument_id,
                                     order_side=order.side, filled_qty=order.quantity)
            client._handle_stream_report(report, fill=False)
            if not delayed_fill:
                assert cache.client_order_id(venue_id) is None
            assert client._pending_accepted_events[order.client_order_id]["events"] == [("event", fill), ("order_report", report)]
            for _ in range(100):
                if order.status == OrderStatus.FILLED and not client._pending_accepted_events:
                    break
                await asyncio.sleep(0.01)
            assert order.status == OrderStatus.FILLED
            assert cache.client_order_id(venue_id) == order.client_order_id
            assert cache.venue_order_id(order.client_order_id) == venue_id
            assert order.filled_qty == order.quantity
            assert seen_status == [OrderStatus.FILLED]
            assert not client._startup_stream_changed
            assert client._submitted_identities
            assert client._order_contexts
            client._ws_client.remove_order_identity.assert_not_called()
            # 真实引擎终态入账后，Host 显式确认才释放映射。
            for _ in range(100):
                if not client._submitted_identities:
                    break
                await asyncio.sleep(0.01)
            assert not client._submitted_identities and not client._order_contexts
            client._edgepilot_order_terminal.assert_called_once()
            client._ws_client.remove_order_identity.assert_called_once()
        finally:
            engine.stop()
            await asyncio.sleep(0)

    asyncio.run(run(delayed_fill=False))
    asyncio.run(run(delayed_fill=True))


def test_late_native_position_after_disconnect_does_not_reenter_engine():
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _startup_reconciled=True,
                             _startup_stream_changed=True, _trip_stream_guard=Mock(), _log=Mock())
    native = nautilus_pyo3.PositionStatusReport(
        account_id=nautilus_pyo3.AccountId("DYDX-001"),
        instrument_id=nautilus_pyo3.InstrumentId.from_str("BTC-USD-PERP.DYDX"),
        position_side=nautilus_pyo3.PositionSide.LONG,
        quantity=nautilus_pyo3.Quantity.from_str("0.0001"), ts_last=1, ts_init=1,
    )
    # 已锁存的断线屏障不能因随后到达的原生回调而继续执行状态对账。
    EXECUTION.DydxExecutionClient._handle_msg(client, native)
    client._trip_stream_guard.assert_not_called()


def test_demo_full_real_fills_converge_after_early_terminal_status():
    async def run(stale_cancel, first_qty=4, reported_qty=0):
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        client.dydx_demo_reconciliation_guard = True
        client._startup_reconciled = True
        client._startup_stream_changed = False
        client._account_refresh_pending = False
        client._edgepilot_account_freeze = Mock(return_value=True)
        client._edgepilot_order_fills_committed = Mock(return_value=False)
        client._edgepilot_order_terminal = Mock(return_value=False)
        client._submitted_identities = {}
        client._pending_accepted_events = {}
        client._acceptance_tasks = set()
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._ws_client = SimpleNamespace(is_verified_order_identity=Mock(return_value=True), remove_order_identity=Mock())
        client._order_contexts = {1: (None, None)}
        client.current_stream_cursor = Mock(return_value=(1, 3))
        for name in ("_trip_stream_guard", "_trusted_stream_order_event", "_handle_stream_order_event",
                     "_handle_stream_report", "_flush_accepted_events", "_freeze_pending_order_evidence",
                     "_cleanup_confirmed_terminal"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        client._trusted_stream_report = Mock(return_value=True)
        client._send_order_status_report = Mock()
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        client._submitted_identities[order.client_order_id] = {
            "strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
            "side": order.side, "quantity": order.quantity, "encoded_client_id": 1,
        }
        venue_id = VenueOrderId("verified-full-ioc")
        accepted = TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue_id)
        fills = [TestEventStubs.order_filled(order, instrument, account_id=client.account_id,
                                            venue_order_id=venue_id, trade_id=TradeId(f"real-{i}"),
                                            last_qty=Quantity.from_int(q)) for i, q in enumerate((first_qty, 10 - first_qty))]
        report = SimpleNamespace(client_order_id=order.client_order_id, venue_order_id=venue_id,
                                 account_id=client.account_id, instrument_id=order.instrument_id,
                                 order_side=order.side, filled_qty=Quantity.from_int(reported_qty if stale_cancel else 10),
                                 order_status=OrderStatus.CANCELED if stale_cancel else OrderStatus.FILLED)
        engine.start()
        try:
            # 终态先到；两个不同的真实成交必须进入引擎，不能由报告推断价格或手续费。
            client._handle_stream_order_event(accepted, accepted=True)
            client._handle_stream_report(report, fill=False)
            client._handle_stream_order_event(fills[0])
            for _ in range(200):
                if order.filled_qty == Quantity.from_int(first_qty) and client._account_refresh_pending:
                    break
                await asyncio.sleep(0.01)
            # 零成交撤单也可能早于分帧成交：只成交一部分时必须保持待确认。
            assert order.filled_qty == Quantity.from_int(first_qty)
            assert client._account_refresh_pending
            assert order.client_order_id in client._pending_accepted_events
            client._send_order_status_report.assert_not_called()
            old_timeout = EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS
            EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = 0.02
            try:
                # 部分成交等待超过旧阈值后，迟到的真实成交仍须能继续落入引擎。
                await asyncio.sleep(0.08)
                assert not client._startup_stream_changed
                assert order.client_order_id in client._pending_accepted_events
            finally:
                EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = old_timeout
            client._handle_stream_order_event(fills[0])  # 相同 trade ID 重播不能重复入账。
            client._handle_stream_order_event(fills[1])
            for _ in range(200):
                if order.status == OrderStatus.FILLED:
                    break
                await asyncio.sleep(0.01)
            assert order.status == OrderStatus.FILLED
            assert order.filled_qty == order.quantity
            assert [str(event.trade_id) for event in order.events if hasattr(event, "trade_id")] == ["real-0", "real-1"]
            assert not client._startup_stream_changed
            client._send_order_status_report.assert_not_called()
            client._ws_client.remove_order_identity.assert_not_called()
            for _ in range(200):
                if client._edgepilot_order_fills_committed.called:
                    break
                await asyncio.sleep(0.01)
            client._edgepilot_order_fills_committed.assert_called_with(
                str(order.client_order_id), str(venue_id), str(order.quantity), ("real-0", "real-1"),
            )
            assert order.client_order_id in client._pending_accepted_events
            assert client._account_refresh_pending
            client._edgepilot_order_fills_committed.return_value = True
            client._edgepilot_order_terminal.return_value = True
            for _ in range(200):
                if not client._submitted_identities:
                    break
                await asyncio.sleep(0.01)
            assert not client._submitted_identities
            if stale_cancel:
                # 早到的零成交撤单是过时状态，不能覆盖真实 FILLED。
                client._send_order_status_report.assert_not_called()
            else:
                client._send_order_status_report.assert_called_once_with(report)
        finally:
            engine.stop()
            await asyncio.sleep(0)
    asyncio.run(run(stale_cancel=False))
    asyncio.run(run(stale_cancel=True))
    asyncio.run(run(stale_cancel=True, first_qty=7, reported_qty=7))


def test_demo_partial_ioc_waits_for_real_fill_and_exact_journal_commit():
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        client.dydx_demo_reconciliation_guard = True
        client._startup_reconciled = True
        client._startup_stream_changed = False
        client._account_refresh_pending = False
        client._account_refresh_generation = 0
        client._unconfirmed_order_evidence = False
        client._unconfirmed_order_timeout_task = None
        client._pending_native_fill_count = 0
        client._edgepilot_account_freeze = Mock(return_value=True)
        client._edgepilot_order_fills_committed = Mock(return_value=False)
        client._edgepilot_order_terminal = None
        client._submitted_identities = {}
        client._pending_accepted_events = {}
        client._acceptance_tasks = set()
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._ws_client = SimpleNamespace(is_verified_order_identity=Mock(return_value=True))
        for name in ("_trip_stream_guard", "_trusted_stream_order_event", "_handle_stream_order_event",
                     "_handle_stream_report", "_flush_accepted_events", "_freeze_pending_order_evidence",
                     "_handle_dict_message", "_expire_unconfirmed_order_evidence"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        client._trusted_stream_report = Mock(return_value=True)
        real_send_status = client._send_order_status_report
        client._send_order_status_report = Mock(side_effect=real_send_status)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        client._submitted_identities[order.client_order_id] = {
            "strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
            "side": order.side, "quantity": order.quantity,
        }
        venue_id = VenueOrderId("verified-partial-ioc")
        accepted = TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue_id)
        fill = TestEventStubs.order_filled(order, instrument, account_id=client.account_id,
                                          venue_order_id=venue_id, last_qty=Quantity.from_int(7))
        report = OrderStatusReport(client_order_id=order.client_order_id, venue_order_id=venue_id,
                                   account_id=client.account_id, instrument_id=order.instrument_id,
                                   order_side=order.side, order_type=OrderType.MARKET, time_in_force=TimeInForce.IOC,
                                   filled_qty=Quantity.from_int(7), quantity=order.quantity,
                                   order_status=OrderStatus.CANCELED, report_id=UUID4(),
                                   ts_accepted=1, ts_last=1, ts_init=1)
        engine.start()
        try:
            # 终态报告先于成交；只能等真实成交，不得推断或先发送撤单。
            client._handle_stream_order_event(accepted, accepted=True)
            client._handle_stream_report(report, fill=False)
            await asyncio.sleep(0.05)
            assert client._account_refresh_pending
            assert order.filled_qty == Quantity.from_int(0)
            client._send_order_status_report.assert_not_called()
            client._handle_stream_order_event(fill)
            for _ in range(100):
                if order.filled_qty == Quantity.from_int(7):
                    break
                await asyncio.sleep(0.01)
            assert order.filled_qty == Quantity.from_int(7)
            client._send_order_status_report.assert_not_called()
            # 临时撤单仅冻结，不能让已部分成交的真实引擎订单倒退到 Accepted。
            accepted_count = sum(type(item).__name__ == "OrderAccepted" for item in order.events)
            client._handle_dict_message({"type": "pending_order_evidence"})
            await asyncio.sleep(0.02)
            assert order.status == OrderStatus.PARTIALLY_FILLED
            assert sum(type(item).__name__ == "OrderAccepted" for item in order.events) == accepted_count == 1
            # 同一成交重播不允许二次落账。
            client._handle_stream_order_event(fill)
            client._edgepilot_order_fills_committed.return_value = True
            await asyncio.sleep(0.05)
            # 落账成功仅证明已见部分成交，不能排除其他区块的迟到成交。
            client._send_order_status_report.assert_not_called()
            assert sum(1 for event in order.events if getattr(event, "trade_id", None) == fill.trade_id) == 1
            assert not client._startup_stream_changed
            assert client._account_refresh_pending
            # 三轮独立可信采样相同后，仅发送真实撤单报告，引擎保留原成交。
            client._sample_demo_ioc_terminal = AsyncMock(side_effect=[
                ("old-evidence",), None, ("same-real-evidence",),
                ("same-real-evidence",), ("same-real-evidence",),
            ])
            old_interval = EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS
            EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS = 0.01
            try:
                for _ in range(100):
                    if order.status == OrderStatus.CANCELED:
                        break
                    await asyncio.sleep(0.01)
            finally:
                EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS = old_interval
            assert order.status == OrderStatus.CANCELED
            assert order.filled_qty == Quantity.from_int(7)
            assert client._sample_demo_ioc_terminal.await_count == 5
            client._send_order_status_report.assert_called_once_with(report)
        finally:
            engine.stop()
            await asyncio.sleep(0)

    asyncio.run(run())


def test_demo_duplicate_fill_with_conflicting_quantity_fails_closed():
    instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
    order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                      quantity=Quantity.from_int(10))
    venue_id = VenueOrderId("venue-duplicate-fill")
    original = TestEventStubs.order_filled(order, instrument, venue_order_id=venue_id,
                                          last_qty=Quantity.from_int(7))
    conflict = TestEventStubs.order_filled(order, instrument, venue_order_id=venue_id,
                                          trade_id=original.trade_id, last_qty=Quantity.from_int(8))
    pending = {"venue_order_id": venue_id, "events": [("event", original)]}
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True,
                             _cache=SimpleNamespace(order=Mock(return_value=order)),
                             _pending_accepted_events={order.client_order_id: pending},
                             _trip_stream_guard=Mock())
    # 同一 trade ID 的内容不同不能视为幂等重放。
    EXECUTION.DydxExecutionClient._handle_stream_order_event(client, conflict)
    client._trip_stream_guard.assert_called_once_with("duplicate fill identity conflicts")
    assert pending["events"] == [("event", original)]


def test_zero_fill_terminal_without_complete_venue_watermark_stays_unresolved():
    async def run():
        local_id, venue_id = "local", "venue"
        order = SimpleNamespace(venue_order_id=venue_id, filled_qty=Quantity.from_int(0))
        report = SimpleNamespace(filled_qty=Quantity.from_int(0), order_status=OrderStatus.CANCELED)
        pending = {"venue_order_id": venue_id, "events": [("order_report", report)]}
        client = SimpleNamespace(
            dydx_demo_reconciliation_guard=True, _startup_reconciled=True, _startup_stream_changed=False,
            _pending_accepted_events={local_id: pending}, _cache=SimpleNamespace(
                order=Mock(return_value=order), client_order_id=Mock(return_value=local_id),
                venue_order_id=Mock(return_value=venue_id)),
            _trusted_stream_report=Mock(return_value=True), _freeze_pending_order_evidence=Mock(return_value=True),
            _edgepilot_order_fills_committed=Mock(return_value=True), _TERMINAL_STATUSES={OrderStatus.CANCELED},
            _trip_stream_guard=Mock(), _send_order_status_report=Mock(), _log=Mock(),
        )
        original = EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS
        EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = 0.02
        try:
            # 超过旧的超时阈值后，仍等待真实证据，不推断零成交终态。
            task = asyncio.create_task(EXECUTION.DydxExecutionClient._flush_accepted_events(client, local_id))
            await asyncio.sleep(0.07)
            assert not task.done()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = original
        client._send_order_status_report.assert_not_called()
        client._edgepilot_order_fills_committed.assert_not_called()
        client._trip_stream_guard.assert_not_called()
        assert client._pending_accepted_events[local_id] is pending

    asyncio.run(run())


def test_partial_cancel_without_complete_venue_watermark_stays_unresolved():
    async def run():
        local_id, venue_id = "local", "venue"
        order = SimpleNamespace(venue_order_id=venue_id, filled_qty=Quantity.from_int(1))
        report = SimpleNamespace(filled_qty=Quantity.from_int(1), order_status=OrderStatus.CANCELED)
        pending = {"venue_order_id": venue_id, "events": [("order_report", report)]}
        client = SimpleNamespace(
            dydx_demo_reconciliation_guard=True, _startup_reconciled=True, _startup_stream_changed=False,
            _pending_accepted_events={local_id: pending}, _cache=SimpleNamespace(
                order=Mock(return_value=order), client_order_id=Mock(return_value=local_id),
                venue_order_id=Mock(return_value=venue_id)),
            _trusted_stream_report=Mock(return_value=True), _freeze_pending_order_evidence=Mock(return_value=True),
            _edgepilot_order_fills_committed=Mock(return_value=True), _TERMINAL_STATUSES={OrderStatus.CANCELED},
            _trip_stream_guard=Mock(), _send_order_status_report=Mock(), _log=Mock(),
        )
        original = EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS
        EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = 0.02
        try:
            # 已落账的一部分成交不能排除后续区块中尚未到达的成交。
            task = asyncio.create_task(EXECUTION.DydxExecutionClient._flush_accepted_events(client, local_id))
            await asyncio.sleep(0.07)
            assert not task.done()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        finally:
            EXECUTION._DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = original
        client._send_order_status_report.assert_not_called()
        client._edgepilot_order_fills_committed.assert_not_called()
        client._trip_stream_guard.assert_not_called()
        assert client._pending_accepted_events[local_id] is pending
    asyncio.run(run())


def test_zero_ioc_reconciles_in_real_engine_before_account_thaw():
    async def run(with_candidate):
        loop, clock = asyncio.get_running_loop(), LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        client.dydx_demo_reconciliation_guard = True
        client._startup_reconciled, client._startup_stream_changed = True, False
        client._account_refresh_pending, client._account_refresh_generation = False, 0
        client._account_refresh_task = None
        client._account_position_updates, client._account_asset_updates, client._account_verified_fills = {}, {}, {}
        client._pending_native_fill_count = 0
        client._unconfirmed_order_evidence, client._unverified_order_candidate = False, False
        client._unconfirmed_order_timeout_task = None
        client._pending_demo_candidates, client._demo_order_candidates, client._demo_candidate_conflicts = {}, {}, set()
        client._edgepilot_account_freeze = Mock(return_value=True)
        client._edgepilot_order_fills_committed = Mock(return_value=True)
        client._edgepilot_order_terminal = Mock(return_value=False)
        client._edgepilot_zero_fill_account = AsyncMock(return_value=True)
        client._edgepilot_account_thaw = Mock(return_value=True)
        client._submitted_identities, client._pending_accepted_events, client._order_contexts = {}, {}, {}
        client._acceptance_tasks = set()
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._ws_client = SimpleNamespace(is_verified_order_identity=Mock(return_value=True), remove_order_identity=Mock())
        client.current_stream_cursor = Mock(return_value=(1, 3))
        client._sample_demo_ioc_terminal = AsyncMock(return_value=("stable-venue-evidence",))
        for name in ("_trip_stream_guard", "_trusted_stream_order_event", "_handle_stream_order_event",
                     "_handle_stream_report", "_flush_accepted_events", "_freeze_pending_order_evidence",
                     "_cleanup_confirmed_terminal", "_finish_zero_fill_account", "_handle_dict_message",
                     "_expire_unconfirmed_order_evidence"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        client._trusted_stream_report = Mock(return_value=True)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        client._submitted_identities[order.client_order_id] = {
            "strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
            "side": order.side, "quantity": order.quantity, "encoded_client_id": 1,
        }
        client._order_contexts[1] = (None, None)
        venue_id = VenueOrderId("verified-zero-ioc")
        accepted = TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue_id)
        report = OrderStatusReport(client_order_id=order.client_order_id, venue_order_id=venue_id,
                                   account_id=client.account_id, instrument_id=order.instrument_id,
                                   order_side=order.side, order_type=OrderType.MARKET, time_in_force=TimeInForce.IOC,
                                   filled_qty=Quantity.from_int(0), quantity=order.quantity,
                                   order_status=OrderStatus.CANCELED, report_id=UUID4(),
                                   ts_accepted=1, ts_last=1, ts_init=1)
        old_interval = EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS
        EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS = 0.01
        engine.start()
        try:
            # BEST_EFFORT 只冻结，不是无法绑定身份的候选；最终真实撤单仍可闭合。
            client._handle_dict_message({"type": "pending_order_evidence"})
            assert client._unconfirmed_order_evidence and not client._unverified_order_candidate
            if with_candidate:
                # 真实带高度报告与同帧候选 UUID 一致时，只移除该候选。
                client._pending_demo_candidates[order.client_order_id] = str(venue_id)
                client._unverified_order_candidate = True
            client._handle_stream_order_event(accepted, accepted=True)
            assert not client._pending_demo_candidates and not client._unverified_order_candidate
            client._handle_stream_report(report, fill=False)
            for _ in range(200):
                if order.status == OrderStatus.CANCELED:
                    break
                await asyncio.sleep(0.01)
            assert order.status == OrderStatus.CANCELED
            assert order.filled_qty == Quantity.from_int(0)
            assert client._sample_demo_ioc_terminal.await_count >= 3
            client._edgepilot_zero_fill_account.assert_not_awaited()
            client._edgepilot_account_thaw.assert_not_called()
            client._edgepilot_order_terminal.return_value = True
            for _ in range(200):
                if not client._account_refresh_pending:
                    break
                await asyncio.sleep(0.01)
            client._edgepilot_zero_fill_account.assert_awaited_once_with((1, 3), str(order.client_order_id), str(venue_id))
            client._edgepilot_account_thaw.assert_called_once_with((1, 3))
            assert not client._account_refresh_pending
            assert not any(hasattr(item, "trade_id") for item in order.events)
        finally:
            EXECUTION._DYDX_TERMINAL_POLL_INTERVAL_SECONDS = old_interval
            engine.stop()
            for task in list(client._acceptance_tasks):
                task.cancel()
            await asyncio.sleep(0)
    asyncio.run(run(with_candidate=False))
    asyncio.run(run(with_candidate=True))


def test_absent_ioc_proof_then_rejected_and_account_thaw_in_real_engine():
    async def run():
        loop, clock = asyncio.get_running_loop(), LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        client._startup_reconciled, client._startup_stream_changed = True, False
        client._account_refresh_pending, client._account_refresh_generation = False, 0
        client._account_refresh_task = None
        client._account_position_updates, client._account_asset_updates, client._account_verified_fills = {}, {}, {}
        client._pending_accepted_events, client._pending_native_fill_count = {}, 0
        client._unconfirmed_order_evidence, client._unconfirmed_order_timeout_task = False, None
        client._observed_block_height = 141
        client._submitted_identities = {order.client_order_id: {"prepared_details": {"good_til_block": 140},
                                                              "encoded_client_id": 1}}
        client._order_contexts = {1: (None, None)}
        client._edgepilot_account_freeze, client._edgepilot_account_thaw = Mock(return_value=True), Mock(return_value=True)
        client._edgepilot_absent_ioc_account = AsyncMock(side_effect=[True, True])
        client._ws_client = SimpleNamespace(remove_order_identity=Mock())
        client.current_stream_cursor = Mock(return_value=(1, 3))
        for name in ("_resolve_absent_ioc", "_freeze_pending_order_evidence", "_trip_stream_guard"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        engine.start()
        try:
            await asyncio.wait_for(client._resolve_absent_ioc(order.client_order_id), timeout=2)
            assert order.status == OrderStatus.REJECTED
            assert not any(hasattr(event, "trade_id") for event in order.events)
            assert [call.args[2] for call in client._edgepilot_absent_ioc_account.await_args_list] == ["prove", "account"]
            client._edgepilot_account_thaw.assert_called_once_with((1, 3))
            assert not client._account_refresh_pending
        finally:
            engine.stop()
            await asyncio.sleep(0)
    asyncio.run(run())


def test_candidate_expiry_uses_real_engine_and_keeps_candidate_through_thaw():
    async def run(remove_fails, fallback=False, row_appeared=False):
        loop, clock = asyncio.get_running_loop(), LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        local = order.client_order_id
        candidate = {"venue_order_id": "8ab4d85c-99fb-4c45-bc8a-61ef697bc6db", "cursor": (1, 2),
                     "status": "CANCELED", "total_filled_present": fallback, "explicit_zero_filled": fallback}
        client._startup_reconciled, client._startup_stream_changed = True, False
        client._account_refresh_pending, client._account_refresh_generation = False, 0
        client._account_refresh_task = None
        client._account_position_updates, client._account_asset_updates, client._account_verified_fills = {}, {}, {}
        client._pending_accepted_events, client._pending_native_fill_count = {}, 0
        client._pending_demo_candidates, client._demo_candidate_conflicts = {}, set()
        client._demo_order_candidates = {local: candidate}
        client._unverified_order_candidate, client._unconfirmed_order_evidence = True, True
        client._unconfirmed_order_timeout_task = None
        client._observed_block_height = 141
        client._submitted_identities = {local: {"prepared_details": {"good_til_block": 140}, "encoded_client_id": 1}}
        client._order_contexts = {1: (None, None)}
        client._absent_account_lock = asyncio.Lock()
        client._edgepilot_account_freeze = Mock(return_value=True)
        client._edgepilot_candidate_expiry = AsyncMock(return_value="order_row_appeared" if row_appeared else True)
        client._edgepilot_candidate_terminal = AsyncMock(side_effect=["no_row", "retry"] if row_appeared else None,
                                                        return_value="no_row")
        client._candidate_expiry_tasks, client._acceptance_tasks = {}, set()
        client._ws_client = SimpleNamespace(remove_order_identity=Mock(side_effect=RuntimeError() if remove_fails else None))
        client.current_stream_cursor = Mock(return_value=(1, 3))
        client._edgepilot_account_thaw = Mock(side_effect=lambda _: client._demo_order_candidates.get(local) is candidate)
        client._trip_stream_guard = Mock()
        for name in ("_resolve_candidate_expiry", "_resolve_candidate_terminal", "_freeze_pending_order_evidence"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        engine.start()
        try:
            if fallback:
                await asyncio.wait_for(client._resolve_candidate_terminal(local), timeout=2)
                task = client._candidate_expiry_tasks[local]
                await asyncio.wait_for(task, timeout=2)
                if row_appeared:
                    # 观察期间出现真实订单行时，重新启动独立真实终态证明，不产生本地拒单。
                    for _ in range(20):
                        if client._edgepilot_candidate_terminal.await_count >= 2:
                            break
                        await asyncio.sleep(0.01)
                    assert client._edgepilot_candidate_terminal.await_count >= 2
                    assert order.status == OrderStatus.SUBMITTED
                    client._edgepilot_account_thaw.assert_not_called()
                    for pending in list(client._acceptance_tasks):
                        pending.cancel()
                    await asyncio.gather(*client._acceptance_tasks, return_exceptions=True)
                    return
                client._edgepilot_candidate_terminal.assert_awaited_once_with((1, 3), str(local),
                                                                              candidate["venue_order_id"], "prove")
            else:
                await asyncio.wait_for(client._resolve_candidate_expiry(local), timeout=2)
            assert order.status == OrderStatus.REJECTED
            assert order.events[-1].reason == "client_inferred_gtb_expired_no_fills"
            assert not any(hasattr(event, "trade_id") for event in order.events)
            assert [call.args[3] for call in client._edgepilot_candidate_expiry.await_args_list] == ["prove", "account"]
            client._ws_client.remove_order_identity.assert_called_once()
            if remove_fails:
                client._edgepilot_account_thaw.assert_not_called()
                client._trip_stream_guard.assert_called_once()
                assert client._demo_order_candidates[local] is candidate
            else:
                client._edgepilot_account_thaw.assert_called_once_with((1, 3))
                assert not client._demo_order_candidates and not client._account_refresh_pending
        finally:
            engine.stop()
            await asyncio.sleep(0)
    asyncio.run(run(False))
    asyncio.run(run(True))
    asyncio.run(run(False, fallback=True))
    asyncio.run(run(False, fallback=True, row_appeared=True))


def test_candidate_terminal_replays_real_status_through_engine_before_thaw():
    async def run():
        loop, clock = asyncio.get_running_loop(), LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(10))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        local, venue = order.client_order_id, VenueOrderId("8ab4d85c-99fb-4c45-bc8a-61ef697bc6db")
        candidate = {"venue_order_id": str(venue), "cursor": (1, 2), "status": "CANCELED",
                     "total_filled_present": True, "explicit_zero_filled": True}
        client.dydx_demo_reconciliation_guard = True
        client._startup_reconciled, client._startup_stream_changed = True, False
        client._account_refresh_pending, client._account_refresh_generation = False, 0
        client._account_refresh_task = None
        client._account_position_updates, client._account_asset_updates, client._account_verified_fills = {}, {}, {}
        client._pending_accepted_events, client._pending_native_fill_count = {}, 0
        client._pending_demo_candidates, client._demo_candidate_conflicts = {}, set()
        client._demo_order_candidates, client._candidate_terminal_proofs = {local: candidate}, {}
        client._unverified_order_candidate, client._unconfirmed_order_evidence = True, True
        client._unconfirmed_order_timeout_task, client._acceptance_tasks = None, set()
        client._observed_block_height = 141
        client._submitted_identities = {local: {"strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
            "side": order.side, "quantity": order.quantity, "prepared_details": {"good_til_block": 140},
            "encoded_client_id": 1}}
        client._order_contexts, client._absent_account_lock = {1: (None, None)}, asyncio.Lock()
        client._wallet_address, client._subaccount = "dydx1test", 0
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._edgepilot_account_freeze, client._edgepilot_account_thaw = Mock(return_value=True), Mock(return_value=True)
        client._edgepilot_candidate_terminal = AsyncMock(return_value=True)
        client._edgepilot_order_fills_committed, client._edgepilot_order_terminal = Mock(return_value=True), Mock(return_value=True)
        client._edgepilot_zero_fill_account = None
        client._sample_demo_ioc_terminal = AsyncMock(return_value=None)
        client._trip_stream_guard = Mock()
        client.current_stream_cursor = Mock(return_value=(1, 3))
        client._trusted_stream_report = Mock(return_value=True)
        for name in ("_resolve_candidate_terminal", "_freeze_pending_order_evidence", "_trusted_stream_order_event",
                     "_handle_stream_order_event", "_handle_stream_report", "_flush_accepted_events"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        accepted = TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue)
        report = OrderStatusReport(client_order_id=local, venue_order_id=venue, account_id=client.account_id,
                                   instrument_id=instrument.id, order_side=order.side, order_type=OrderType.MARKET,
                                   time_in_force=TimeInForce.IOC, filled_qty=Quantity.from_int(0), quantity=order.quantity,
                                   order_status=OrderStatus.CANCELED, report_id=UUID4(), ts_accepted=1, ts_last=1, ts_init=1)
        async def native_replay(*_args):
            client._handle_stream_order_event(accepted, accepted=True)
            client._handle_stream_report(report, fill=False)
        client._ws_client = SimpleNamespace(is_verified_order_identity=Mock(return_value=True),
                                            confirm_demo_order_candidate=AsyncMock(side_effect=native_replay),
                                            remove_order_identity=Mock())
        engine.start()
        try:
            await asyncio.wait_for(client._resolve_candidate_terminal(local), timeout=3)
            assert order.status == OrderStatus.CANCELED and order.venue_order_id == venue
            assert not any(hasattr(event, "trade_id") for event in order.events)
            assert [call.args[3] for call in client._edgepilot_candidate_terminal.await_args_list] == ["prove", "account"]
            client._sample_demo_ioc_terminal.assert_not_awaited()
            client._edgepilot_account_thaw.assert_called_once_with((1, 3))
            client._trip_stream_guard.assert_not_called()
        finally:
            engine.stop()
            for task in list(client._acceptance_tasks):
                task.cancel()
            await asyncio.sleep(0)
    asyncio.run(run())


def test_candidate_expiry_proof_cannot_cross_new_private_fill_or_cursor():
    async def run(change):
        entered, release = asyncio.Event(), asyncio.Event()
        async def proof(*_args):
            entered.set()
            await release.wait()
            return True
        candidate = {"venue_order_id": "8ab4d85c-99fb-4c45-bc8a-61ef697bc6db", "cursor": (1, 2),
                     "status": "CANCELED", "total_filled_present": False, "explicit_zero_filled": False}
        order = SimpleNamespace(status=OrderStatus.SUBMITTED, venue_order_id=None, filled_qty=Quantity.from_int(0))
        client = SimpleNamespace(
            _edgepilot_candidate_expiry=proof, _startup_reconciled=True, _startup_stream_changed=False,
            _demo_order_candidates={"local": candidate}, _submitted_identities={"local": {
                "prepared_details": {"good_til_block": 100}, "encoded_client_id": 1}},
            _cache=SimpleNamespace(order=Mock(return_value=order)), _observed_block_height=101,
            _unverified_order_candidate=True, _pending_demo_candidates={}, _demo_candidate_conflicts=set(),
            _pending_accepted_events={}, _pending_native_fill_count=0, _account_position_updates={},
            _account_asset_updates={}, _account_verified_fills={}, _account_refresh_generation=0,
            _account_refresh_pending=True, _unconfirmed_order_evidence=True,
            _absent_account_lock=asyncio.Lock(), current_stream_cursor=Mock(return_value=(1, 3)),
            _freeze_pending_order_evidence=Mock(return_value=True), generate_order_rejected=Mock(),
            _trip_stream_guard=Mock(), _log=Mock(),
        )
        task = asyncio.create_task(EXECUTION.DydxExecutionClient._resolve_candidate_expiry(client, "local"))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            if change == "fill":
                client._pending_native_fill_count = 1
            elif change == "candidate":
                client._demo_candidate_conflicts.add("local")
            else:
                client.current_stream_cursor.return_value = (2, 0)
            release.set()
            await asyncio.sleep(0.05)
            client.generate_order_rejected.assert_not_called()
            assert client._account_refresh_pending
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    for change in ("fill", "candidate", "epoch"):
        asyncio.run(run(change))


def test_demo_frame_epoch_allows_same_connection_backlog_and_rejects_old_connection():
    # 原生可能已经接收后续帧；只要代次一致，不能因为序号领先而丢弃当前帧。
    client = SimpleNamespace(
        dydx_demo_reconciliation_guard=True, _startup_reconciled=True,
        _startup_stream_changed=False, _wallet_address="dydx1test", _subaccount=0,
        _delivered_stream_cursor=(3, 2), _ws_client=SimpleNamespace(
            subaccount_stream_cursor=Mock(return_value=(3, 9))),
        _handle_dict_message=Mock(), _trip_stream_guard=Mock(), _log=Mock(),
    )
    for name in ("_private_origin_is_current", "_handle_demo_private_payload"):
        setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
    handle = MethodType(EXECUTION.DydxExecutionClient._handle_msg, client)
    handle({"type": "demo_private_event", "epoch": 3, "sequence": 4,
            "payload": {"type": "subaccount_block_height", "height": 100}})
    client._handle_dict_message.assert_called_once()
    client._ws_client.subaccount_stream_cursor.return_value = (4, 0)
    handle({"type": "demo_private_event", "epoch": 3, "sequence": 5,
            "payload": {"type": "subaccount_block_height", "height": 101}})
    assert client._handle_dict_message.call_count == 1
    client._trip_stream_guard.assert_called_once()


def test_pending_order_queue_rechecks_epoch_before_dispatch():
    async def run():
        # 断线已发生但 Reconnected 回调尚未到达时，旧队列不能发送真实成交。
        client = SimpleNamespace(
            _startup_reconciled=True, _startup_stream_changed=False,
            _pending_accepted_events={"local": {"origin_epoch": 3, "venue_order_id": "venue", "events": []}},
            _private_origin_is_current=Mock(return_value=False), _trip_stream_guard=Mock(),
        )
        await EXECUTION.DydxExecutionClient._flush_accepted_events(client, "local")
        client._trip_stream_guard.assert_called_once()
        assert "local" in client._pending_accepted_events
    asyncio.run(run())


def test_real_engine_pending_fill_is_not_dispatched_after_epoch_changes():
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = ENGINE.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId("DYDX"), venue=Venue("DYDX"),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_client(client)
        client.dydx_demo_reconciliation_guard = True
        client._startup_reconciled, client._startup_stream_changed = True, False
        client._active_private_origin_epoch = 3
        client._pending_accepted_events, client._submitted_identities, client._acceptance_tasks = {}, {}, set()
        client._private_origin_is_current = Mock(return_value=True)
        client._trip_stream_guard = Mock()
        for name in ("_trusted_stream_order_event", "_handle_stream_order_event", "_flush_accepted_events"):
            setattr(client, name, MethodType(getattr(EXECUTION.DydxExecutionClient, name), client))
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                          quantity=Quantity.from_int(1))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        venue_id = VenueOrderId("epoch-order")
        order.apply(TestEventStubs.order_accepted(order, account_id=client.account_id, venue_order_id=venue_id))
        cache.update_order(order)
        fill = TestEventStubs.order_filled(order, instrument, account_id=client.account_id, venue_order_id=venue_id)
        engine.start()
        try:
            # 事件已进入真实异步队列，但在任务调度前连接发生变更。
            client._handle_stream_order_event(fill)
            assert order.client_order_id in client._pending_accepted_events
            client._private_origin_is_current.return_value = False
            await asyncio.sleep(0.05)
            assert order.filled_qty == Quantity.from_int(0)
            client._trip_stream_guard.assert_called_once()
        finally:
            engine.stop()
            await asyncio.sleep(0)
    asyncio.run(run())


def test_demo_private_typed_event_without_origin_is_rejected():
    # 新原生接口必须给私流 typed 事件标明来源，不能将旧版回调视为同一连接。
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _startup_reconciled=True,
                             _startup_stream_changed=False, _trip_stream_guard=Mock(), _log=Mock())
    event = nautilus_pyo3.PositionStatusReport(
        account_id=nautilus_pyo3.AccountId("DYDX-001"),
        instrument_id=nautilus_pyo3.InstrumentId.from_str("BTC-USD-PERP.DYDX"),
        position_side=nautilus_pyo3.PositionSide.LONG,
        quantity=nautilus_pyo3.Quantity.from_str("0.0001"), ts_last=1, ts_init=1,
    )
    EXECUTION.DydxExecutionClient._handle_msg(client, event)
    client._trip_stream_guard.assert_called_once_with("private stream event missing frame origin")


def test_same_epoch_account_snapshot_cannot_pass_after_stream_guard():
    # 同代解析失败后，即使后面排队的是有效账户快照，也不能更新账户。
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _startup_stream_changed=True,
                             _handle_demo_private_payload=Mock(), _private_origin_is_current=Mock(return_value=True),
                             _handle_account_state=Mock(), _handle_block_height=Mock(), _handle_dict_message=Mock(),
                             _trip_stream_guard=Mock(), _log=Mock())
    account = nautilus_pyo3.AccountState(
        account_id=nautilus_pyo3.AccountId("DYDX-001"), account_type=nautilus_pyo3.AccountType.MARGIN,
        balances=[], margins=[], is_reported=True, event_id=nautilus_pyo3.UUID4(), ts_event=0, ts_init=0,
    )
    for payload in (account, {"type": "subaccount_block_height", "height": 101}):
        EXECUTION.DydxExecutionClient._handle_msg(client, {"type": "demo_private_event", "epoch": 3,
                                                            "sequence": 5, "payload": payload})
    client._handle_demo_private_payload.assert_not_called()
    client._handle_account_state.assert_not_called()
    client._handle_block_height.assert_not_called()
    EXECUTION.DydxExecutionClient._handle_msg(client, {"type": "block_height", "height": 102})
    client._handle_dict_message.assert_not_called()
    fence = {"type": "subaccount_stream_fence", "epoch": 3, "sequence": 5}
    EXECUTION.DydxExecutionClient._handle_msg(client, fence)
    client._handle_dict_message.assert_called_once_with(fence)
