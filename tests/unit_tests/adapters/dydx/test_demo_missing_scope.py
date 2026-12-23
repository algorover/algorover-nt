"""真实引擎验证缺单保护只影响已标记的 dYdX 模拟盘。"""
import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.model.enums import AccountType, OrderSide, OrderStatus
from nautilus_trader.model.identifiers import ClientId, Venue
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.mocks.exec_clients import MockLiveExecutionClient
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs

ROOT = Path(__file__).resolve().parents[4]
def load(name, path):
    spec = importlib.util.spec_from_file_location(name, ROOT / path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module
engine_source = load('dydx_demo_scope_engine', 'nautilus_trader/live/execution_engine.py')
client_source = load('dydx_demo_scope_client', 'nautilus_trader/adapters/dydx/execution.py')


def test_setter_restricts_enable_to_disconnected_testnet():
    client = SimpleNamespace(_wallet_address=None, _is_testnet=True)
    setter = client_source.DydxExecutionClient.set_dydx_demo_reconciliation_guard
    setter(client, True)
    assert client.dydx_demo_reconciliation_guard is True
    with pytest.raises(ValueError):
        setter(SimpleNamespace(_wallet_address=None, _is_testnet=False), True)
    with pytest.raises(ValueError):
        setter(SimpleNamespace(_wallet_address='connected', _is_testnet=True), True)


async def scenario(venue, demo, failure, explicit=True):
    loop = asyncio.get_running_loop()
    clock = LiveClock()
    cache = TestComponentStubs.cache()
    bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
    engine = engine_source.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock,
                                                config=LiveExecEngineConfig(open_check_open_only=False))
    instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue(venue))
    cache.add_instrument(instrument)
    client = MockLiveExecutionClient(loop=loop, client_id=ClientId(venue), venue=Venue(venue),
                                     account_type=AccountType.MARGIN, base_currency=None,
                                     instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
    client.dydx_demo_reconciliation_guard = demo
    engine.register_client(client)
    order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                       quantity=Quantity.from_int(1))
    cache.add_order(order, client_id=client.id if explicit else None)
    order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
    order.apply(TestEventStubs.order_accepted(order, account_id=client.account_id))
    cache.update_order(order)
    client.generate_order_status_reports = AsyncMock(side_effect=RuntimeError('offline') if failure else None,
                                                     return_value=[])
    engine._handle_missing_orders_at_venue = AsyncMock()
    await engine._check_orders_consistency()
    checked = engine._handle_missing_orders_at_venue.await_args.args[0]
    assert (order.client_order_id in checked) is (not (venue == 'DYDX' and demo and failure))
    client.generate_order_status_report = AsyncMock(side_effect=RuntimeError('offline') if failure else None,
                                                    return_value=None)
    engine._handle_event_with_tracking = Mock()
    await engine._resolve_order_not_found_at_venue(order)
    if venue == 'DYDX' and demo:
        engine._handle_event_with_tracking.assert_not_called()
        client.generate_order_status_report.assert_awaited_once()
    else:
        # 其它 venue 与 live 走通用路径：按路由查询；查不到才发终态，查询失败保持未决。
        assert client.generate_order_status_report.await_count == 1
        if failure:
            engine._handle_event_with_tracking.assert_not_called()
        else:
            engine._handle_event_with_tracking.assert_called_once()


@pytest.mark.parametrize(('venue', 'demo', 'failure', 'explicit'), [
    ('DYDX', True, True, True), ('DYDX', True, False, True), ('DYDX', True, True, False),
    ('DYDX', False, True, True), ('DYDX', False, False, True), ('DYDX', False, True, False),
    ('SIM', False, True, True), ('SIM', False, False, True), ('SIM', False, True, False),
])
def test_missing_order_protection_is_confined_to_demo(venue, demo, failure, explicit):
    asyncio.run(scenario(venue, demo, failure, explicit))


@pytest.mark.parametrize(('venue', 'demo'), [('DYDX', True), ('DYDX', False), ('SIM', False)])
def test_inflight_timeout_only_dydx_demo_defers(venue, demo):
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = engine_source.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue(venue))
        cache.add_instrument(instrument)
        client = MockLiveExecutionClient(loop=loop, client_id=ClientId(venue), venue=Venue(venue),
                                         account_type=AccountType.MARGIN, base_currency=None,
                                         instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        client.dydx_demo_reconciliation_guard = demo
        engine.register_client(client)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                           quantity=Quantity.from_int(1))
        cache.add_order(order, client_id=client.id)
        order.apply(TestEventStubs.order_submitted(order, account_id=client.account_id))
        cache.update_order(order)
        engine._recon_check_retries[order.client_order_id] = engine.inflight_check_max_retries
        engine._execute_command = Mock()
        engine._resolve_inflight_order = Mock()
        await engine._check_inflight_orders()
        if venue == 'DYDX' and demo:
            engine._execute_command.assert_called_once()
            engine._resolve_inflight_order.assert_not_called()
        else:
            engine._execute_command.assert_not_called()
            engine._resolve_inflight_order.assert_called_once_with(order)
    asyncio.run(run())


def test_unknown_dydx_account_cannot_use_unrelated_default_route():
    from nautilus_trader.model.identifiers import AccountId
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = engine_source.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue('DYDX'))
        cache.add_instrument(instrument)
        demo = MockLiveExecutionClient(loop=loop, client_id=ClientId('DYDX'), venue=Venue('DYDX'),
                                       account_type=AccountType.MARGIN, base_currency=None,
                                       instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        demo.dydx_demo_reconciliation_guard = True
        engine.register_client(demo)
        order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                           quantity=Quantity.from_int(1))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=AccountId('OTHER-123')))
        order.apply(TestEventStubs.order_accepted(order, account_id=AccountId('OTHER-123')))
        cache.update_order(order)
        # 模拟 default 指向其他交易所；不能借它推断该 dYdX 订单属于 live。
        fallback = MockLiveExecutionClient(loop=loop, client_id=ClientId('FALLBACK'), venue=Venue('SIM'),
                                           account_type=AccountType.MARGIN, base_currency=None,
                                           instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        engine.register_default_client(fallback)
        engine._routing_map.pop(Venue('DYDX'), None)
        assert engine._is_dydx_demo_order(order)
        assert engine._dydx_client_for_order(order) is None
        engine._handle_event_with_tracking = Mock()
        await engine._resolve_order_not_found_at_venue(order)
        engine._handle_event_with_tracking.assert_not_called()
    asyncio.run(run())


def test_demo_mass_identity_mismatch_fails_before_any_engine_mutation():
    from nautilus_trader.core.uuid import UUID4
    from nautilus_trader.execution.reports import ExecutionMassStatus
    from nautilus_trader.model.identifiers import AccountId
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = engine_source.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        demo = MockLiveExecutionClient(loop=loop, client_id=ClientId('DYDX'), venue=Venue('DYDX'),
                                       account_type=AccountType.MARGIN, base_currency=None,
                                       instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        demo.dydx_demo_reconciliation_guard = True
        async def wrong(_lookback):
            return ExecutionMassStatus(client_id=ClientId('UNKNOWN'), account_id=AccountId('DYDX-001'),
                                       venue=Venue('DYDX'), report_id=UUID4(), ts_init=1)
        demo.generate_mass_status = wrong
        engine.register_client(demo)
        engine._reconcile_execution_mass_status = Mock()
        assert not await engine.reconcile_execution_state()
        engine._reconcile_execution_mass_status.assert_not_called()
    asyncio.run(run())



def test_direct_mass_with_unknown_or_wrong_account_cannot_enter_generic_reconciliation():
    from nautilus_trader.core.uuid import UUID4
    from nautilus_trader.execution.reports import ExecutionMassStatus
    from nautilus_trader.model.identifiers import AccountId
    async def run():
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        cache = TestComponentStubs.cache()
        bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
        engine = engine_source.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
        demo = MockLiveExecutionClient(loop=loop, client_id=ClientId('DYDX'), venue=Venue('DYDX'),
                                       account_type=AccountType.MARGIN, base_currency=None,
                                       instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
        demo.dydx_demo_reconciliation_guard = True
        engine.register_client(demo)
        engine._adjust_mass_status_fills = Mock()
        for client_id, account_id in [(ClientId('UNKNOWN'), demo.account_id),
                                      (demo.id, AccountId('OTHER-123'))]:
            mass = ExecutionMassStatus(client_id=client_id, account_id=account_id, venue=Venue('DYDX'),
                                       report_id=UUID4(), ts_init=1)
            assert not engine._reconcile_execution_mass_status(mass)
        engine._adjust_mass_status_fills.assert_not_called()
        assert not cache.orders()
    asyncio.run(run())
