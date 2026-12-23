"""以真实 Nautilus 缓存和执行引擎验证 dYdX 冷启动仓位对账。"""

import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace

import pytest

from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus, PositionStatusReport
from nautilus_trader.model.enums import OmsType, OrderSide, PositionSide
from nautilus_trader.model.identifiers import AccountId, ClientId, PositionId, StrategyId, Venue
from nautilus_trader.model.position import Position
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs

ROOT = Path(__file__).resolve().parents[4]
spec = importlib.util.spec_from_file_location('dydx_restart_engine', ROOT / 'nautilus_trader/live/execution_engine.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def setup_engine():
    loop = asyncio.new_event_loop()
    clock = LiveClock()
    cache = TestComponentStubs.cache()
    bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
    engine = module.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock)
    engine._clients[ClientId('DYDX')] = SimpleNamespace(dydx_demo_reconciliation_guard=True, venue=Venue('DYDX'),
                                                        account_id=AccountId('DYDX-001'))
    instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue('DYDX'))
    cache.add_instrument(instrument)
    factory = OrderFactory(trader_id=TestIdStubs.trader_id(), strategy_id=StrategyId('S-001'), clock=clock)
    order = factory.market(instrument_id=instrument.id, order_side=OrderSide.BUY, quantity=instrument.make_qty(100))
    fill = TestEventStubs.order_filled(order, instrument=instrument, account_id=AccountId('DYDX-001'),
                                       position_id=PositionId('P-1'), last_qty=instrument.make_qty(100), ts_event=1)
    # 重启时仅用真实成交事件还原 NETTING 缓存，绝不由交易所仓位快照造成交。
    cache.add_position(Position(instrument, fill), OmsType.NETTING)
    return loop, engine, cache, instrument


def position_report(instrument, quantity):
    return PositionStatusReport(account_id=AccountId('DYDX-001'), instrument_id=instrument.id,
                                position_side=PositionSide.LONG, quantity=instrument.make_qty(quantity),
                                report_id=UUID4(), ts_last=1, ts_init=1)


def mass_for(instrument, quantity=None):
    mass = ExecutionMassStatus(client_id=ClientId('DYDX'), account_id=AccountId('DYDX-001'),
                               venue=Venue('DYDX'), report_id=UUID4(), ts_init=1)
    if quantity is not None:
        mass.add_position_reports([position_report(instrument, quantity)])
    return mass


def test_restored_position_matches_without_synthetic_trades():
    loop, engine, cache, instrument = setup_engine()
    try:
        assert engine._reconcile_execution_mass_status(mass_for(instrument, 100))
        assert not cache.orders()
        assert len(cache.positions_open()) == 1
        assert len(cache.positions_open()[0].events) == 1
    finally:
        loop.close()


@pytest.mark.parametrize('quantity', [None, 101])
def test_missing_or_mismatched_position_fails_before_any_mutation(quantity):
    loop, engine, cache, instrument = setup_engine()
    try:
        assert not engine._reconcile_execution_mass_status(mass_for(instrument, quantity))
        assert not cache.orders()
        assert len(cache.positions_open()[0].events) == 1
        assert not engine._reconcile_position_report(position_report(instrument, 101))
    finally:
        loop.close()


def test_baseline_does_not_restore_without_funding_watermark():
    from types import MethodType, SimpleNamespace
    from unittest.mock import AsyncMock, Mock, patch

    source = ROOT / 'tests/unit_tests/adapters/dydx/test_flat_baseline.py'
    flat_spec = importlib.util.spec_from_file_location('dydx_restart_flat', source)
    flat = importlib.util.module_from_spec(flat_spec)
    flat_spec.loader.exec_module(flat)
    loop, engine, cache, instrument = setup_engine()
    restored_position = cache.positions_open()[0]
    fill = restored_position.events[0]
    cache.reset()
    cache.add_instrument(instrument)
    client = flat.make_client()
    client._cache = cache
    client._verify_restored_positions = MethodType(flat.module.DydxExecutionClient._verify_restored_positions, client)
    account = client._http_client.request_account_snapshot_evidence.return_value
    account['open_position_count'] = 1
    account['open_positions'] = [{'market': str(instrument.raw_symbol), 'status': 'OPEN',
                                  'side': 'LONG', 'size': str(fill.last_qty)}]
    client._http_client.request_all_fill_ids.return_value = [str(fill.trade_id)]
    client.generate_fill_reports.return_value = [SimpleNamespace(
        trade_id=fill.trade_id, venue_order_id=fill.venue_order_id, instrument_id=fill.instrument_id,
        order_side=fill.order_side, last_qty=fill.last_qty, last_px=fill.last_px,
        commission=fill.commission, ts_event=fill.ts_event,
    )]
    # 模拟 Host 已验证持久的真实检查点后恢复事件；生产仍须提供可信检查点。
    def restore(_evidence):
        cache.add_position(restored_position, OmsType.NETTING)
        return True
    client._edgepilot_restore_checkpoint = Mock(side_effect=restore)
    client._http_client.request_funding_payments_evidence = AsyncMock(return_value={
        'address': 'dydx1test', 'subaccount_number': 0, 'total_results': 0,
        'response_age_seconds': 0, 'payments': [],
    })
    async def run():
        with patch.object(flat.module.asyncio, 'sleep', new_callable=AsyncMock):
            return await flat.module.DydxExecutionClient._generate_flat_baseline(client)
    try:
        with pytest.raises(RuntimeError, match='funding processing watermark is unavailable'):
            loop.run_until_complete(run())
        evidence = client._edgepilot_confirm_baseline.call_args.args[0]
        assert all(round_data['funding_coverage_complete'] is False for round_data in evidence['rounds'])
        assert client._http_client.request_funding_payments_evidence.await_count == 2
        client._edgepilot_restore_checkpoint.assert_not_called()
        assert not cache.orders()
        assert not cache.positions_open()
    finally:
        loop.close()


def test_full_engine_startup_uses_verified_restored_position():
    from nautilus_trader.common.providers import InstrumentProvider
    from nautilus_trader.model.enums import AccountType
    from nautilus_trader.test_kit.mocks.exec_clients import MockLiveExecutionClient

    loop, engine, cache, instrument = setup_engine()
    client = MockLiveExecutionClient(loop=loop, client_id=ClientId('DYDX'), venue=Venue('DYDX'),
                                     account_type=AccountType.MARGIN, base_currency=None,
                                     instrument_provider=InstrumentProvider(), msgbus=engine._msgbus,
                                     cache=cache, clock=LiveClock())
    client._check_startup_stream = lambda: None
    client.dydx_demo_reconciliation_guard = True
    confirmed = []
    client._finish_startup_reconciliation = confirmed.append
    async def generate(_lookback):
        return mass_for(instrument, 100)
    client.generate_mass_status = generate
    engine._clients.pop(ClientId('DYDX'))
    engine.register_client(client)
    try:
        assert loop.run_until_complete(engine.reconcile_execution_state())
        assert confirmed == [True]
        assert not cache.orders()
        assert len(cache.positions_open()[0].events) == 1
    finally:
        loop.close()


@pytest.mark.parametrize('fault', ['no_fill', 'quantity', 'wrong_market', 'different_round', 'missing_status'])
def test_checkpoint_restoration_requires_matching_complete_evidence(fault):
    from types import SimpleNamespace
    from copy import deepcopy

    source = ROOT / 'tests/unit_tests/adapters/dydx/test_flat_baseline.py'
    flat_spec = importlib.util.spec_from_file_location('dydx_restart_validation', source)
    flat = importlib.util.module_from_spec(flat_spec)
    flat_spec.loader.exec_module(flat)
    loop, _engine, cache, instrument = setup_engine()
    fill = cache.positions_open()[0].events[0]
    row = {'market': str(instrument.raw_symbol), 'status': 'OPEN', 'side': 'LONG', 'size': str(fill.last_qty)}
    fill_row = {'trade_id': str(fill.trade_id), 'venue_order_id': str(fill.venue_order_id),
                'instrument_id': str(fill.instrument_id), 'side': 'BUY', 'quantity': str(fill.last_qty),
                'price': str(fill.last_px), 'commission': str(fill.commission), 'ts_event_ns': fill.ts_event}
    rounds = [{'open_positions': [row], 'fills': [fill_row]}, {'open_positions': [deepcopy(row)]}]
    if fault == 'no_fill':
        rounds[0]['fills'] = []
    elif fault == 'quantity':
        row['size'] = '101'
        rounds[1]['open_positions'][0]['size'] = '101'
    elif fault == 'wrong_market':
        row['market'] = 'OTHER'
        rounds[1]['open_positions'][0]['market'] = 'OTHER'
    elif fault == 'different_round':
        rounds[1]['open_positions'][0]['size'] = '101'
    else:
        del row['status']
        del rounds[1]['open_positions'][0]['status']
    client = SimpleNamespace(_cache=cache, account_id=AccountId('DYDX-001'), venue=Venue('DYDX'))
    try:
        with pytest.raises(RuntimeError):
            flat.module.DydxExecutionClient._verify_restored_positions(client, rounds)
        assert not cache.orders()
    finally:
        loop.close()


def test_other_venue_keeps_existing_netting_route():
    from unittest.mock import Mock

    loop, engine, _cache, _instrument = setup_engine()
    sim_instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue('SIM'))
    engine._reconcile_position_report_netting = Mock(return_value=True)
    report = PositionStatusReport(account_id=AccountId('SIM-001'), instrument_id=sim_instrument.id,
                                  position_side=PositionSide.LONG, quantity=sim_instrument.make_qty(1),
                                  report_id=UUID4(), ts_last=1, ts_init=1)
    try:
        assert engine._reconcile_position_report(report)
        engine._reconcile_position_report_netting.assert_called_once_with(report)
    finally:
        loop.close()
