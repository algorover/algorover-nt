"""验证 dYdX 普通撤单不会越过策略、标的或方向边界。"""
import asyncio
import importlib.util
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import AccountId, StrategyId, Venue, VenueOrderId
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs

ROOT = Path(__file__).resolve().parents[4]
spec = importlib.util.spec_from_file_location('dydx_cancel_scope', ROOT / 'nautilus_trader/adapters/dydx/execution.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def setup_orders():
    cache = TestComponentStubs.cache()
    clock = LiveClock()
    trader = TestIdStubs.trader_id()
    instrument = TestInstrumentProvider.default_fx_ccy('AUD/USD', venue=Venue('DYDX'))
    cache.add_instrument(instrument)
    orders = []
    factories = {name: OrderFactory(trader_id=trader, strategy_id=StrategyId(name), clock=clock)
                 for name in ('S-001', 'S-002')}
    account = AccountId('DYDX-001')
    for index, (strategy, side) in enumerate([('S-001', OrderSide.BUY), ('S-002', OrderSide.BUY), ('S-001', OrderSide.SELL)], 1):
        factory = factories[strategy]
        order = factory.market(instrument_id=instrument.id, order_side=side, quantity=instrument.make_qty(100))
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order, account_id=account))
        order.apply(TestEventStubs.order_accepted(order, account_id=account, venue_order_id=VenueOrderId(str(index))))
        cache.update_order(order)
        orders.append(order)
    mapping = {order.client_order_id: (index, 0) for index, order in enumerate(orders, 1)}
    submitter = SimpleNamespace(cancel_orders_batch=AsyncMock())
    client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _stream_allows_action=Mock(return_value=True), _order_submitter=submitter,
                             _cache=cache, venue=Venue('DYDX'), account_id=account, trader_id=trader,
                             _resolve_persisted_pair=Mock(side_effect=mapping.get),
                             _order_contexts={i: (None, None) for i in range(1, 4)},
                             _trip_stream_guard=Mock(), _log=Mock())
    def command(strategy='S-001', side=OrderSide.NO_ORDER_SIDE):
        return CancelAllOrders(trader_id=trader, strategy_id=StrategyId(strategy), instrument_id=instrument.id,
                               order_side=side, command_id=UUID4(), ts_init=1)
    return client, orders, command


@pytest.mark.parametrize(('side', 'expected'), [(OrderSide.NO_ORDER_SIDE, [1, 3]), (OrderSide.BUY, [1]),
                                                (OrderSide.SELL, [3])])
def test_cancel_all_stays_in_strategy_instrument_and_side_scope(side, expected):
    client, orders, command = setup_orders()
    asyncio.run(module.DydxExecutionClient._cancel_all_orders(client, command(side=side)))
    batch = client._order_submitter.cancel_orders_batch.await_args.args[0]
    assert sorted(item[1] for item in batch) == expected
    assert client._resolve_persisted_pair.call_count == len(expected)
    assert all(item[1] != 2 for item in batch)  # 同标的其他实例必须原样保留。
    client._trip_stream_guard.assert_not_called()


def test_missing_strategy_target_never_expands_scope():
    client, _orders, command = setup_orders()
    asyncio.run(module.DydxExecutionClient._cancel_all_orders(client, command(strategy='S-003')))
    client._order_submitter.cancel_orders_batch.assert_not_awaited()
    client._resolve_persisted_pair.assert_not_called()


def test_target_closed_during_preparation_blocks_entire_batch():
    client, orders, command = setup_orders()
    def resolve(order_id):
        orders[0].apply(TestEventStubs.order_canceled(orders[0]))
        client._cache.update_order(orders[0])
        return (1, 0)
    client._resolve_persisted_pair.side_effect = resolve
    asyncio.run(module.DydxExecutionClient._cancel_all_orders(client, command(side=OrderSide.BUY)))
    client._order_submitter.cancel_orders_batch.assert_not_awaited()
    client._trip_stream_guard.assert_called_once()


def make_cancel(order, strategy=None, venue_order_id=None):
    from nautilus_trader.execution.messages import CancelOrder
    return CancelOrder(trader_id=order.trader_id, strategy_id=StrategyId(strategy) if strategy else order.strategy_id,
                       instrument_id=order.instrument_id, client_order_id=order.client_order_id,
                       venue_order_id=venue_order_id or order.venue_order_id, command_id=UUID4(), ts_init=1)


def make_batch(order, cancels):
    from nautilus_trader.execution.messages import BatchCancelOrders
    return BatchCancelOrders(trader_id=order.trader_id, strategy_id=order.strategy_id,
                             instrument_id=order.instrument_id, cancels=cancels, command_id=UUID4(), ts_init=1)


def prepare_single(client):
    client._order_submitter.cancel_order = AsyncMock()
    client.generate_order_cancel_rejected = Mock()
    client._clock = SimpleNamespace(timestamp_ns=Mock(return_value=1))


def test_single_cancel_rejects_another_strategy_and_account():
    client, orders, _ = setup_orders()
    prepare_single(client)
    asyncio.run(module.DydxExecutionClient._cancel_order(client, make_cancel(orders[1], strategy='S-001')))
    client._order_submitter.cancel_order.assert_not_awaited()
    client.generate_order_cancel_rejected.assert_called_once()
    client.generate_order_cancel_rejected.reset_mock()
    client.account_id = AccountId('DYDX-999')
    asyncio.run(module.DydxExecutionClient._cancel_order(client, make_cancel(orders[0])))
    client._order_submitter.cancel_order.assert_not_awaited()
    client.generate_order_cancel_rejected.assert_called_once()


def test_single_cancel_accepts_own_order_and_rejects_changed_venue_id():
    client, orders, _ = setup_orders()
    prepare_single(client)
    asyncio.run(module.DydxExecutionClient._cancel_order(client, make_cancel(orders[0], venue_order_id=VenueOrderId('wrong'))))
    client._order_submitter.cancel_order.assert_not_awaited()
    asyncio.run(module.DydxExecutionClient._cancel_order(client, make_cancel(orders[0])))
    assert client._order_submitter.cancel_order.await_args.kwargs['client_order_id'] == 1


def test_batch_cancel_rejects_mixed_strategy_before_any_dispatch():
    client, orders, _ = setup_orders()
    command = make_batch(orders[0], [make_cancel(orders[0]), make_cancel(orders[1])])
    asyncio.run(module.DydxExecutionClient._batch_cancel_orders(client, command))
    client._order_submitter.cancel_orders_batch.assert_not_awaited()
    client._trip_stream_guard.assert_called_once()


def test_batch_cancel_own_orders_and_rechecks_changed_target():
    client, orders, _ = setup_orders()
    command = make_batch(orders[0], [make_cancel(orders[0]), make_cancel(orders[2])])
    asyncio.run(module.DydxExecutionClient._batch_cancel_orders(client, command))
    assert sorted(row[1] for row in client._order_submitter.cancel_orders_batch.await_args.args[0]) == [1, 3]
    client, orders, _ = setup_orders()
    command = make_batch(orders[0], [make_cancel(orders[0])])
    def resolve(_order_id):
        orders[0].apply(TestEventStubs.order_canceled(orders[0]))
        client._cache.update_order(orders[0])
        return (1, 0)
    client._resolve_persisted_pair.side_effect = resolve
    asyncio.run(module.DydxExecutionClient._batch_cancel_orders(client, command))
    client._order_submitter.cancel_orders_batch.assert_not_awaited()
    client._trip_stream_guard.assert_called_once()
