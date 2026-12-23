"""真实执行引擎：缺单核对应遵守默认交易所路由和查询结果。"""

import asyncio
import importlib.util
from pathlib import Path
from unittest.mock import AsyncMock, Mock

from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.mocks.exec_clients import MockLiveExecutionClient
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


source = Path(__file__).resolve().parents[4] / "nautilus_trader/live/execution_engine.py"
spec = importlib.util.spec_from_file_location("dydx_missing_order_engine", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


async def check_venue_routing(query_fails, use_default=False):
    loop = asyncio.get_running_loop()
    clock = LiveClock()
    cache = TestComponentStubs.cache()
    bus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=clock)
    engine = module.LiveExecutionEngine(loop=loop, msgbus=bus, cache=cache, clock=clock,
                                        config=LiveExecEngineConfig(open_check_open_only=False))
    instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD")
    cache.add_instrument(instrument)
    client = MockLiveExecutionClient(loop=loop, client_id=ClientId("ROUTER" if use_default else "SIM"),
                                     venue=None if use_default else Venue("SIM"),
                                     account_type=AccountType.MARGIN, base_currency=None,
                                     instrument_provider=InstrumentProvider(), msgbus=bus, cache=cache, clock=clock)
    engine.register_client(client)
    order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                      quantity=Quantity.from_int(1))
    cache.add_order(order)  # 默认提交不带 client_id，必须由 venue 路由。
    order.apply(TestEventStubs.order_submitted(order))
    order.apply(TestEventStubs.order_accepted(order))
    cache.update_order(order)
    assert cache.client_id(order.client_order_id) is None
    client.generate_order_status_reports = AsyncMock(side_effect=RuntimeError("offline") if query_fails else None,
                                                     return_value=[])
    engine._handle_missing_orders_at_venue = AsyncMock()
    await engine._check_orders_consistency()
    checked = engine._handle_missing_orders_at_venue.await_args.args[0]
    # 非 dYdX 模拟盘保留原来的候选集合，即使批量查询失败。
    assert order.client_order_id in checked
    if not query_fails:
        # 无显式 client ID 时按交易所路由到默认客户端查询；查询失败保持未决，不发终态。
        client.generate_order_status_report = AsyncMock(side_effect=RuntimeError("offline"))
        engine._handle_event_with_tracking = Mock()
        await engine._resolve_order_not_found_at_venue(order)
        client.generate_order_status_report.assert_awaited_once()
        engine._handle_event_with_tracking.assert_not_called()


def test_default_venue_routing_is_checked_after_successful_query():
    asyncio.run(check_venue_routing(query_fails=False))


def test_failed_venue_query_is_not_used_for_missing_order_detection():
    asyncio.run(check_venue_routing(query_fails=True))


def test_default_client_routing_is_checked_after_successful_query():
    asyncio.run(check_venue_routing(query_fails=False, use_default=True))
