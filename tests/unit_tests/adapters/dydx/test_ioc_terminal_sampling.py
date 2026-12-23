"""dYdX IOC 状态多轮核对的离线测试。"""

import asyncio
import importlib.util
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

from nautilus_trader.execution.reports import FillReport
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.enums import OrderSide, OrderStatus
from nautilus_trader.model.identifiers import InstrumentId, Venue, VenueOrderId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs

source = Path(__file__).resolve().parents[4] / "nautilus_trader/adapters/dydx/execution.py"
spec = importlib.util.spec_from_file_location("dydx_ioc_sampling_source", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_ioc_sample_requires_exact_order_fill_and_journal_evidence():
    async def run():
        wallet, number, local, venue = "dydx1fixture", 0, "local", VenueOrderId("venue")
        details = {"account_address": wallet, "subaccount_number": number, "client_order_id": 42,
                   "client_metadata": 77, "clob_pair_id": 1, "order_flags": 0, "good_til_block": 140,
                   "submission_block_height": 100, "reduce_only": False, "price": "100", "size": "10"}
        namespace = uuid.UUID("0f9da948-a6fb-4c45-9edc-4685c3f3317d")
        row = {"venue_order_id": str(venue), "subaccount_id": str(uuid.uuid5(namespace, f"{wallet}-{number}")),
               "subaccount_number": number, "numeric_id": 42, "client_metadata": 77, "clob_pair_id": 1,
               "order_flags": 0, "good_til_block": 140, "market": "BTC-USD", "side": "BUY",
               "order_type": "LIMIT", "time_in_force": "IOC", "post_only": False, "reduce_only": False,
               "status": "CANCELED", "created_at_height": 101, "updated_at_height": 102,
               "price": "100", "size": "10", "total_filled": "0"}
        identity = {"prepared_details": details}
        order = SimpleNamespace(instrument_id=InstrumentId.from_str("BTC-USD-PERP.DYDX"), side=OrderSide.BUY,
                                filled_qty=Quantity.from_int(0), events=[])
        status = SimpleNamespace(order_status=OrderStatus.CANCELED, filled_qty=order.filled_qty)
        client = SimpleNamespace(_submitted_identities={local: identity}, current_stream_cursor=Mock(return_value=(1, 2)),
                                 _wallet_address=wallet, _subaccount=number, _observed_block_height=141,
                                 _observed_block_time_ns=1,
                                 _http_client=SimpleNamespace(request_all_order_identities=AsyncMock(return_value=[row])),
                                 generate_fill_reports=AsyncMock(return_value=[]),
                                 _edgepilot_order_fills_committed=Mock(return_value=True),
                                 _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1)))
        sample = lambda: module.DydxExecutionClient._sample_demo_ioc_terminal(client, local, venue, order, status)
        assert await sample() is not None
        client._http_client.request_all_order_identities.return_value = [
            {**row, "venue_order_id": "old-venue", "created_at_height": 1}, row,
        ]
        assert await sample() is not None  # 历史数字 ID 复用不能覆盖当前完整身份。
        client._http_client.request_all_order_identities.return_value = [row, dict(row)]
        assert await sample() is None  # 同一交易所 ID 重复仍然不能确认。
        client._http_client.request_all_order_identities.return_value = [row]
        row["created_at_height"] = None
        assert await sample() is None  # 未绑定生命周期不能只凭数字 ID 认领。
        row["created_at_height"] = 101
        row["status"] = "BEST_EFFORT_CANCELED"
        assert await sample() is None
        row["status"] = "CANCELED"
        client._observed_block_height = 140
        assert await sample() is None  # GTB 当块尚不构成到期。
        client._observed_block_height = 141
        client._edgepilot_order_fills_committed.return_value = False
        assert await sample() is None
        client._edgepilot_order_fills_committed.return_value = True
        client._http_client.request_all_order_identities.side_effect = TimeoutError()
        assert await sample() is None  # 查询失败不能当作空记录。
        client._http_client.request_all_order_identities.side_effect = None
        instrument = TestInstrumentProvider.default_fx_ccy("AUD/USD", venue=Venue("DYDX"))
        real_order = TestComponentStubs.order_factory().market(instrument_id=instrument.id, order_side=OrderSide.BUY,
                                                               quantity=Quantity.from_int(10))
        event = TestEventStubs.order_filled(real_order, instrument, venue_order_id=venue, last_qty=Quantity.from_int(7))
        fill = FillReport(account_id=event.account_id, instrument_id=event.instrument_id, venue_order_id=venue,
                          trade_id=event.trade_id, order_side=event.order_side, last_qty=event.last_qty,
                          last_px=event.last_px, commission=event.commission, liquidity_side=event.liquidity_side,
                          report_id=UUID4(), ts_event=event.ts_event, ts_init=event.ts_init,
                          client_order_id=event.client_order_id)
        order.events, order.filled_qty = [event], Quantity.from_int(7)
        status.filled_qty, row["total_filled"] = order.filled_qty, "7"
        client.generate_fill_reports.return_value = [fill]
        assert await sample() is not None
        client.generate_fill_reports.return_value = []
        assert await sample() is None  # 部分成交缺任意一笔时不能确认。
        client.generate_fill_reports.return_value = [fill, fill]
        assert await sample() is None
    asyncio.run(run())


def test_absent_order_proof_cannot_cross_private_stream_change():
    async def run():
        local = "local"
        order = SimpleNamespace(venue_order_id=None, filled_qty=Quantity.from_int(0),
                                status=OrderStatus.SUBMITTED, strategy_id="strategy", instrument_id="instrument")
        entered, resume = asyncio.Event(), asyncio.Event()
        async def callback(_cursor, _local, _phase):
            entered.set()
            await resume.wait()
            return True
        client = SimpleNamespace(_edgepilot_absent_ioc_account=callback,
                                 _startup_reconciled=True, _startup_stream_changed=False,
                                 _submitted_identities={local: {"prepared_details": {"good_til_block": 140}}},
                                 _cache=SimpleNamespace(order=Mock(return_value=order)),
                                 current_stream_cursor=Mock(return_value=(1, 2)), _observed_block_height=141,
                                 _pending_accepted_events={}, _pending_native_fill_count=0,
                                 _account_position_updates={}, _account_asset_updates={}, _account_verified_fills={},
                                 _account_refresh_task=None, _account_refresh_generation=0,
                                 _freeze_pending_order_evidence=Mock(return_value=True),
                                 generate_order_rejected=Mock())
        task = asyncio.create_task(module.DydxExecutionClient._resolve_absent_ioc(client, local))
        await entered.wait()
        client._account_refresh_generation += 1
        resume.set()
        await asyncio.sleep(0.05)
        client.generate_order_rejected.assert_not_called()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())


def test_anonymous_private_candidate_blocks_absence_proof():
    async def run():
        local = "local"
        order = SimpleNamespace(venue_order_id=None, filled_qty=Quantity.from_int(0), status=OrderStatus.SUBMITTED)
        callback = AsyncMock(return_value=True)
        client = SimpleNamespace(_edgepilot_absent_ioc_account=callback,
                                 _startup_reconciled=True, _startup_stream_changed=False,
                                 _submitted_identities={local: {"prepared_details": {"good_til_block": 140}}},
                                 _cache=SimpleNamespace(order=Mock(return_value=order)),
                                 current_stream_cursor=Mock(return_value=(1, 2)), _observed_block_height=141,
                                 _pending_accepted_events={}, _pending_native_fill_count=0,
                                 _unverified_order_candidate=True, _account_position_updates={},
                                 _account_asset_updates={}, _account_verified_fills={}, _account_refresh_task=None)
        task = asyncio.create_task(module.DydxExecutionClient._resolve_absent_ioc(client, local))
        await asyncio.sleep(0.05)
        callback.assert_not_awaited()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())


def test_multiple_absent_orders_are_proven_individually_before_group_thaw():
    async def run():
        orders = {key: SimpleNamespace(venue_order_id=None, filled_qty=Quantity.from_int(0),
                                       status=OrderStatus.SUBMITTED, is_closed=False,
                                       strategy_id="strategy", instrument_id="instrument")
                  for key in ("local-1", "local-2")}
        identities = {key: {"prepared_details": {"good_til_block": 140}, "encoded_client_id": i}
                      for i, key in enumerate(orders, 1)}
        second_allowed = asyncio.Event()
        async def callback(_cursor, local_id, phase):
            if phase == "prove" and local_id == "local-2":
                await second_allowed.wait()
            if phase == "account":
                assert all(item.status == OrderStatus.REJECTED for item in orders.values())
            return True
        def reject(**kwargs):
            item = orders[kwargs["client_order_id"]]
            item.status, item.is_closed = OrderStatus.REJECTED, True
        client = SimpleNamespace(_edgepilot_absent_ioc_account=callback,
                                 _startup_reconciled=True, _startup_stream_changed=False,
                                 _submitted_identities=identities, _cache=SimpleNamespace(order=Mock(side_effect=orders.get)),
                                 current_stream_cursor=Mock(return_value=(1, 2)), _observed_block_height=141,
                                 _pending_accepted_events={}, _pending_native_fill_count=0,
                                 _account_position_updates={}, _account_asset_updates={}, _account_verified_fills={},
                                 _account_refresh_task=None, _account_refresh_generation=0,
                                 _account_refresh_pending=False, _unconfirmed_order_evidence=False,
                                 _unconfirmed_order_timeout_task=None, _order_contexts={1: None, 2: None},
                                 _edgepilot_account_freeze=Mock(return_value=True),
                                 _edgepilot_account_thaw=Mock(return_value=True),
                                 _ws_client=SimpleNamespace(remove_order_identity=Mock()),
                                 _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1)),
                                 generate_order_rejected=Mock(side_effect=reject), _trip_stream_guard=Mock())
        client._freeze_pending_order_evidence = lambda: module.DydxExecutionClient._freeze_pending_order_evidence(client)
        tasks = [asyncio.create_task(module.DydxExecutionClient._resolve_absent_ioc(client, key)) for key in orders]
        for _ in range(30):
            if orders["local-1"].is_closed:
                break
            await asyncio.sleep(0.01)
        assert orders["local-1"].status == OrderStatus.REJECTED
        assert not orders["local-2"].is_closed
        client._edgepilot_account_thaw.assert_not_called()
        second_allowed.set()
        await asyncio.wait_for(asyncio.gather(*tasks), timeout=3)
        client._edgepilot_account_thaw.assert_called_once()
        assert not client._account_refresh_pending
        assert not client._submitted_identities
    asyncio.run(run())


def test_absence_group_preserves_real_fill_evidence_until_host_confirms():
    async def run():
        local = "local-1"
        order = SimpleNamespace(venue_order_id=None, filled_qty=Quantity.from_int(0),
                                status=OrderStatus.SUBMITTED, is_closed=False,
                                strategy_id="strategy", instrument_id="instrument")
        fill = {"trade_id": "real-fill", "venue_order_id": "other-venue", "created_at_height": 140}
        allow, attempted = asyncio.Event(), asyncio.Event()
        async def callback(_cursor, _local, phase, evidence=None):
            assert evidence["verified_fills"] == [fill]
            assert evidence["position_updates"] == [] and evidence["asset_updates"] == []
            if phase == "prove":
                return True
            attempted.set()
            return True if allow.is_set() else "retry"
        def reject(**_kwargs):
            order.status, order.is_closed = OrderStatus.REJECTED, True
        client = SimpleNamespace(_edgepilot_absent_ioc_account=callback,
                                 _startup_reconciled=True, _startup_stream_changed=False,
                                 _submitted_identities={local: {"prepared_details": {"good_til_block": 140},
                                                               "encoded_client_id": 1}},
                                 _cache=SimpleNamespace(order=Mock(return_value=order)),
                                 current_stream_cursor=Mock(return_value=(1, 2)), _observed_block_height=142,
                                 _observed_block_time_ns=2, _account_refresh_event_height=140,
                                 _account_refresh_event_ns=1, _account_refresh_height=140,
                                 _pending_accepted_events={}, _pending_native_fill_count=0,
                                 _account_position_updates={}, _account_asset_updates={},
                                 _account_verified_fills={"real-fill": fill}, _account_refresh_task=None,
                                 _account_refresh_generation=0, _account_refresh_pending=False,
                                 _unconfirmed_order_evidence=False, _unconfirmed_order_timeout_task=None,
                                 _order_contexts={1: None}, _edgepilot_account_freeze=Mock(return_value=True),
                                 _edgepilot_account_thaw=Mock(return_value=True),
                                 _ws_client=SimpleNamespace(remove_order_identity=Mock()),
                                 _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1)),
                                 generate_order_rejected=Mock(side_effect=reject), _trip_stream_guard=Mock())
        client._freeze_pending_order_evidence = lambda: module.DydxExecutionClient._freeze_pending_order_evidence(client)
        task = asyncio.create_task(module.DydxExecutionClient._resolve_absent_ioc(client, local))
        await asyncio.wait_for(attempted.wait(), timeout=2)
        assert client._account_verified_fills == {"real-fill": fill}
        client._edgepilot_account_thaw.assert_not_called()
        allow.set()
        await asyncio.wait_for(task, timeout=2)
        client._edgepilot_account_thaw.assert_called_once()
        assert not client._account_verified_fills and not client._account_refresh_pending
    asyncio.run(run())
