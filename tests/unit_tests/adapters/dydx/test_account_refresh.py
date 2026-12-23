"""dYdX 成交后的私流屏障和 Host 快照交接。"""

import asyncio
import importlib.util
from pathlib import Path
from types import MethodType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.objects import Quantity


source = Path(__file__).resolve().parents[4] / "nautilus_trader/adapters/dydx/execution.py"
spec = importlib.util.spec_from_file_location("dydx_account_refresh_source", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def client_for_refresh():
    client = SimpleNamespace(
        dydx_demo_reconciliation_guard=True,
        _startup_reconciled=True, _startup_stream_changed=False, _edgepilot_baseline_committed=True,
        _account_refresh_pending=False, _account_refresh_generation=0, _account_refresh_height=0,
        _unconfirmed_order_evidence=False, _unverified_order_candidate=False,
        _unconfirmed_order_timeout_task=None, _acceptance_tasks=set(),
        _pending_demo_candidates={}, _pending_demo_candidate_metadata={}, _demo_order_candidates={},
        _demo_candidate_conflicts=set(), _candidate_expiry_tasks={}, _edgepilot_candidate_expiry=None,
        _edgepilot_candidate_terminal=None,
        _pending_native_fill_count=0,
        _account_refresh_event_height=0, _account_refresh_event_ns=0,
        _account_position_updates={}, _account_asset_updates={}, _account_verified_fills={},
        _observed_block_height=100, _observed_block_time_ns=99, _clock=SimpleNamespace(timestamp_ns=Mock(return_value=100)),
        _order_submitter=SimpleNamespace(record_block=Mock()),
        _account_refresh_task=None,
        _flat_baseline_cursor=(1, 3), _delivered_stream_cursor=(1, 3), _pending_accepted_events={},
        _submitted_identities={}, _order_contexts={}, _cache=SimpleNamespace(order=Mock()),
        _wallet_address="dydx1test", _subaccount=0,
        _ws_client=SimpleNamespace(subaccount_stream_cursor=Mock(return_value=(1, 3)), remove_order_identity=Mock(),
                                   is_subaccount_ready=Mock(return_value=True)),
        _edgepilot_account_change=AsyncMock(return_value=True), _edgepilot_stream_dirty=Mock(),
        _edgepilot_order_terminal=Mock(return_value=True),
        _edgepilot_zero_fill_account=AsyncMock(return_value=True),
        _edgepilot_account_freeze=Mock(return_value=True), _edgepilot_account_thaw=Mock(return_value=True),
        _set_connected=Mock(), _log=Mock(),
    )
    for name in ("_baseline_stream_cursor", "current_stream_cursor", "_trip_stream_guard",
                 "_stream_allows_action", "_handle_account_change", "_queue_account_evidence", "_refresh_account_after_change",
                 "_handle_dict_message", "_cleanup_confirmed_terminal", "_freeze_pending_order_evidence",
                 "_expire_unconfirmed_order_evidence", "_handle_block_height", "_finish_zero_fill_account",
                 "_schedule_candidate_resolution"):
        setattr(client, name, MethodType(getattr(module.DydxExecutionClient, name), client))
    return client


def change(**overrides):
    return {"type": "subaccount_state_changed", "positions": True, "assets": True,
            "transfers": False, "rewards": False, "unknown": False, "block_height": 101,
            "position_updates": [{"address": "dydx1test", "subaccount_number": 0, "market": "BTC-USD",
                                  "side": "LONG", "status": "OPEN", "size": "0.0001"}],
            "asset_updates": [{"address": "dydx1test", "subaccount_number": 0, "asset_id": "0",
                               "symbol": "USDC", "side": "LONG", "size": "100"}],
            "verified_fills": [], **overrides}


def progress_head(client):
    client._observed_block_height += 1
    client._clock.timestamp_ns.return_value += 1
    client._observed_block_time_ns = client._clock.timestamp_ns.return_value


def test_unconfirmed_cancel_freezes_and_account_refresh_cannot_skip_open_order():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        order = SimpleNamespace(is_closed=False, venue_order_id="venue-1")
        client._cache.order.return_value = order
        client._handle_dict_message({"type": "pending_order_evidence"})
        assert not client._unverified_order_candidate
        assert not client._stream_allows_action()
        client._edgepilot_account_freeze.assert_called_once()
        client._handle_dict_message(change())
        progress_head(client)
        await asyncio.sleep(0.12)
        client._edgepilot_account_change.assert_not_awaited()
        client._edgepilot_account_thaw.assert_not_called()
        # 测试仅模拟可信终态已在引擎落地，不以等待时间推断订单最终性。
        order.is_closed = True
        await client._account_refresh_task
        assert client._stream_allows_action()
        client._edgepilot_account_thaw.assert_called_once()
    asyncio.run(run())


def test_unbound_order_candidate_requires_same_frame_fence_and_resets_on_conflict():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        first = "e15d35d6-759a-4572-a85e-05d21c99bc02"
        second = "e15d35d6-759a-4572-a85e-05d21c99bc03"
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        client._handle_dict_message({"type": "demo_order_candidate", "client_order_id": "local-1",
                                     "venue_order_id": first, "status": "CANCELED",
                                     "total_filled_present": False, "explicit_zero_filled": False,
                                     "observed_fields_json": "{}"})
        assert client._pending_demo_candidates == {"local-1": first}
        assert not client._demo_order_candidates and client._account_refresh_pending
        # 同帧 fence 前不能把原生尚未完全交付的消息当成可信候选。
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        assert client._demo_order_candidates["local-1"] == {"venue_order_id": first, "cursor": (1, 4),
                                                            "status": "CANCELED", "total_filled_present": False,
                                                            "explicit_zero_filled": False,
                                                            "observed_fields_sha256": "44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"}
        client._handle_dict_message({"type": "demo_order_candidate", "client_order_id": "local-1",
                                     "venue_order_id": second, "status": "CANCELED",
                                     "total_filled_present": False, "explicit_zero_filled": False,
                                     "observed_fields_json": "{}"})
        assert "local-1" in client._demo_candidate_conflicts
        assert not client._pending_demo_candidates and not client._demo_order_candidates
        assert client._unverified_order_candidate and client._account_refresh_pending
        client._trip_stream_guard("disconnect")
        assert not client._pending_demo_candidates and not client._demo_order_candidates
        assert not client._demo_candidate_conflicts
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._ws_client.subaccount_stream_cursor.return_value = (1, 5)
        client._handle_dict_message({"type": "demo_order_candidate", "client_order_id": "local-1",
                                     "venue_order_id": first, "status": "CANCELED",
                                     "total_filled_present": False, "explicit_zero_filled": False,
                                     "observed_fields_json": "{}"})
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        assert not client._pending_demo_candidates and not client._demo_order_candidates
        assert client._unverified_order_candidate and client._account_refresh_pending
    asyncio.run(run())


def test_candidate_resolution_switches_to_real_terminal_when_status_changes():
    async def run():
        client = client_for_refresh()
        started, finish = asyncio.Event(), asyncio.Event()
        seen = []
        async def expiry(_local):
            started.set()
            await finish.wait()
        async def terminal(local):
            seen.append(local)
        client._edgepilot_candidate_expiry, client._edgepilot_candidate_terminal = object(), object()
        client._resolve_candidate_expiry, client._resolve_candidate_terminal = expiry, terminal
        client._demo_order_candidates["local"] = {"status": "BEST_EFFORT_CANCELED", "explicit_zero_filled": False}
        client._schedule_candidate_resolution("local")
        await started.wait()
        client._demo_order_candidates["local"] = {"status": "CANCELED", "explicit_zero_filled": True}
        client._schedule_candidate_resolution("local")
        finish.set()
        for _ in range(10):
            await asyncio.sleep(0)
            if seen:
                break
        assert seen == ["local"]
    asyncio.run(run())


def test_new_terminal_after_local_inference_remains_frozen_for_reproof():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local"] = {"encoded_client_id": 17}
        venue = "e15d35d6-759a-4572-a85e-05d21c99bc02"
        client._cache.order.return_value = SimpleNamespace(status=OrderStatus.REJECTED)
        client._demo_order_candidates["local"] = {"venue_order_id": venue, "cursor": (1, 3),
            "status": "BEST_EFFORT_CANCELED", "total_filled_present": False, "explicit_zero_filled": False}
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        client._handle_dict_message({"type": "demo_order_candidate", "client_order_id": "local",
            "venue_order_id": venue, "status": "CANCELED", "total_filled_present": True,
            "explicit_zero_filled": True, "observed_fields_json": "{}"})
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        assert not client._startup_stream_changed and client._account_refresh_pending
        assert client._demo_order_candidates["local"]["status"] == "CANCELED"
        client._edgepilot_account_thaw.assert_not_called()
        client._edgepilot_stream_dirty.assert_not_called()
    asyncio.run(run())


def test_unconfirmed_cancel_timeout_keeps_waiting_without_assuming_finality():
    async def run():
        client = client_for_refresh()
        old = module._DYDX_UNCONFIRMED_ORDER_TIMEOUT_SECONDS
        module._DYDX_UNCONFIRMED_ORDER_TIMEOUT_SECONDS = 0.01
        try:
            client._handle_dict_message({"type": "pending_order_evidence"})
            await asyncio.sleep(0.035)
            assert not client._unconfirmed_order_timeout_task.done()
            client._unconfirmed_order_timeout_task.cancel()
            await asyncio.gather(client._unconfirmed_order_timeout_task, return_exceptions=True)
        finally:
            module._DYDX_UNCONFIRMED_ORDER_TIMEOUT_SECONDS = old
        assert not client._startup_stream_changed
        assert not client._stream_allows_action()
        client._edgepilot_account_thaw.assert_not_called()
    asyncio.run(run())


def test_account_refresh_waits_past_deadline_for_unresolved_order():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        order = SimpleNamespace(is_closed=False, venue_order_id="venue-1")
        client._cache.order.return_value = order
        old = module._DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS
        module._DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS = 0.02
        try:
            client._handle_dict_message({"type": "pending_order_evidence"})
            client._handle_dict_message(change())
            progress_head(client)
            await asyncio.sleep(0.12)
            # 超时不构成最终状态，账户仍冻结，后续真实终态仍可解冻。
            assert not client._account_refresh_task.done()
            assert not client._startup_stream_changed
            client._edgepilot_account_thaw.assert_not_called()
            order.is_closed = True
            await client._account_refresh_task
            client._edgepilot_account_thaw.assert_called_once()
        finally:
            module._DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS = old
            if client._unconfirmed_order_timeout_task is not None:
                client._unconfirmed_order_timeout_task.cancel()
    asyncio.run(run())


def test_zero_fill_account_waits_for_host_terminal_then_retries():
    async def run():
        client = client_for_refresh()
        client._account_refresh_pending = True
        client._cache.order.return_value = SimpleNamespace(
            status=OrderStatus.CANCELED, venue_order_id="venue-1", filled_qty=Quantity.from_int(0),
        )
        client._edgepilot_order_terminal.return_value = False
        client._edgepilot_zero_fill_account.side_effect = ["retry", True]
        task = asyncio.create_task(client._finish_zero_fill_account("local-1", "venue-1"))
        await asyncio.sleep(0.12)
        client._edgepilot_zero_fill_account.assert_not_awaited()
        client._edgepilot_account_thaw.assert_not_called()
        client._edgepilot_order_terminal.return_value = True
        await asyncio.wait_for(task, timeout=2)
        assert client._edgepilot_zero_fill_account.await_count == 2
        client._edgepilot_account_thaw.assert_called_once_with((1, 3))
        assert not client._account_refresh_pending
    asyncio.run(run())


def test_zero_fill_account_does_not_thaw_after_stream_changes_during_check():
    async def run():
        client = client_for_refresh()
        client._account_refresh_pending = True
        client._cache.order.return_value = SimpleNamespace(
            status=OrderStatus.CANCELED, venue_order_id="venue-1", filled_qty=Quantity.from_int(0),
        )
        entered, resume = asyncio.Event(), asyncio.Event()
        async def verify(*_args):
            entered.set()
            await resume.wait()
            return True
        client._edgepilot_zero_fill_account.side_effect = verify
        task = asyncio.create_task(client._finish_zero_fill_account("local-1", "venue-1"))
        await entered.wait()
        client._account_refresh_generation += 1
        resume.set()
        await asyncio.sleep(0.05)
        client._edgepilot_account_thaw.assert_not_called()
        assert client._account_refresh_pending
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())


def test_unbound_candidate_blocks_other_fill_account_refresh():
    async def run():
        client = client_for_refresh()
        client._unverified_order_candidate = True
        client._handle_dict_message({"type": "verified_fill_evidence", "verified_fills": [
            {"trade_id": "trade-1", "venue_order_id": "venue-1", "created_at_height": 101},
        ]})
        progress_head(client)
        await asyncio.sleep(0.12)
        client._edgepilot_account_change.assert_not_awaited()
        client._edgepilot_account_thaw.assert_not_called()
        # 只有候选被独立归属后，普通账户刷新才可继续。
        client._unverified_order_candidate = False
        await client._account_refresh_task
        client._edgepilot_account_thaw.assert_called_once()
    asyncio.run(run())


def test_native_buffered_fill_blocks_account_thaw_until_identity_and_engine_deliver():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._cache.order.return_value = SimpleNamespace(is_closed=True, venue_order_id="venue-1")
        # 成交先到且账户状态随后变化；即使订单缓存已终态也不能越过原生缓冲区。
        client._handle_dict_message({"type": "pending_order_evidence"})
        client._handle_dict_message({"type": "pending_fill_count", "count": 1})
        client._handle_dict_message(change())
        progress_head(client)
        await asyncio.sleep(0.12)
        client._edgepilot_account_change.assert_not_awaited()
        client._edgepilot_account_thaw.assert_not_called()
        client._pending_accepted_events["local-1"] = object()
        client._handle_dict_message({"type": "pending_fill_count", "count": 0})
        await asyncio.sleep(0.05)
        client._edgepilot_account_change.assert_not_awaited()
        client._pending_accepted_events.clear()
        await client._account_refresh_task
        client._edgepilot_account_thaw.assert_called_once()
    asyncio.run(run())


def test_disconnect_with_buffered_fill_never_thaws():
    async def run():
        client = client_for_refresh()
        client._handle_dict_message({"type": "pending_order_evidence"})
        client._handle_dict_message({"type": "pending_fill_count", "count": 1})
        client._handle_dict_message(change())
        progress_head(client)
        client._handle_dict_message({"type": "private_stream_error", "reason": "reconnect"})
        await client._account_refresh_task
        assert client._startup_stream_changed
        client._edgepilot_account_thaw.assert_not_called()
    asyncio.run(run())


def test_new_frame_height_before_pending_callback_cannot_thaw_old_snapshot():
    async def run():
        client = client_for_refresh()
        entered, release = asyncio.Event(), asyncio.Event()

        async def verify(_cursor, _evidence):
            entered.set()
            await release.wait()
            return True

        client._edgepilot_account_change.side_effect = verify
        client._handle_dict_message(change())
        progress_head(client)
        await entered.wait()
        # native 接收帧时先推进原生游标；该帧 block_height 先于 pending 回调抵达。
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        client._handle_dict_message({"type": "block_height", "height": 102, "time": None})
        release.set()
        await asyncio.sleep(0.05)
        client._edgepilot_account_thaw.assert_not_called()
        assert not client._stream_allows_action()
        client._handle_dict_message({"type": "pending_order_evidence"})
        client._handle_dict_message({"type": "pending_fill_count", "count": 1})
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        await asyncio.sleep(0.05)
        client._edgepilot_account_thaw.assert_not_called()
        assert not client._stream_allows_action()
        client._account_refresh_task.cancel()
        try:
            await client._account_refresh_task
        except asyncio.CancelledError:
            pass
    asyncio.run(run())


def test_refresh_waits_for_delivered_fence_engine_and_host_confirmation():
    async def run():
        client = client_for_refresh()
        release = asyncio.Event()
        async def verify(cursor, evidence):
            assert cursor == (1, 4)
            assert evidence["minimum_height"] == 101
            assert not client._pending_accepted_events
            await release.wait()
            return True
        client._edgepilot_account_change.side_effect = verify
        client._pending_accepted_events["order"] = object()
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        client._handle_dict_message(change())
        progress_head(client)
        assert not client._stream_allows_action()
        await asyncio.sleep(0.03)
        client._edgepilot_account_change.assert_not_awaited()
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        await asyncio.sleep(0.03)
        client._edgepilot_account_change.assert_not_awaited()
        client._pending_accepted_events.clear()
        await asyncio.sleep(0.03)
        assert client._edgepilot_account_change.await_args.args[0] == (1, 4)
        assert not client._stream_allows_action()
        release.set()
        await client._account_refresh_task
        assert client._stream_allows_action()
        client._edgepilot_stream_dirty.assert_not_called()
    asyncio.run(run())


def test_refresh_retries_when_snapshot_overlaps_a_later_change():
    async def run():
        client = client_for_refresh()
        async def verify(cursor, evidence):
            if cursor == (1, 3):
                client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
                client._handle_dict_message(change(block_height=102))
                progress_head(client)
                client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
                return False
            return True
        client._edgepilot_account_change.side_effect = verify
        client._handle_dict_message(change())
        progress_head(client)
        await client._account_refresh_task
        assert client._edgepilot_account_change.await_args_list[0].args[1]["minimum_height"] == 101
        assert client._edgepilot_account_change.await_args_list[1].args[1]["minimum_height"] == 102
        assert client._stream_allows_action()
    asyncio.run(run())


def test_unknown_or_unverified_account_state_stays_blocked():
    async def run():
        for event in (change(unknown=True), change(transfers=True), change(assets="yes"), change(block_height=0)):
            client = client_for_refresh()
            client._handle_dict_message(event)
            assert client._startup_stream_changed and not client._stream_allows_action()
            client._edgepilot_stream_dirty.assert_called_once()
        client = client_for_refresh()
        client._edgepilot_account_change.return_value = False
        client._handle_dict_message(change())
        progress_head(client)
        await client._account_refresh_task
        assert client._startup_stream_changed and not client._stream_allows_action()
        client._edgepilot_stream_dirty.assert_called_once()
    asyncio.run(run())


def test_disconnect_or_epoch_change_cannot_release_pending_refresh():
    async def run():
        client = client_for_refresh()
        client._ws_client.subaccount_stream_cursor.return_value = (2, 1)
        client._delivered_stream_cursor = (2, 1)
        client._handle_dict_message(change())
        progress_head(client)
        await client._account_refresh_task
        assert client._startup_stream_changed and not client._stream_allows_action()
        client._edgepilot_account_change.assert_not_awaited()
        client = client_for_refresh()
        client._pending_accepted_events["order"] = object()
        client._handle_dict_message(change())
        client._handle_dict_message({"type": "private_stream_error", "reason": "reconnect"})
        await client._account_refresh_task
        assert client._startup_stream_changed and not client._stream_allows_action()
        client._edgepilot_account_change.assert_not_awaited()
    asyncio.run(run())


def test_terminal_identity_is_retained_until_journal_confirmation():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._order_contexts[17] = (None, None)
        client._cache.order.return_value = SimpleNamespace(is_closed=True, venue_order_id="venue-1")
        client._edgepilot_order_terminal.return_value = False
        async def verify(_cursor, _minimum_height):
            client._ws_client.remove_order_identity.assert_not_called()
            assert "local-1" in client._submitted_identities
            return True
        client._edgepilot_account_change.side_effect = verify
        client._handle_dict_message(change())
        progress_head(client)
        await asyncio.sleep(0.15)
        client._edgepilot_order_terminal.assert_called_with("local-1", "venue-1")
        client._edgepilot_account_thaw.assert_not_called()
        client._ws_client.remove_order_identity.assert_not_called()
        client._edgepilot_order_terminal.return_value = True
        await client._account_refresh_task
        client._ws_client.remove_order_identity.assert_called_once()
        assert not client._submitted_identities and not client._order_contexts
        client._edgepilot_account_freeze.assert_called_once()
        client._edgepilot_account_thaw.assert_called_once_with((1, 3))
        assert client._stream_allows_action()
    asyncio.run(run())


def test_thaw_cursor_race_invalidates_verification():
    async def run():
        client = client_for_refresh()
        def commit(_cursor):
            client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
            return True
        client._edgepilot_account_thaw.side_effect = commit
        client._handle_dict_message(change())
        progress_head(client)
        await client._account_refresh_task
        assert client._startup_stream_changed and not client._stream_allows_action()
        client._edgepilot_stream_dirty.assert_called_once()
        client._edgepilot_account_thaw.assert_called_once()
    asyncio.run(run())


def test_retry_waits_for_journal_then_resumes():
    async def run():
        client = client_for_refresh()
        client._edgepilot_account_change.side_effect = ["retry", True]
        client._handle_dict_message(change())
        progress_head(client)
        await client._account_refresh_task
        assert client._edgepilot_account_change.await_count == 2
        assert not client._account_refresh_pending and client._stream_allows_action()
        assert client._startup_reconciled and not client._startup_stream_changed
        client._edgepilot_account_freeze.assert_called_once()
        client._edgepilot_account_thaw.assert_called_once()
        client._edgepilot_stream_dirty.assert_not_called()
    asyncio.run(run())


def test_multiple_verified_account_changes_each_freeze_then_resume():
    async def run():
        client = client_for_refresh()
        client._handle_dict_message(change(block_height=101))
        progress_head(client)
        await client._account_refresh_task
        assert client._stream_allows_action()
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        client._handle_dict_message({"type": "subaccount_stream_fence", "epoch": 1, "sequence": 4})
        client._handle_dict_message(change(block_height=102))
        progress_head(client)
        assert not client._stream_allows_action()
        await client._account_refresh_task
        assert client._stream_allows_action()
        assert client._edgepilot_account_freeze.call_count == 2
        assert client._edgepilot_account_change.await_count == 2
        assert client._edgepilot_account_thaw.call_args_list[1].args == ((1, 4),)
        client._edgepilot_stream_dirty.assert_not_called()
    asyncio.run(run())


def test_fill_without_position_update_waits_for_new_head_and_checks_rest_snapshot():
    async def run():
        client = client_for_refresh()
        client._handle_dict_message({"type": "verified_fill_evidence", "verified_fills": [
            {"trade_id": "trade-1", "venue_order_id": "venue-1", "created_at_height": 101},
        ]})
        assert client._account_refresh_pending
        await asyncio.sleep(0.07)
        # 成交之后仍须等独立的新链头，才能请求 Host 核验账户快照。
        client._edgepilot_account_change.assert_not_awaited()
        progress_head(client)
        await client._account_refresh_task
        evidence = client._edgepilot_account_change.await_args.args[1]
        assert evidence["minimum_height"] == 101
        assert evidence["verified_fills"] == [
            {"trade_id": "trade-1", "venue_order_id": "venue-1", "created_at_height": 101},
        ]
        assert evidence["position_updates"] == [] and evidence["asset_updates"] == []
        assert client._stream_allows_action()
    asyncio.run(run())


def test_invalid_absolute_update_and_conflicting_fills_fail_closed():
    async def run():
        client = client_for_refresh()
        client._handle_dict_message(change(position_updates=[{
            "address": "different", "subaccount_number": 0, "market": "BTC-USD",
            "side": "LONG", "status": "OPEN", "size": "1",
        }]))
        assert client._startup_stream_changed
        client = client_for_refresh()
        first = {"trade_id": "trade-1", "venue_order_id": "venue-1", "created_at_height": 101}
        second = {**first, "venue_order_id": "venue-2"}
        client._handle_dict_message({"type": "verified_fill_evidence", "verified_fills": [first]})
        client._handle_dict_message({"type": "verified_fill_evidence", "verified_fills": [second]})
        await client._account_refresh_task
        assert client._startup_stream_changed and not client._stream_allows_action()
        client._edgepilot_stream_dirty.assert_called_once()
    asyncio.run(run())


def test_terminal_context_is_removed_only_after_journal_confirms():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._order_contexts[17] = (None, None)
        client._cache.order.return_value = SimpleNamespace(is_closed=True, venue_order_id="venue-1")
        def verify(_local, _venue):
            client._ws_client.remove_order_identity.assert_not_called()
            return client._edgepilot_order_terminal.call_count > 1
        client._edgepilot_order_terminal = Mock(side_effect=verify)
        await client._cleanup_confirmed_terminal("local-1", "venue-1")
        assert client._edgepilot_order_terminal.call_count == 2
        client._ws_client.remove_order_identity.assert_called_once()
        assert not client._submitted_identities and not client._order_contexts
    asyncio.run(run())


def test_native_identity_cleanup_failure_keeps_stream_frozen():
    async def run():
        client = client_for_refresh()
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._order_contexts[17] = (None, None)
        client._cache.order.return_value = SimpleNamespace(is_closed=True, venue_order_id="venue-1")
        client._edgepilot_order_terminal = Mock(return_value=True)
        # 模拟原生候选身份锁中毒，不能将清理异常当成成功。
        client._ws_client.remove_order_identity.side_effect = RuntimeError("identity gate unavailable")
        await client._cleanup_confirmed_terminal("local-1", "venue-1")
        assert client._startup_stream_changed
        assert "local-1" in client._submitted_identities and 17 in client._order_contexts
        assert not client._stream_allows_action()
    asyncio.run(run())


def test_zero_fill_cleanup_failure_never_calls_host_thaw():
    async def run():
        client = client_for_refresh()
        client._account_refresh_pending = True
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._order_contexts[17] = (None, None)
        client._cache.order.return_value = SimpleNamespace(
            status=OrderStatus.CANCELED, venue_order_id="venue-1", filled_qty=Quantity.from_int(0), is_closed=True,
        )
        # 模拟原生锁错误；Host 仍处于冻结阶段，不得请求 thaw。
        client._ws_client.remove_order_identity.side_effect = RuntimeError("identity gate unavailable")
        await client._finish_zero_fill_account("local-1", "venue-1")
        client._ws_client.remove_order_identity.assert_called_once()
        client._edgepilot_account_thaw.assert_not_called()
        assert client._startup_stream_changed and not client._stream_allows_action()
        assert "local-1" in client._submitted_identities
    asyncio.run(run())


def test_absent_group_second_cleanup_failure_never_calls_host_thaw():
    async def run():
        client = client_for_refresh()
        client._account_refresh_pending = True
        client._edgepilot_absent_ioc_account = AsyncMock(return_value=True)
        first = SimpleNamespace(status=OrderStatus.SUBMITTED, venue_order_id=None,
                                filled_qty=Quantity.from_int(0), is_closed=False,
                                strategy_id="strategy", instrument_id="BTC-USD-PERP.DYDX")
        second = SimpleNamespace(status=OrderStatus.REJECTED, venue_order_id=None,
                                 filled_qty=Quantity.from_int(0), is_closed=True)
        client._submitted_identities = {
            "local-1": {"encoded_client_id": 17, "prepared_details": {"good_til_block": 99}},
            "local-2": {"encoded_client_id": 18, "prepared_details": {"good_til_block": 99}},
        }
        client._order_contexts = {17: (None, None), 18: (None, None)}
        client._cache.order.side_effect = lambda local: first if local == "local-1" else second
        client.generate_order_rejected = Mock(side_effect=lambda **_: (
            setattr(first, "status", OrderStatus.REJECTED), setattr(first, "is_closed", True)))
        client._ws_client.remove_order_identity.side_effect = [None, RuntimeError("second identity cleanup failed")]
        # 两个本地拒单均已闭合时，第二个原生清理失败也不能释放 Host 账户。
        await asyncio.wait_for(module.DydxExecutionClient._resolve_absent_ioc(client, "local-1"), timeout=2)
        assert client._ws_client.remove_order_identity.call_count == 2
        client._edgepilot_account_thaw.assert_not_called()
        assert client._startup_stream_changed and not client._stream_allows_action()
        assert "local-2" in client._submitted_identities
    asyncio.run(run())


def test_zero_fill_thaw_declined_after_cleanup_stays_guarded():
    async def run():
        client = client_for_refresh()
        client._account_refresh_pending = True
        client._submitted_identities["local-1"] = {"encoded_client_id": 17}
        client._order_contexts[17] = (None, None)
        client._cache.order.return_value = SimpleNamespace(
            status=OrderStatus.CANCELED, venue_order_id="venue-1", filled_qty=Quantity.from_int(0), is_closed=True,
        )
        client._edgepilot_account_thaw.return_value = False
        await client._finish_zero_fill_account("local-1", "venue-1")
        client._ws_client.remove_order_identity.assert_called_once()
        client._edgepilot_account_thaw.assert_called_once()
        assert client._startup_stream_changed and not client._stream_allows_action()
    asyncio.run(run())
