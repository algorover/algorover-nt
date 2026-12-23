"""dYdX 双快照冷启动与 Host 日志交接的离线回归。"""

import asyncio
import importlib.util
from pathlib import Path
from types import MethodType
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import Mock
from unittest.mock import patch

import pytest

from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce


source = Path(__file__).resolve().parents[4] / "nautilus_trader/adapters/dydx/execution.py"
spec = importlib.util.spec_from_file_location("dydx_flat_baseline_source", source)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def make_client():
    account = {"address": "dydx1test", "subaccount_number": 0,
               "latest_processed_block_height": 100, "open_position_count": 0, "response_age_seconds": 0,
               "open_positions": [], "asset_positions": [], "equity": "100", "free_collateral": "90"}
    fill = SimpleNamespace(trade_id="fill-1", venue_order_id="venue-1", instrument_id="BTC-USD-PERP.DYDX",
                           order_side=OrderSide.BUY, last_qty="0.0001", last_px="60000.0",
                           commission="0.01 USDC", ts_event=1)
    identity = {"venue_order_id": "venue-1", "subaccount_id": "account-uuid", "subaccount_number": 0,
                "numeric_id": 7, "client_metadata": 4, "market": "BTC-USD", "clob_pair_id": 0,
                "order_flags": 0, "side": "BUY", "size": "0.0001", "price": "60000",
                "time_in_force": "IOC", "good_til_block": 140, "good_til_block_time": None,
                "status": "FILLED", "created_at_height": 100, "updated_at_height": 101,
                "reduce_only": False, "post_only": False, "order_type": "MARKET", "total_filled": "0.0001"}
    client = SimpleNamespace(
        dydx_demo_reconciliation_guard=True,
        _is_testnet=True, _wallet_address="dydx1test", _subaccount=0,
        _edgepilot_account_fingerprint="a" * 64, _edgepilot_resolve_pair=Mock(),
        _edgepilot_confirm_baseline=Mock(return_value=True), _edgepilot_stream_dirty=Mock(),
        _edgepilot_record_prepared=Mock(),
        _edgepilot_begin_baseline=Mock(return_value=True), _edgepilot_broadcast_guard=Mock(),
        _edgepilot_account_change=AsyncMock(), _edgepilot_account_freeze=Mock(), _edgepilot_account_thaw=Mock(),
        _startup_stream_changed=False, _startup_reconciled=False, _edgepilot_baseline_committed=False,
        _delivered_stream_cursor=(1, 3), _flat_baseline_cursor=None,
        _pending_accepted_events={}, _submitted_identities={},
        _cache=SimpleNamespace(orders_open=Mock(return_value=[]), orders_inflight=Mock(return_value=[]),
                               positions_open=Mock(return_value=[])),
        _ws_client=SimpleNamespace(subaccount_stream_cursor=Mock(return_value=(1, 3)),
                                   is_subaccount_ready=Mock(return_value=True)),
        _http_client=SimpleNamespace(request_all_numeric_client_ids=AsyncMock(return_value=[(7, 4)]),
                                     request_all_order_identities=AsyncMock(return_value=[identity]),
                                     request_all_fill_ids=AsyncMock(return_value=["fill-1"]),
                                     request_account_snapshot_evidence=AsyncMock(return_value=account)),
        _observed_block_height=100, _observed_block_time_ns=1000,
        _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1000)),
        generate_order_status_reports=AsyncMock(return_value=[]),
        generate_fill_reports=AsyncMock(return_value=[fill]),
        _set_connected=Mock(), _log=Mock(), id=ClientId("DYDX"), account_id=AccountId("DYDX-001"), venue=Venue("DYDX"),
    )
    for name in ("_baseline_stream_cursor", "_trip_stream_guard", "current_stream_cursor",
                 "capture_account_reconciliation_round"):
        setattr(client, name, MethodType(getattr(module.DydxExecutionClient, name), client))
    return client


def test_two_flat_rounds_require_host_commit_before_any_action():
    async def run():
        client = make_client()
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            mass = await module.DydxExecutionClient._generate_flat_baseline(client)
        evidence = client._edgepilot_confirm_baseline.call_args.args[0]
        assert len(evidence["rounds"]) == 2
        assert evidence["observed_numeric_ids"] == [(7, 4)]
        assert evidence["observed_fill_ids"] == ["fill-1"]
        assert evidence["rounds"][0]["observed_order_identities"][0]["venue_order_id"] == "venue-1"
        assert evidence["rounds"][0]["fills"] == [{"trade_id": "fill-1", "venue_order_id": "venue-1",
            "instrument_id": "BTC-USD-PERP.DYDX", "side": "BUY", "quantity": "0.0001",
            "price": "60000.0", "commission": "0.01 USDC", "ts_event_ns": 1}]
        assert evidence["cursor_before"] == evidence["cursor_after_first"] == evidence["cursor_after_second"]
        assert client.generate_order_status_reports.await_count == 2
        assert client._http_client.request_account_snapshot_evidence.await_count == 2
        client._edgepilot_begin_baseline.assert_called_once()
        assert not mass.order_reports and not mass.fill_reports and not mass.position_reports
        assert not client._edgepilot_baseline_committed
        client._startup_reconciled = True
        module.DydxExecutionClient.commit_dydx_baseline(client, (1, 3))
        assert client._edgepilot_baseline_committed
    asyncio.run(run())


def test_baseline_rejects_active_orders_and_cursor_change_before_host_confirmation():
    async def run():
        client = make_client()
        order = SimpleNamespace(venue_order_id="venue-2", client_order_id=None, instrument_id="BTC-USD-PERP.DYDX",
                                order_side=OrderSide.BUY, order_type=OrderType.LIMIT, time_in_force=TimeInForce.GTC,
                                order_status=OrderStatus.ACCEPTED, quantity="0.0001", filled_qty="0.0000",
                                price="60000", ts_accepted=1, ts_last=2, reduce_only=False, post_only=True)
        client.generate_order_status_reports.return_value = [order]
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="active order restoration is unavailable"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        observed = client._edgepilot_confirm_baseline.call_args.args[0]["rounds"][0]["open_orders"]
        assert observed[0]["venue_order_id"] == "venue-2" and observed[0]["client_order_id"] is None
        client._edgepilot_stream_dirty.assert_called_once()

        client = make_client()
        client._http_client.request_account_snapshot_evidence.side_effect = [
            client._http_client.request_account_snapshot_evidence.return_value,
            client._http_client.request_account_snapshot_evidence.return_value,
        ]
        async def changes_during_quiet(_seconds):
            client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
            client._delivered_stream_cursor = (1, 4)
        with patch.object(module.asyncio, "sleep", side_effect=changes_during_quiet):
            with pytest.raises(RuntimeError, match="changed"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        client._edgepilot_confirm_baseline.assert_not_called()
    asyncio.run(run())


def test_baseline_delivers_position_and_fill_evidence_for_host_ownership_validation():
    async def run():
        client = make_client()
        account = client._http_client.request_account_snapshot_evidence.return_value
        account["open_position_count"] = 1
        account["open_positions"] = [{"market": "BTC-USD", "side": "LONG", "size": "0.0001"}]
        # Host 负责判定成交和持仓归属；它拒绝时 adapter 不得放行。
        client._edgepilot_confirm_baseline.return_value = False
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="declined"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        evidence = client._edgepilot_confirm_baseline.call_args.args[0]
        assert all(r["open_positions"] == account["open_positions"] for r in evidence["rounds"])
        assert all(r["fills"][0]["venue_order_id"] == "venue-1" for r in evidence["rounds"])
        assert client._startup_stream_changed
    asyncio.run(run())


def test_owned_position_still_blocks_until_nautilus_cache_recovery_exists():
    async def run():
        client = make_client()
        account = client._http_client.request_account_snapshot_evidence.return_value
        account["open_position_count"] = 1
        account["open_positions"] = [{"market": "BTC-USD", "side": "LONG", "size": "0.0001"}]
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="position restoration is unavailable"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        client._edgepilot_confirm_baseline.assert_called_once()
        client._edgepilot_stream_dirty.assert_called_once()
        assert not client._edgepilot_baseline_committed and client._startup_stream_changed
    asyncio.run(run())


def test_baseline_rejects_missing_duplicate_or_changed_fill_reports():
    async def run():
        for mode in ("missing", "duplicate", "changed"):
            client = make_client()
            fill = client.generate_fill_reports.return_value[0]
            if mode == "missing":
                client.generate_fill_reports.return_value = []
            elif mode == "duplicate":
                client.generate_fill_reports.return_value = [fill, fill]
            else:
                other = SimpleNamespace(**vars(fill))
                other.venue_order_id = "different-venue-order"
                client.generate_fill_reports.side_effect = [[fill], [other]]
            with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
                with pytest.raises(RuntimeError, match="fill"):
                    await module.DydxExecutionClient._generate_flat_baseline(client)
            client._edgepilot_confirm_baseline.assert_not_called()
    asyncio.run(run())


def test_capture_account_round_requires_same_account_cursor_and_minimum_height():
    async def run():
        client = make_client()
        result = await client.capture_account_reconciliation_round((1, 3), 100)
        assert (result["address"], result["subaccount_number"]) == ("dydx1test", 0)
        assert result["observed_fill_ids"] == ["fill-1"] and result["fills"][0]["venue_order_id"] == "venue-1"
        with pytest.raises(RuntimeError, match="sufficiently current"):
            await client.capture_account_reconciliation_round((1, 3), 101)
        client._http_client.request_account_snapshot_evidence.return_value["address"] = "wrong-account"
        with pytest.raises(RuntimeError, match="evidence is invalid"):
            await client.capture_account_reconciliation_round((1, 3), 100)
        client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
        with pytest.raises(RuntimeError, match="not synchronized"):
            await client.capture_account_reconciliation_round((1, 3), 100)
    asyncio.run(run())


def test_raw_order_identity_is_complete_and_preserves_reused_numeric_ids():
    async def run():
        client = make_client()
        first = client._http_client.request_all_order_identities.return_value[0]
        other = {**first, "venue_order_id": "venue-2", "good_til_block": 180}
        client._http_client.request_all_order_identities.return_value = [first, other]
        client._http_client.request_all_numeric_client_ids.return_value = [(7, 4), (7, 4)]
        captured = await client.capture_account_reconciliation_round((1, 3), 100)
        assert len(captured["observed_order_identities"]) == 2
        assert captured["observed_numeric_ids"] == [(7, 4), (7, 4)]
        client._http_client.request_all_numeric_client_ids.assert_not_awaited()
        assert {row["venue_order_id"] for row in captured["observed_order_identities"]} == {"venue-1", "venue-2"}
        client._http_client.request_all_order_identities.return_value = [other]
        del other["client_metadata"]
        with pytest.raises(RuntimeError, match="identity evidence is invalid"):
            await client.capture_account_reconciliation_round((1, 3), 100)
        other["client_metadata"] = 4
        other["subaccount_number"] = 1
        with pytest.raises(RuntimeError, match="identity evidence is invalid"):
            await client.capture_account_reconciliation_round((1, 3), 100)
    asyncio.run(run())


def test_raw_order_lifecycle_change_during_two_rounds_blocks_baseline():
    async def run():
        client = make_client()
        first = client._http_client.request_all_order_identities.return_value[0]
        client._http_client.request_all_order_identities.side_effect = [[first], [{**first, "good_til_block": 180}]]
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="raw order identities changed"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        client._edgepilot_confirm_baseline.assert_not_called()
    asyncio.run(run())


def test_host_baseline_is_invalidated_if_cursor_changes_after_provisional_write():
    async def run():
        client = make_client()
        def provisional(_evidence):
            client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
            client._delivered_stream_cursor = (1, 4)
            return True
        client._edgepilot_confirm_baseline.side_effect = provisional
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="changed after journal"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        assert client._flat_baseline_cursor is None
        assert client._startup_stream_changed
        client._edgepilot_stream_dirty.assert_called_once()
    asyncio.run(run())


def test_startup_invalidates_provisional_baseline_when_fence_is_not_delivered():
    client = make_client()
    client._flat_baseline_cursor = (1, 3)
    # 原生游标已前进而 Python 尚未消费 fence 时，也必须通知 Host 使暂存基线失效。
    client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
    with pytest.raises(RuntimeError, match="continuity"):
        module.DydxExecutionClient._check_startup_stream(client)
    assert client._startup_stream_changed
    client._edgepilot_stream_dirty.assert_called_once()


def test_baseline_requires_preexisting_lock_and_fresh_account_response():
    async def run():
        client = make_client()
        client._edgepilot_begin_baseline.return_value = False
        with pytest.raises(RuntimeError, match="account lock unavailable"):
            await module.DydxExecutionClient._generate_flat_baseline(client)
        client._http_client.request_all_numeric_client_ids.assert_not_awaited()
        for age in (6, -1, True):
            client = make_client()
            client._http_client.request_account_snapshot_evidence.return_value["response_age_seconds"] = age
            with pytest.raises(RuntimeError):
                await module.DydxExecutionClient._generate_flat_baseline(client)
            client._edgepilot_confirm_baseline.assert_not_called()
    asyncio.run(run())


def test_unknown_age_preserves_value_and_still_requires_fresh_independent_height():
    async def run():
        client = make_client()
        client._http_client.request_account_snapshot_evidence.return_value["response_age_seconds"] = None
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            await module.DydxExecutionClient._generate_flat_baseline(client)
        rounds = client._edgepilot_confirm_baseline.call_args.args[0]["rounds"]
        assert all(round_data["response_age_seconds"] is None for round_data in rounds)
        assert all(round_data["chain_height"] == 100 and round_data["chain_head_age_ns"] == 0
                   for round_data in rounds)
        for height, block_time in ((89, 1000), (100, 0)):
            client = make_client()
            account = client._http_client.request_account_snapshot_evidence.return_value
            account["response_age_seconds"] = None
            account["latest_processed_block_height"] = height
            client._observed_block_time_ns = block_time
            with pytest.raises(RuntimeError, match="not flat or sufficiently current"):
                await module.DydxExecutionClient._generate_flat_baseline(client)
            client._edgepilot_confirm_baseline.assert_not_called()
        client = make_client()
        del client._http_client.request_account_snapshot_evidence.return_value["response_age_seconds"]
        with pytest.raises(RuntimeError, match="evidence is invalid"):
            await module.DydxExecutionClient._generate_flat_baseline(client)
    asyncio.run(run())


def test_account_snapshot_retries_only_missing_age_and_timeout_then_recovers():
    async def run():
        client = make_client()
        expected = client._http_client.request_account_snapshot_evidence.return_value
        client._http_client.request_account_snapshot_evidence.side_effect = [
            ValueError("dYdX subaccount response missing Age header"), TimeoutError(), expected,
        ]
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock) as pause:
            result = await module._request_baseline_account(client, (1, 3), asyncio.get_running_loop().time() + 5)
        assert result == expected
        assert client._http_client.request_account_snapshot_evidence.await_count == 3
        assert pause.await_count == 2
    asyncio.run(run())


def test_account_snapshot_exhaustion_other_errors_and_cancel_fail_closed():
    async def run():
        client = make_client()
        client._http_client.request_account_snapshot_evidence.side_effect = ValueError(
            "dYdX subaccount response missing Age header",
        )
        with patch.object(module.asyncio, "sleep", new_callable=AsyncMock):
            with pytest.raises(TimeoutError, match="Age or response timed out"):
                await module._request_baseline_account(client, (1, 3), asyncio.get_running_loop().time() + 5)
        assert client._http_client.request_account_snapshot_evidence.await_count == 12
        for error in (ValueError("dYdX subaccount response has invalid Age header"),
                      ValueError("HTTP 403"), RuntimeError("network failure"), asyncio.CancelledError()):
            client = make_client()
            client._http_client.request_account_snapshot_evidence.side_effect = error
            with pytest.raises(type(error)):
                await module._request_baseline_account(client, (1, 3), asyncio.get_running_loop().time() + 5)
            assert client._http_client.request_account_snapshot_evidence.await_count == 1
    asyncio.run(run())


def test_account_snapshot_retry_stops_when_private_stream_changes():
    async def run():
        client = make_client()
        client._http_client.request_account_snapshot_evidence.side_effect = ValueError(
            "dYdX subaccount response missing Age header",
        )
        async def change_stream(_seconds):
            client._ws_client.subaccount_stream_cursor.return_value = (1, 4)
            client._delivered_stream_cursor = (1, 4)
        with patch.object(module.asyncio, "sleep", side_effect=change_stream):
            with pytest.raises(RuntimeError, match="private stream changed"):
                await module._request_baseline_account(client, (1, 3), asyncio.get_running_loop().time() + 5)
        assert client._http_client.request_account_snapshot_evidence.await_count == 1
    asyncio.run(run())


def test_account_snapshot_deadline_cancels_hung_request():
    async def run():
        client = make_client()
        cancelled = asyncio.Event()
        async def never_finishes(*_args):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        client._http_client.request_account_snapshot_evidence.side_effect = never_finishes
        with pytest.raises(TimeoutError, match="Age or response timed out"):
            await module._request_baseline_account(client, (1, 3), asyncio.get_running_loop().time() + 0.03)
        assert cancelled.is_set()
        assert client._http_client.request_account_snapshot_evidence.await_count == 1
    asyncio.run(run())


def test_account_snapshot_tolerates_real_four_second_response():
    async def run():
        client = make_client()
        expected = client._http_client.request_account_snapshot_evidence.return_value
        async def slow_response(*_args):
            await asyncio.sleep(4.05)
            return expected
        client._http_client.request_account_snapshot_evidence.side_effect = slow_response
        loop = asyncio.get_running_loop()
        started = loop.time()
        result = await module._request_baseline_account(client, (1, 3), started + 8)
        assert result == expected
        assert loop.time() - started >= 4
        assert client._http_client.request_account_snapshot_evidence.await_count == 1
    asyncio.run(run())


def test_full_baseline_has_a_total_timeout_and_propagates_cancellation():
    async def run():
        cancelled = asyncio.Event()
        async def stuck_baseline():
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        client = SimpleNamespace(dydx_demo_reconciliation_guard=True, _edgepilot_confirm_baseline=Mock(), _generate_flat_baseline=stuck_baseline,
                                 reconciliation_active=True)
        with patch.object(module, "_DYDX_BASELINE_TIMEOUT_SECONDS", 0.03):
            with pytest.raises(TimeoutError):
                await module.DydxExecutionClient.generate_mass_status(client)
        assert cancelled.is_set() and not client.reconciliation_active
    asyncio.run(run())


def test_flat_startup_accepts_host_without_restore_checkpoint_callback():
    async def run():
        client = make_client()
        client._edgepilot_account_fingerprint = None
        client._wallet_address = None
        callback = module.DydxExecutionClient.set_dydx_identity_callbacks
        # 模拟现有 Host 的原始注入：空仓无需带仓恢复回调。
        callback(client, account_fingerprint='a' * 64, resolve_pair=Mock(), confirm_baseline=Mock(return_value=True),
                 on_stream_dirty=Mock(), record_prepared=Mock(), on_account_change=AsyncMock(),
                 on_account_freeze=Mock(), on_account_thaw=Mock(), begin_baseline=Mock(return_value=True),
                 broadcast_guard=Mock())
        assert client._edgepilot_restore_checkpoint is None
        client._wallet_address = 'dydx1test'
        with patch.object(module.asyncio, 'sleep', new_callable=AsyncMock):
            mass = await module.DydxExecutionClient._generate_flat_baseline(client)
        assert not mass.position_reports
        assert not mass.order_reports
        assert not mass.fill_reports
        client._edgepilot_confirm_baseline.assert_called_once()
    asyncio.run(run())


def test_nonflat_startup_without_restore_callback_remains_blocked():
    async def run():
        client = make_client()
        client._edgepilot_restore_checkpoint = None
        account = client._http_client.request_account_snapshot_evidence.return_value
        account['open_position_count'] = 1
        account['open_positions'] = [{'market': 'BTC-USD', 'status': 'OPEN', 'side': 'LONG', 'size': '0.0001'}]
        with patch.object(module.asyncio, 'sleep', new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match='position restoration is unavailable'):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        client._edgepilot_stream_dirty.assert_called_once()
    asyncio.run(run())


@pytest.mark.parametrize('fault', ['wrong_account', 'truncated', 'stale', 'bad_amount', 'changed'])
def test_nonflat_funding_evidence_rejects_incomplete_or_changing_observation(fault):
    from copy import deepcopy

    async def run():
        client = make_client()
        client._edgepilot_restore_checkpoint = Mock(return_value=True)
        account = client._http_client.request_account_snapshot_evidence.return_value
        account['open_position_count'] = 1
        account['open_positions'] = [{'market': 'BTC-USD', 'status': 'OPEN', 'side': 'LONG', 'size': '0.0001'}]
        row = {'subaccount_number': 0, 'created_at': '2026-01-01T00:00:00Z', 'created_at_height': 100,
               'perpetual_id': 0, 'ticker': 'BTC-USD', 'side': 'LONG', 'oracle_price': '60000',
               'size': '0.0001', 'rate': '0.001', 'payment': '-0.001', 'funding_index': '1'}
        first = {'address': 'dydx1test', 'subaccount_number': 0, 'total_results': 1,
                 'response_age_seconds': 0, 'payments': [row]}
        second = deepcopy(first)
        if fault == 'wrong_account':
            first['subaccount_number'] = 1
        elif fault == 'truncated':
            first['total_results'] = 1000
        elif fault == 'stale':
            first['response_age_seconds'] = 6
        elif fault == 'bad_amount':
            first['payments'][0]['payment'] = 'NaN'
        else:
            second['payments'][0]['payment'] = '-0.002'
        client._http_client.request_funding_payments_evidence = AsyncMock(side_effect=[first, second])
        with patch.object(module.asyncio, 'sleep', new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match='funding'):
                await module.DydxExecutionClient._generate_flat_baseline(client)
        client._edgepilot_restore_checkpoint.assert_not_called()
    asyncio.run(run())
