"""dYdX 原生接口和账户报告安全语义的离线回归测试。"""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
import importlib.util
from pathlib import Path
from types import MethodType, SimpleNamespace as _SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from nautilus_trader.core import nautilus_pyo3


def _source_module(name: str):
    root = Path(__file__).resolve().parents[4]
    source = root / "nautilus_trader" / "adapters" / "dydx" / f"{name}.py"
    spec = importlib.util.spec_from_file_location(f"dydx_source_{name}", source)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


DATA = _source_module("data")
EXECUTION = _source_module("execution")


class SimpleNamespace(_SimpleNamespace):
    """本文件原有安全用例均针对显式启用的模拟盘屏障。"""

    def __init__(self, **kwargs):
        kwargs.setdefault("dydx_demo_reconciliation_guard", True)
        super().__init__(**kwargs)


class DydxConnectionSafetyTests(unittest.IsolatedAsyncioTestCase):
    def test_native_websocket_exposes_url_property(self):
        # 只创建本地对象，绝不连接网络。
        client = nautilus_pyo3.DydxWebSocketClient.new_public("wss://example.invalid", None, None)
        self.assertEqual(client.url, "wss://example.invalid")
        self.assertFalse(hasattr(client, "py_url"))

    def test_account_state_still_passes_during_startup_gate(self):
        # 账户状态必须继续注册，否则私有连接本身无法完成。
        state = nautilus_pyo3.AccountState(
            account_id=nautilus_pyo3.AccountId("DYDX-001"), account_type=nautilus_pyo3.AccountType.MARGIN,
            balances=[], margins=[], is_reported=True, event_id=nautilus_pyo3.UUID4(), ts_event=0, ts_init=0,
        )
        client = SimpleNamespace(_startup_reconciled=False, _startup_stream_changed=False,
                                 _handle_account_state=Mock(), _log=Mock(), _trip_stream_guard=Mock(),
                                 _private_origin_is_current=Mock(return_value=True))
        client._handle_demo_private_payload = MethodType(EXECUTION.DydxExecutionClient._handle_demo_private_payload, client)
        EXECUTION.DydxExecutionClient._handle_msg(client, {"type": "demo_private_event", "epoch": 0,
                                                          "sequence": 1, "payload": state})
        client._handle_account_state.assert_called_once_with(state)
        self.assertFalse(client._startup_stream_changed)

    async def test_public_connect_and_disconnect_reach_subscribe_and_cleanup(self):
        websocket = SimpleNamespace(
            url="wss://example.invalid", connect=AsyncMock(), wait_until_active=AsyncMock(),
            subscribe_markets=AsyncMock(), is_closed=Mock(return_value=False), disconnect=AsyncMock(),
        )
        provider = SimpleNamespace(initialize=AsyncMock(), instruments_pyo3=Mock(return_value=[]))
        client = SimpleNamespace(
            _instrument_provider=provider, instrument_provider=provider,
            _cache_instruments=Mock(), _send_all_instruments_to_data_engine=Mock(),
            _ws_client=websocket, _loop=asyncio.get_running_loop(), _handle_msg=Mock(),
            _log=Mock(), _ws_client_futures=set(),
            _active_quote_subs=set(), _active_delta_subs=set(), _active_trade_subs=set(),
            _active_mark_price_subs=set(), _active_index_price_subs=set(), _active_funding_rate_subs=set(),
            _active_instrument_status_subs=set(), _last_instrument_statuses={}, _order_books={}, _last_quotes={},
        )
        await DATA.DydxDataClient._connect(client)
        websocket.wait_until_active.assert_awaited_once_with(timeout_secs=30.0)
        websocket.subscribe_markets.assert_awaited_once()
        with patch.object(DATA.asyncio, "sleep", new_callable=AsyncMock):
            await DATA.DydxDataClient._disconnect(client)
        websocket.disconnect.assert_awaited_once()
        self.assertEqual(client._ws_client_futures, set())

    async def test_private_connect_reaches_subscriptions_after_readonly_authenticator_check(self):
        websocket = SimpleNamespace(
            url="wss://example.invalid", encoder=Mock(), share_instrument_cache=Mock(),
            connect=AsyncMock(), wait_until_active=AsyncMock(), subscribe_subaccount=AsyncMock(),
            wait_until_subaccount_ready=AsyncMock(), subscribe_block_height=AsyncMock(),
        )
        submitter = SimpleNamespace(resolve_authenticators=AsyncMock(), set_block_height=Mock())
        grpc = SimpleNamespace(latest_block_height=AsyncMock(return_value=10))
        native = SimpleNamespace(
            DydxWallet=SimpleNamespace(from_private_key=Mock(return_value=SimpleNamespace(address=Mock(return_value="dydx1test")))),
            DydxGrpcClient=SimpleNamespace(connect_with_fallback=AsyncMock(return_value=grpc)),
            DydxOrderSubmitter=Mock(return_value=submitter),
            DydxWebSocketClient=SimpleNamespace(new_private=Mock(return_value=websocket)),
            AccountId=Mock(), TraderId=Mock(),
        )
        config = SimpleNamespace(private_key="offline-test-only", wallet_address="dydx1test", authenticator_ids=[],
                                 proxy_url=None, grpc_rate_limit_per_second=None)
        provider = SimpleNamespace(initialize=AsyncMock(), instruments_pyo3=Mock(return_value=[]))
        client = SimpleNamespace(
            _config=config, _instrument_provider=provider, _http_client=SimpleNamespace(fetch_and_cache_instruments=AsyncMock()),
            _is_testnet=True, _subaccount=0, _grpc_urls=["https://example.invalid"], _ws_url=websocket.url,
            _pending_accepted_events={}, _pending_native_fill_count=0, _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1)),
            _log=Mock(), _set_account_id=Mock(), _loop=asyncio.get_running_loop(), _handle_msg=Mock(),
            trader_id="TRADER-001", _await_account_registered=AsyncMock(),
        )
        with patch.object(EXECUTION, "nautilus_pyo3", native):
            await EXECUTION.DydxExecutionClient._connect(client)
        submitter.resolve_authenticators.assert_awaited_once()
        websocket.subscribe_subaccount.assert_awaited_once_with(address="dydx1test", subaccount_number=0)
        websocket.wait_until_subaccount_ready.assert_awaited_once_with(address="dydx1test", subaccount_number=0, timeout_secs=30.0)
        websocket.subscribe_block_height.assert_awaited_once()
        client._await_account_registered.assert_awaited_once_with(timeout_secs=30.0)

        # 链上认证器验证失败时，不应继续建立私有流或订阅账户。
        native.DydxWebSocketClient.new_private.reset_mock()
        submitter.resolve_authenticators.side_effect = RuntimeError("authenticator unavailable")
        with patch.object(EXECUTION, "nautilus_pyo3", native):
            with self.assertRaisesRegex(RuntimeError, "authenticator unavailable"):
                await EXECUTION.DydxExecutionClient._connect(client)
        native.DydxWebSocketClient.new_private.assert_not_called()

        # 当前账户与 Host 已冻结身份不一致时，不连接 gRPC 或私有流。
        native.DydxGrpcClient.connect_with_fallback.reset_mock()
        client._edgepilot_account_fingerprint = "0" * 64
        with patch.object(EXECUTION, "nautilus_pyo3", native):
            with self.assertRaisesRegex(RuntimeError, "does not match the journal"):
                await EXECUTION.DydxExecutionClient._connect(client)
        native.DydxGrpcClient.connect_with_fallback.assert_not_awaited()

    async def test_missing_private_key_fails_connect(self):
        client = SimpleNamespace(_config=SimpleNamespace(private_key=None), _is_testnet=True,
                                 _pending_accepted_events={}, _pending_native_fill_count=0,
                                 _instrument_provider=SimpleNamespace(initialize=AsyncMock()),
                                 _http_client=SimpleNamespace(fetch_and_cache_instruments=AsyncMock()))
        with patch.dict("os.environ", {"DYDX_TESTNET_PRIVATE_KEY": ""}):
            with self.assertRaisesRegex(RuntimeError, "No private key provided"):
                await EXECUTION.DydxExecutionClient._connect(client)

    async def test_reconnect_refuses_unresolved_buffered_acceptance(self):
        client = SimpleNamespace(_pending_accepted_events={"local": {"events": [object()]}},
                                 _startup_stream_changed=False)
        with self.assertRaisesRegex(RuntimeError, "pending accepted order events"):
            await EXECUTION.DydxExecutionClient._connect(client)
        self.assertTrue(client._startup_stream_changed)
        self.assertTrue(client._pending_accepted_events)

    async def test_reconnect_refuses_unresolved_native_fill(self):
        client = SimpleNamespace(_pending_accepted_events={}, _pending_native_fill_count=1,
                                 _startup_stream_changed=False)
        with self.assertRaisesRegex(RuntimeError, "pending accepted order events"):
            await EXECUTION.DydxExecutionClient._connect(client)
        self.assertTrue(client._startup_stream_changed)


class DydxReportSafetyTests(unittest.IsolatedAsyncioTestCase):
    CASES = (
        ("generate_order_status_reports", "request_order_status_reports", "OrderStatusReport"),
        ("generate_fill_reports", "request_fill_reports", "FillReport"),
        ("generate_position_status_reports", "request_position_status_reports", "PositionStatusReport"),
    )

    def test_host_safety_callbacks_are_one_time_and_do_not_open_startup_gate(self):
        client = SimpleNamespace(_edgepilot_account_fingerprint=None, _wallet_address=None,
                                 _startup_reconciled=False, _startup_stream_changed=False,
                                 _set_connected=Mock(), _log=Mock())
        resolve, baseline, dirty = Mock(return_value=None), Mock(return_value=False), Mock()
        set_callbacks = EXECUTION.DydxExecutionClient.set_dydx_identity_callbacks
        set_callbacks(client, account_fingerprint="a" * 64, resolve_pair=resolve,
                      confirm_baseline=baseline, on_stream_dirty=dirty, record_prepared=Mock())
        self.assertFalse(client._startup_reconciled)
        baseline.assert_not_called()
        with self.assertRaisesRegex(RuntimeError, "once before connect"):
            set_callbacks(client, account_fingerprint="a" * 64, resolve_pair=resolve,
                          confirm_baseline=baseline, on_stream_dirty=dirty, record_prepared=Mock())
        EXECUTION.DydxExecutionClient._trip_stream_guard(client, "private stream error")
        dirty.assert_called_once_with("private stream error")
        self.assertTrue(client._startup_stream_changed)

    def test_verified_identity_with_real_nautilus_cache(self):
        from nautilus_trader.model.enums import OrderSide
        from nautilus_trader.model.identifiers import ClientOrderId, InstrumentId, VenueOrderId
        from nautilus_trader.model.objects import Quantity
        from nautilus_trader.test_kit.stubs.component import TestComponentStubs
        from nautilus_trader.test_kit.stubs.events import TestEventStubs

        cache = TestComponentStubs.cache()
        order = TestComponentStubs.order_factory().market(
            instrument_id=InstrumentId.from_str("BTC-USD-PERP.DYDX"),
            order_side=OrderSide.BUY, quantity=Quantity.from_str("0.001"),
        )
        cache.add_order(order)
        order.apply(TestEventStubs.order_submitted(order))
        cache.update_order(order)
        value = SimpleNamespace(venue_order_id=VenueOrderId("venue-123"), client_order_id=ClientOrderId("123"),
                                instrument_id=order.instrument_id, order_side=order.side, account_id=order.account_id)
        with self.assertRaisesRegex(RuntimeError, "unresolved"):
            EXECUTION.DydxExecutionClient._restore_report_identity(SimpleNamespace(_cache=cache), value)
        order.apply(TestEventStubs.order_accepted(order, venue_order_id=VenueOrderId("venue-123")))
        cache.update_order(order)
        EXECUTION.DydxExecutionClient._restore_report_identity(SimpleNamespace(_cache=cache), value)
        self.assertEqual(value.client_order_id, order.client_order_id)

    async def test_reports_fail_closed_and_preserve_cancellation(self):
        command = SimpleNamespace(instrument_id=None, log_receipt_level=None)
        for method, request, report_type in self.CASES:
            for scenario in ("uninitialized", "request_failure", "partial_conversion", "cancelled", "empty", "success"):
                with self.subTest(method=method, scenario=scenario):
                    request_fn = AsyncMock(return_value=[])
                    client = SimpleNamespace(_wallet_address="dydx1test", _subaccount=0, pyo3_account_id=object(),
                                             _http_client=SimpleNamespace(**{request: request_fn}), _log=Mock(),
                                             _log_report_error=Mock(), _log_report_receipt=Mock(),
                                             _restore_report_identity=Mock())
                    converter = Mock()
                    if scenario == "uninitialized":
                        client._wallet_address = None
                    elif scenario == "request_failure":
                        request_fn.side_effect = RuntimeError("unavailable")
                    elif scenario == "cancelled":
                        request_fn.side_effect = asyncio.CancelledError()
                    elif scenario == "partial_conversion":
                        request_fn.return_value = ["a", "b"]
                        converter.from_pyo3.side_effect = [SimpleNamespace(venue_order_id="venue-1"), ValueError("bad report")]
                    elif scenario == "success":
                        request_fn.return_value = ["a"]
                        converter.from_pyo3.return_value = SimpleNamespace(venue_order_id="venue-1")
                    with patch.object(EXECUTION, report_type, converter):
                        call = getattr(EXECUTION.DydxExecutionClient, method)(client, command)
                        if scenario in ("uninitialized", "request_failure", "partial_conversion"):
                            with self.assertRaises((RuntimeError, ValueError)):
                                await call
                        elif scenario == "cancelled":
                            with self.assertRaises(asyncio.CancelledError):
                                await call
                        else:
                            self.assertEqual(await call, [converter.from_pyo3.return_value] if scenario == "success" else [])
                    if scenario in ("uninitialized", "request_failure", "partial_conversion", "cancelled"):
                        client._log_report_receipt.assert_not_called()
                    if scenario == "uninitialized":
                        request_fn.assert_not_awaited()

    def test_report_identity_requires_bidirectional_verified_venue_mapping(self):
        venue_id, local_id, raw_id = "venue-123", "O-local", "123"
        order = SimpleNamespace(client_order_id=local_id, venue_order_id=venue_id, instrument_id="BTC",
                                side="BUY", account_id="account")
        cache = SimpleNamespace(client_order_id=Mock(return_value=local_id), venue_order_id=Mock(return_value=venue_id),
                                order=Mock(return_value=order), orders=Mock(return_value=[]))
        client = SimpleNamespace(_cache=cache)

        def report(raw=raw_id):
            return SimpleNamespace(venue_order_id=venue_id, client_order_id=raw, instrument_id="BTC",
                                   order_side="BUY", account_id="account")

        # 本人订单及其成交采用交易所订单 ID 双向映射，不使用数值 ID 猜测。
        for raw in (raw_id, None):
            value = report(raw)
            EXECUTION.DydxExecutionClient._restore_report_identity(client, value)
            self.assertEqual(value.client_order_id, local_id)

        # 外部订单和重启后映射缺失保留 venue ID，清除不可证实的本地 ID。
        cache.client_order_id.return_value = None
        cache.order.return_value = None
        external = report()
        EXECUTION.DydxExecutionClient._restore_report_identity(client, external)
        self.assertIsNone(external.client_order_id)
        unknown_fill = report(None)
        EXECUTION.DydxExecutionClient._restore_report_identity(client, unknown_fill)
        self.assertIsNone(unknown_fill.client_order_id)

        # 重启后缓存订单存在但双向索引缺失，或本人订单尚未取得 venue ID，必须阻断归属。
        cache.orders.return_value = [order]
        with self.assertRaisesRegex(RuntimeError, "unresolved"):
            EXECUTION.DydxExecutionClient._restore_report_identity(client, report())
        order.venue_order_id, order.is_closed = None, False
        with self.assertRaisesRegex(RuntimeError, "unresolved"):
            EXECUTION.DydxExecutionClient._restore_report_identity(client, report())
        order.venue_order_id = venue_id
        cache.orders.return_value = []

        # 交易所原始数字恰好与本地 ID 冲突时，不允许冒认。
        cache.order.return_value = order
        with self.assertRaisesRegex(RuntimeError, "ambiguous"):
            EXECUTION.DydxExecutionClient._restore_report_identity(client, report())

        cache.client_order_id.return_value = local_id
        for field, invalid in (("venue_order_id", "other"), ("instrument_id", "ETH"),
                               ("side", "SELL"), ("account_id", "other")):
            with self.subTest(field=field):
                setattr(order, field, invalid)
                with self.assertRaisesRegex(RuntimeError, "conflicts"):
                    EXECUTION.DydxExecutionClient._restore_report_identity(client, report())
                setattr(order, field, {"venue_order_id": venue_id, "instrument_id": "BTC",
                                       "side": "BUY", "account_id": "account"}[field])
        cache.venue_order_id.return_value = "different"
        with self.assertRaisesRegex(RuntimeError, "conflicts"):
            EXECUTION.DydxExecutionClient._restore_report_identity(client, report())

    def test_mass_status_refuses_history_and_unverified_orders_before_engine(self):
        def mass(orders=None, fills=None, positions=None):
            return SimpleNamespace(order_reports=orders or {}, fill_reports=fills or {},
                                   position_reports=positions or {})

        cache = SimpleNamespace(orders_open=Mock(return_value=[]), orders_inflight=Mock(return_value=[]),
                                positions_open=Mock(return_value=[]))
        client = SimpleNamespace(_cache=cache, _restore_report_identity=Mock())
        validate = EXECUTION.DydxExecutionClient._validate_mass_status

        # 没有报告可交由调用方继续对账；这里不宣称空结果为原子快照。
        validate(client, mass())
        # 历史同号订单尚无可信本地归属，不能进入会按 client ID 去重的引擎。
        zero = SimpleNamespace(as_decimal=Mock(return_value=0))
        unknown = SimpleNamespace(client_order_id="reused-client-id", filled_qty=zero)
        with self.assertRaisesRegex(RuntimeError, "verified order replay"):
            validate(client, mass(orders={"venue-a": unknown, "venue-b": unknown}))
        # 成交跨周期复用 venue ID 时即使净仓为零也不能盲目合并或重放。
        with self.assertRaisesRegex(RuntimeError, "verified fill"):
            validate(client, mass(fills={"venue-a": [object(), object()]}))
        with self.assertRaisesRegex(RuntimeError, "verified fill"):
            validate(client, mass(positions={"BTC": [SimpleNamespace(quantity=SimpleNamespace(as_decimal=Mock(return_value=1)))]}))

        known = SimpleNamespace(client_order_id="local", filled_qty=zero)
        with self.assertRaisesRegex(RuntimeError, "verified order replay"):
            validate(client, mass(orders={"venue-a": known}))
        cache.orders_inflight.return_value = [object()]
        with self.assertRaisesRegex(RuntimeError, "unresolved cached exposure"):
            validate(client, mass())

    def test_unknown_stream_order_disconnects_and_keeps_risk_latched(self):
        client = SimpleNamespace(_startup_reconciled=True, _startup_stream_changed=False,
                                 _set_connected=Mock(), _log=Mock(),
                                 _restore_report_identity=Mock(side_effect=lambda report: setattr(report, "client_order_id", None)))
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        report = SimpleNamespace(client_order_id="external-reused-id", venue_order_id="venue-1")
        self.assertFalse(EXECUTION.DydxExecutionClient._trusted_stream_report(client, report))
        self.assertIsNone(report.client_order_id)
        self.assertFalse(client._startup_reconciled)
        self.assertTrue(client._startup_stream_changed)
        client._set_connected.assert_called_once_with(False)

    def test_private_stream_error_latches_guard_without_touching_orders(self):
        for reason in ("parse_error", "reconnect", "websocket_error"):
            with self.subTest(reason=reason):
                client = SimpleNamespace(_startup_reconciled=True, _startup_stream_changed=False,
                                         _set_connected=Mock(), _log=Mock())
                client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
                EXECUTION.DydxExecutionClient._handle_dict_message(client, {"type": "private_stream_error", "reason": reason})
                self.assertFalse(client._startup_reconciled)
                self.assertTrue(client._startup_stream_changed)
                client._set_connected.assert_called_once_with(False)

    def test_subaccount_state_change_is_not_silently_treated_as_healthy(self):
        client = SimpleNamespace(_startup_reconciled=True, _startup_stream_changed=False,
                                 _set_connected=Mock(), _log=Mock())
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        client._handle_account_change = MethodType(EXECUTION.DydxExecutionClient._handle_account_change, client)
        EXECUTION.DydxExecutionClient._handle_dict_message(client, {
            "type": "subaccount_state_changed", "positions": True, "assets": False,
            "transfers": False, "rewards": False, "unknown": False,
        })
        self.assertTrue(client._startup_stream_changed)
        client._set_connected.assert_called_once_with(False)

    def test_subaccount_block_height_is_not_an_account_state_change(self):
        client = SimpleNamespace(_startup_reconciled=True, _startup_stream_changed=False,
                                 _trip_stream_guard=Mock())
        EXECUTION.DydxExecutionClient._handle_dict_message(client, {"type": "subaccount_block_height", "height": 1})
        client._trip_stream_guard.assert_not_called()
        self.assertTrue(client._startup_reconciled)

    def test_first_acceptance_requires_verified_native_identity(self):
        order = SimpleNamespace(venue_order_id=None, is_closed=False, client_order_id="local",
                                instrument_id="BTC", side="BUY", quantity="1")
        identity = {"strategy_id": "strategy", "instrument_id": "BTC", "side": "BUY", "quantity": "1"}
        client = SimpleNamespace(_pending_accepted_events={}, _submitted_identities={"local": identity},
                                 _cache=SimpleNamespace(client_order_id=Mock(return_value=None), order=Mock(return_value=order)),
                                 _ws_client=SimpleNamespace(is_verified_order_identity=Mock(return_value=False)),
                                 account_id="account", _startup_reconciled=True, _startup_stream_changed=False,
                                 _set_connected=Mock(), _send_order_event=Mock(), _log=Mock())
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        event = SimpleNamespace(client_order_id="local", venue_order_id="venue", account_id="account",
                                strategy_id="strategy", instrument_id="BTC")
        native = SimpleNamespace(ClientOrderId=Mock(side_effect=lambda value: value),
                                 VenueOrderId=Mock(side_effect=lambda value: value))
        with patch.object(EXECUTION, "nautilus_pyo3", native):
            EXECUTION.DydxExecutionClient._handle_stream_order_event(client, event, accepted=True)
        self.assertTrue(client._startup_stream_changed)
        client._send_order_event.assert_not_called()
        self.assertFalse(client._pending_accepted_events)

    async def test_mass_status_wrapper_blocks_before_return_and_preserves_cancel(self):
        # 调用真实子类入口；基类查询用离线报告代替，验证阻断发生在交付引擎之前。
        client = EXECUTION.DydxExecutionClient.__new__(EXECUTION.DydxExecutionClient)
        client.dydx_demo_reconciliation_guard = True
        client._edgepilot_confirm_baseline = None
        mass = SimpleNamespace(order_reports={}, fill_reports={"venue-a": [object()]}, position_reports={})
        with patch.object(EXECUTION.LiveExecutionClient, "generate_mass_status", new_callable=AsyncMock) as query:
            query.return_value = mass
            with self.assertRaisesRegex(RuntimeError, "verified fill"):
                await client.generate_mass_status()
            self.assertFalse(client.reconciliation_active)
            query.side_effect = asyncio.CancelledError()
            with self.assertRaises(asyncio.CancelledError):
                await client.generate_mass_status()
            self.assertFalse(client.reconciliation_active)

    async def test_duplicate_venue_ids_are_rejected_before_mass_dictionary(self):
        reports = [SimpleNamespace(venue_order_id="venue-duplicate"), SimpleNamespace(venue_order_id="venue-duplicate")]
        client = SimpleNamespace(_wallet_address="dydx1test", _subaccount=0, pyo3_account_id=object(),
                                 _http_client=SimpleNamespace(request_order_status_reports=AsyncMock(return_value=reports)),
                                 _log=Mock(), _log_report_error=Mock(), _log_report_receipt=Mock(),
                                 _restore_report_identity=Mock())
        command = SimpleNamespace(instrument_id=None, log_receipt_level=None)
        with patch.object(EXECUTION, "OrderStatusReport") as converter:
            converter.from_pyo3.side_effect = reports
            with self.assertRaisesRegex(RuntimeError, "duplicate venue"):
                await EXECUTION.DydxExecutionClient.generate_order_status_reports(client, command)
        client._log_report_receipt.assert_not_called()

    async def test_native_report_filters_and_uncertain_status_failure_propagate(self):
        orders = AsyncMock(return_value=[])
        fills = AsyncMock(return_value=[])
        positions = AsyncMock(return_value=[])
        client = SimpleNamespace(_wallet_address="dydx1test", _subaccount=0, pyo3_account_id=object(),
                                 _http_client=SimpleNamespace(request_order_status_reports=orders, request_fill_reports=fills,
                                                              request_position_status_reports=positions),
                                 _log=Mock(), _log_report_error=Mock(), _log_report_receipt=Mock())
        command = SimpleNamespace(instrument_id=None, open_only=True, start=SimpleNamespace(value=11),
                                  end=SimpleNamespace(value=22), log_receipt_level=None)
        await EXECUTION.DydxExecutionClient.generate_order_status_reports(client, command)
        await EXECUTION.DydxExecutionClient.generate_fill_reports(client, command)
        await EXECUTION.DydxExecutionClient.generate_position_status_reports(client, command)
        self.assertTrue(orders.await_args.kwargs["strict_demo"])
        self.assertTrue(fills.await_args.kwargs["strict_demo"])
        self.assertTrue(positions.await_args.kwargs["strict_demo"])
        self.assertTrue(orders.await_args.kwargs["open_only"])
        self.assertEqual((orders.await_args.kwargs["start_ns"], orders.await_args.kwargs["end_ns"]), (11, 22))
        self.assertEqual((fills.await_args.kwargs["start_ns"], fills.await_args.kwargs["end_ns"]), (11, 22))
        for error_type in (RuntimeError, ValueError):
            orders.side_effect = error_type("BEST_EFFORT_CANCELED is uncertain")
            with self.assertRaisesRegex(error_type, "BEST_EFFORT_CANCELED"):
                await EXECUTION.DydxExecutionClient.generate_order_status_reports(client, command)

    async def test_single_order_query_propagates_failure_and_never_fakes_absence(self):
        command = SimpleNamespace(instrument_id=None, client_order_id="local", venue_order_id="venue",
                                  id="command", ts_init=0)
        client = SimpleNamespace(generate_order_status_reports=AsyncMock())
        with patch.object(EXECUTION, "GenerateOrderStatusReports", return_value=object()):
            for error in (RuntimeError("network unavailable"), asyncio.CancelledError()):
                client.generate_order_status_reports.side_effect = error
                with self.assertRaises(type(error)):
                    await EXECUTION.DydxExecutionClient.generate_order_status_report(client, command)
            client.generate_order_status_reports.side_effect = None
            for reports in ([], [SimpleNamespace(client_order_id="123", venue_order_id="venue")],
                            [SimpleNamespace(client_order_id="local", venue_order_id="other")],
                            [SimpleNamespace(client_order_id="local", venue_order_id="venue")] * 2):
                client.generate_order_status_reports.return_value = reports
                with self.assertRaisesRegex(RuntimeError, "could not be confirmed"):
                    await EXECUTION.DydxExecutionClient.generate_order_status_report(client, command)
            match = SimpleNamespace(client_order_id="local", venue_order_id="venue")
            client.generate_order_status_reports.return_value = [match]
            self.assertIs(await EXECUTION.DydxExecutionClient.generate_order_status_report(client, command), match)
            client.generate_order_status_reports.reset_mock()
            command.client_order_id = command.venue_order_id = None
            with self.assertRaisesRegex(RuntimeError, "without an order identifier"):
                await EXECUTION.DydxExecutionClient.generate_order_status_report(client, command)
            client.generate_order_status_reports.assert_not_awaited()

    async def test_single_order_query_propagates_actual_batch_network_failure(self):
        request = AsyncMock(side_effect=RuntimeError("network unavailable"))
        client = SimpleNamespace(_wallet_address="dydx1test", _subaccount=0, pyo3_account_id=object(),
                                 _http_client=SimpleNamespace(request_order_status_reports=request), _log=Mock(),
                                 _log_report_error=Mock(), _log_report_receipt=Mock())
        client.generate_order_status_reports = MethodType(EXECUTION.DydxExecutionClient.generate_order_status_reports, client)
        command = SimpleNamespace(instrument_id=None, client_order_id="local", venue_order_id="venue", id="id", ts_init=0)
        batch = SimpleNamespace(instrument_id=None, log_receipt_level=None)
        with patch.object(EXECUTION, "GenerateOrderStatusReports", return_value=batch):
            with self.assertRaisesRegex(RuntimeError, "network unavailable"):
                await EXECUTION.DydxExecutionClient.generate_order_status_report(client, command)
        request.assert_awaited_once()


class DydxSubmissionSafetyTests(unittest.IsolatedAsyncioTestCase):
    def submission(self):
        order = SimpleNamespace(
            strategy_id="strategy", instrument_id="BTC-USD-PERP.DYDX", client_order_id="order-1",
            side=1, order_type=1, quantity="0.0001", is_reduce_only=False,
            time_in_force=SimpleNamespace(value=1), expire_time_ns=None,
        )
        command = SimpleNamespace(strategy_id="strategy", order=order)
        native = SimpleNamespace(
            ClientOrderId=Mock(side_effect=lambda value: value),
            InstrumentId=SimpleNamespace(from_str=Mock(side_effect=lambda value: value)),
            StrategyId=Mock(side_effect=lambda value: value),
            TraderId=Mock(side_effect=lambda value: value),
            Quantity=SimpleNamespace(from_str=Mock(side_effect=lambda value: value)),
            Price=SimpleNamespace(from_str=Mock(side_effect=lambda value: value)),
        )
        prepared = SimpleNamespace(details=Mock(return_value={
            "account_address": "dydx1test", "subaccount_number": 0, "instrument_id": "BTC-USD-PERP.DYDX",
            "client_order_id": 1, "client_metadata": 0xFFFFFFFF, "order_flags": 0,
            "submission_block_height": 1, "good_til_block": 41, "clob_pair_id": 0, "side": 1,
            "quantums": 1000000, "subticks": 1010000, "quantity": "0.0001", "size": "0.0001",
            "price": "101", "atomic_resolution": -10, "quantum_conversion_exponent": -8,
            "time_in_force": 1, "reduce_only": False, "order_proto_base64": "CgA=",
        }))
        broadcast = AsyncMock()
        client = SimpleNamespace(
            _startup_reconciled=True, _startup_stream_changed=False,
            _edgepilot_baseline_committed=True,
            _wallet_address="dydx1test", _subaccount=0,
            _observed_block_height=1, _observed_block_time_ns=1,
            _trusted_stream_order_event=Mock(return_value=True),
            _submitted_identities={}, _pending_accepted_events={}, trader_id="TRADER-001",
            _edgepilot_resolve_pair=Mock(return_value=(1, 0xFFFFFFFF)),
            _edgepilot_record_prepared=Mock(return_value=True), current_stream_cursor=Mock(return_value=(1, 1)),
            _edgepilot_broadcast_guard=Mock(side_effect=lambda *_args: nullcontext()),
            _order_submitter=SimpleNamespace(get_block_height=Mock(return_value=1),
                                             prepare_market_order=Mock(return_value=prepared),
                                             submit_prepared_market_order=broadcast),
            _instrument_provider=SimpleNamespace(find=Mock(return_value=object())),
            _encoder=SimpleNamespace(register_persisted=Mock(), get=Mock(return_value=(1, 0xFFFFFFFF))), _order_contexts={},
            _ws_client=SimpleNamespace(register_order_identity=Mock(), register_order_context=Mock(),
                                       remove_order_identity=Mock(),
                                       is_subaccount_ready=Mock(return_value=True)), _log=Mock(),
            _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1)),
            generate_order_submitted=Mock(), generate_order_rejected=Mock(), _dispatch_order=broadcast,
        )
        client._stream_allows_action = MethodType(EXECUTION.DydxExecutionClient._stream_allows_action, client)
        client._resolve_persisted_pair = MethodType(EXECUTION.DydxExecutionClient._resolve_persisted_pair, client)
        client._handle_stream_order_event = MethodType(EXECUTION.DydxExecutionClient._handle_stream_order_event, client)
        return client, command, native

    async def test_pre_dispatch_rejections_are_proven_not_sent(self):
        for mode in ("submitter", "height", "instrument"):
            with self.subTest(mode=mode):
                client, command, _ = self.submission()
                if mode == "submitter":
                    client._order_submitter = None
                elif mode == "height":
                    client._order_submitter.get_block_height.return_value = 0
                else:
                    client._instrument_provider.find.return_value = None
                await EXECUTION.DydxExecutionClient._submit_order(client, command)
                client.generate_order_rejected.assert_called_once()
                client.generate_order_submitted.assert_not_called()
                client._dispatch_order.assert_not_awaited()

    async def test_stream_guard_rejects_before_native_submission(self):
        client, command, _ = self.submission()
        client._startup_reconciled = False
        client._startup_stream_changed = True
        await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_rejected.assert_called_once()
        client.generate_order_submitted.assert_not_called()
        client._dispatch_order.assert_not_awaited()

    async def test_submission_context_is_registered_before_native_dispatch(self):
        client, command, native = self.submission()
        async def broadcast_after_journal(_prepared):
            client._edgepilot_record_prepared.assert_called_once()
            client._ws_client.register_order_context.assert_called_once()
        client._dispatch_order.side_effect = broadcast_after_journal
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        args = client._ws_client.register_order_context.call_args.kwargs
        self.assertEqual((args["encoded_client_id"], args["client_metadata"]), (1, 0xFFFFFFFF))
        self.assertEqual((args["quantity"], args["order_flags"], args["submitted_block_height"]), ("0.0001", 0, 1))
        self.assertEqual(client._submitted_identities["order-1"]["instrument_id"], "BTC-USD-PERP.DYDX")
        client._edgepilot_record_prepared.assert_called_once()
        self.assertIs(client._edgepilot_record_prepared.call_args.args[2],
                      client._order_submitter.prepare_market_order.return_value)
        self.assertIs(client._edgepilot_broadcast_guard.call_args.args[2],
                      client._order_submitter.prepare_market_order.return_value)
        self.assertIs(client._dispatch_order.await_args.args[0], client._order_submitter.prepare_market_order.return_value)
        client._dispatch_order.assert_awaited_once()

    async def test_demo_registers_complete_prepared_identity_before_broadcast(self):
        client, command, native = self.submission()
        client.dydx_demo_reconciliation_guard = True
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        args = client._ws_client.register_order_context.call_args.kwargs
        self.assertEqual(args["price"], "101")
        self.assertEqual(args["demo_clob_pair_id"], 0)
        self.assertEqual(args["demo_good_til_block"], 41)
        self.assertIs(args["demo_reduce_only"], False)
        from uuid import UUID, uuid5
        expected = uuid5(UUID("0f9da948-a6fb-4c45-9edc-4685c3f3317d"), "dydx1test-0")
        self.assertEqual(args["demo_subaccount_id"], str(expected))
        client._dispatch_order.assert_awaited_once()

    async def test_prepared_message_or_journal_failure_never_broadcasts(self):
        for failure in ("journal", "account", "quantity", "flags", "proto_size", "proto_price", "tif"):
            with self.subTest(failure=failure):
                client, command, _ = self.submission()
                client._set_connected = Mock()
                client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
                details = client._order_submitter.prepare_market_order.return_value.details.return_value
                if failure == "journal":
                    client._edgepilot_record_prepared.return_value = False
                elif failure == "account":
                    details["account_address"] = "different"
                elif failure == "quantity":
                    details["quantity"] = "0.0002"
                elif failure == "proto_size":
                    details["size"] = "0.0002"
                elif failure == "proto_price":
                    details["price"] = "NaN"
                elif failure == "tif":
                    details["time_in_force"] = 0
                else:
                    details["order_flags"] = 64
                await EXECUTION.DydxExecutionClient._submit_order(client, command)
                self.assertTrue(client._startup_stream_changed)
                client.generate_order_submitted.assert_not_called()
                client.generate_order_rejected.assert_called_once()
                client._dispatch_order.assert_not_awaited()

    async def test_context_registration_failure_never_dispatches(self):
        client, command, native = self.submission()
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        client._ws_client.register_order_context.side_effect = ValueError("identity collision")
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        self.assertTrue(client._startup_stream_changed)
        client.generate_order_rejected.assert_called_once()
        client.generate_order_submitted.assert_not_called()
        client._dispatch_order.assert_not_awaited()

    async def test_stream_advance_during_context_registration_does_not_broadcast(self):
        client, command, native = self.submission()
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        client.current_stream_cursor.side_effect = [(1, 1), (1, 2)]
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client._ws_client.remove_order_identity.assert_called_once_with("order-1")
        self.assertFalse(client._submitted_identities)
        self.assertFalse(client._order_contexts)
        self.assertTrue(client._startup_stream_changed)
        client.generate_order_rejected.assert_called_once()
        client.generate_order_submitted.assert_not_called()
        client._dispatch_order.assert_not_awaited()

    async def test_broadcast_guard_checks_risk_before_native_call(self):
        client, command, native = self.submission()
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        class Guard:
            def __enter__(self):
                raise RuntimeError("risk changed")
            def __exit__(self, *_args):
                return False
        client._edgepilot_broadcast_guard.return_value = Guard()
        client._edgepilot_broadcast_guard.side_effect = None
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client._dispatch_order.assert_not_called()
        client.generate_order_submitted.assert_not_called()
        client.generate_order_rejected.assert_called_once()
        client._ws_client.remove_order_identity.assert_called_once()

    async def test_native_future_is_created_under_guard_and_awaited_after_release(self):
        client, command, native = self.submission()
        state = {"locked": False}
        class Guard:
            def __enter__(self):
                state["locked"] = True
            def __exit__(self, *_args):
                state["locked"] = False
        async def wait_for_broadcast():
            assert not state["locked"]
        def start_broadcast(_prepared):
            assert state["locked"]
            return wait_for_broadcast()
        client._edgepilot_broadcast_guard.side_effect = lambda *_args: Guard()
        client._order_submitter.submit_prepared_market_order = Mock(side_effect=start_broadcast)
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_submitted.assert_called_once()
        client.generate_order_rejected.assert_not_called()

    async def test_cursor_advance_during_native_dispatch_preserves_unknown_order(self):
        client, command, native = self.submission()
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        async def wait_for_broadcast():
            return None
        def start_broadcast(_prepared):
            # 模拟原生接收线程恰在 Python 核游标之后推进，已无法撤销调用。
            client.current_stream_cursor.return_value = (1, 2)
            return wait_for_broadcast()
        client._order_submitter.submit_prepared_market_order = Mock(side_effect=start_broadcast)
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_submitted.assert_called_once()
        client.generate_order_rejected.assert_not_called()
        self.assertTrue(client._startup_stream_changed)
        self.assertIn("order-1", client._submitted_identities)

    async def test_missing_or_conflicting_persisted_pair_never_dispatches(self):
        for pair in (None, (True, 0xFFFFFFFF), (1, 4), (0, 0xFFFFFFFF), (1, 0x100000000)):
            with self.subTest(pair=pair):
                client, command, _ = self.submission()
                client._edgepilot_resolve_pair.return_value = pair
                client._set_connected = Mock()
                client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
                await EXECUTION.DydxExecutionClient._submit_order(client, command)
                client.generate_order_rejected.assert_called_once()
                client._ws_client.register_order_context.assert_not_called()
                client._dispatch_order.assert_not_awaited()
        client, command, _ = self.submission()
        client._encoder.get.return_value = (2, 0xFFFFFFFF)
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_rejected.assert_called_once()
        client._dispatch_order.assert_not_awaited()

    async def test_cancel_reuses_persisted_pair_instead_of_allocating(self):
        client, command, _ = self.submission()
        instrument = SimpleNamespace(venue="DYDX")
        order = SimpleNamespace(instrument_id=instrument, strategy_id="strategy", trader_id="TRADER-001",
                                account_id="DYDX-001", is_open=True, is_inflight=False,
                                venue_order_id="venue", client_order_id="order-1")
        client.venue, client.account_id = "DYDX", "DYDX-001"
        client._cache = SimpleNamespace(order=Mock(return_value=order))
        client._order_contexts[1] = (1, None)
        client._order_submitter.cancel_order = AsyncMock()
        cancel = SimpleNamespace(strategy_id="strategy", trader_id="TRADER-001", instrument_id=order.instrument_id,
                                 client_order_id="order-1", venue_order_id="venue")
        await EXECUTION.DydxExecutionClient._cancel_order(client, cancel)
        self.assertEqual(client._order_submitter.cancel_order.await_args.kwargs["client_order_id"], 1)
        client._edgepilot_resolve_pair.assert_called_once_with("order-1")
        client._encoder.register_persisted.assert_called_once_with("order-1", 1, 0xFFFFFFFF)

    async def test_non_market_orders_are_rejected_before_registration_or_dispatch(self):
        for order_type in (EXECUTION.OrderType.LIMIT, EXECUTION.OrderType.STOP_MARKET, EXECUTION.OrderType.STOP_LIMIT):
            with self.subTest(order_type=order_type):
                client, command, _ = self.submission()
                command.order.order_type = order_type
                await EXECUTION.DydxExecutionClient._submit_order(client, command)
                client.generate_order_rejected.assert_called_once()
                client._ws_client.register_order_context.assert_not_called()
                client._dispatch_order.assert_not_awaited()

    async def test_stale_block_height_never_dispatches(self):
        client, command, _ = self.submission()
        client._clock.timestamp_ns.return_value = 61_000_000_002
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        await EXECUTION.DydxExecutionClient._submit_order(client, command)
        self.assertTrue(client._startup_stream_changed)
        client.generate_order_rejected.assert_called_once()
        client._ws_client.register_order_context.assert_not_called()
        client._dispatch_order.assert_not_awaited()

    async def test_disconnected_stream_latches_guard_before_submit_or_cancel(self):
        client, command, _ = self.submission()
        client._set_connected = Mock()
        client._trip_stream_guard = MethodType(EXECUTION.DydxExecutionClient._trip_stream_guard, client)
        client._ws_client.is_subaccount_ready.return_value = False
        await EXECUTION.DydxExecutionClient._submit_order(client, command)
        self.assertTrue(client._startup_stream_changed)
        client._set_connected.assert_called_once_with(False)
        client._dispatch_order.assert_not_awaited()
        client.generate_order_cancel_rejected = Mock()
        cancel = SimpleNamespace(strategy_id="strategy", instrument_id="BTC-USD-PERP.DYDX",
                                 client_order_id="order-1", venue_order_id=None)
        await EXECUTION.DydxExecutionClient._cancel_order(client, cancel)
        client.generate_order_cancel_rejected.assert_called_once()

    async def test_dispatch_error_or_cancellation_keeps_submitted_unresolved(self):
        for error in (RuntimeError("response lost after broadcast"), asyncio.CancelledError()):
            with self.subTest(error=type(error).__name__):
                client, command, native = self.submission()
                client._dispatch_order.side_effect = error
                with patch.object(EXECUTION, "nautilus_pyo3", native), \
                        patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                        patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
                    if isinstance(error, asyncio.CancelledError):
                        with self.assertRaises(asyncio.CancelledError):
                            await EXECUTION.DydxExecutionClient._submit_order(client, command)
                    else:
                        await EXECUTION.DydxExecutionClient._submit_order(client, command)
                client.generate_order_submitted.assert_called_once()
                client._dispatch_order.assert_awaited_once()
                client.generate_order_rejected.assert_not_called()

    async def test_unsupported_type_is_rejected_without_native_submission(self):
        client, command, native = self.submission()
        command.order.order_type = "UNSUPPORTED"
        handlers = ("_submit_market_order", "_submit_limit_order", "_submit_stop_market_order",
                    "_submit_stop_limit_order", "_submit_take_profit_market_order", "_submit_take_profit_limit_order")
        for name in handlers:
            setattr(client, name, AsyncMock())
        client._dispatch_order = MethodType(EXECUTION.DydxExecutionClient._dispatch_order, client)
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_rejected.assert_called_once()
        for name in handlers:
            getattr(client, name).assert_not_awaited()

    async def test_non_demo_limit_submit_and_cancel_use_original_encoder_without_host(self):
        client, command, native = self.submission()
        client.dydx_demo_reconciliation_guard = False
        command.order.order_type = EXECUTION.OrderType.LIMIT
        client._encoder.encode = Mock(return_value=(42, 123))
        client._legacy_submit_order = MethodType(EXECUTION.DydxExecutionClient._legacy_submit_order, client)
        client._legacy_cancel_order = MethodType(EXECUTION.DydxExecutionClient._legacy_cancel_order, client)
        client._cache = SimpleNamespace(order=Mock(return_value=command.order))
        client._order_submitter.cancel_order = AsyncMock()
        cancel = SimpleNamespace(strategy_id=command.strategy_id, instrument_id=command.order.instrument_id,
                                 client_order_id=command.order.client_order_id, venue_order_id=None)
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1):
            # 未注入 Host 回调也可走原限价单与对应撤单链路。
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
            await EXECUTION.DydxExecutionClient._cancel_order(client, cancel)
        client._dispatch_order.assert_awaited_once_with(command.order, 42, 123)
        client._order_submitter.cancel_order.assert_awaited_once_with(
            instrument_id=str(command.order.instrument_id), client_order_id=42,
            time_in_force=1, expire_time_ns=None,
        )
        client._edgepilot_record_prepared.assert_not_called()
        client._edgepilot_resolve_pair.assert_not_called()

    async def test_non_demo_mass_reconciliation_does_not_require_host_baseline(self):
        client = EXECUTION.DydxExecutionClient.__new__(EXECUTION.DydxExecutionClient)
        client.dydx_demo_reconciliation_guard = False
        mass = object()
        with patch.object(EXECUTION.LiveExecutionClient, "generate_mass_status", new_callable=AsyncMock) as query:
            query.return_value = mass
            self.assertIs(await client.generate_mass_status(60), mass)
            query.assert_awaited_once_with(60)

    async def test_non_demo_batch_cancel_uses_original_encoder_without_host(self):
        client, command, _ = self.submission()
        client.dydx_demo_reconciliation_guard = False
        client._encoder.encode = Mock(return_value=(42, 123))
        client._order_contexts = {42: (1, None)}
        client._legacy_batch_cancel_orders = MethodType(EXECUTION.DydxExecutionClient._legacy_batch_cancel_orders, client)
        client._cache = SimpleNamespace(order=Mock(return_value=command.order))
        client._order_submitter.cancel_orders_batch = AsyncMock()
        cancel = SimpleNamespace(client_order_id=command.order.client_order_id)
        await EXECUTION.DydxExecutionClient._batch_cancel_orders(client, SimpleNamespace(cancels=[cancel]))
        client._order_submitter.cancel_orders_batch.assert_awaited_once_with(
            [(str(command.order.instrument_id), 42, 1, None)],
        )
        client._edgepilot_resolve_pair.assert_not_called()

    async def test_non_demo_cancel_all_uses_original_encoder_without_host(self):
        client, command, _ = self.submission()
        client.dydx_demo_reconciliation_guard = False
        client._encoder.encode = Mock(return_value=(42, 123))
        client._order_contexts = {42: (1, None)}
        client._legacy_cancel_all_orders = MethodType(EXECUTION.DydxExecutionClient._legacy_cancel_all_orders, client)
        client._cache = SimpleNamespace(orders_open=Mock(return_value=[command.order]))
        client._order_submitter.cancel_orders_batch = AsyncMock()
        await EXECUTION.DydxExecutionClient._cancel_all_orders(
            client, SimpleNamespace(instrument_id=command.order.instrument_id),
        )
        client._order_submitter.cancel_orders_batch.assert_awaited_once_with(
            [(str(command.order.instrument_id), 42, 1, None)],
        )
        client._edgepilot_resolve_pair.assert_not_called()

    async def test_non_demo_private_fill_is_delivered_before_demo_startup(self):
        client, _, native = self.submission()
        client.dydx_demo_reconciliation_guard = False
        client._startup_reconciled = False
        client._legacy_handle_msg = MethodType(EXECUTION.DydxExecutionClient._legacy_handle_msg, client)
        client._send_order_event = Mock()
        class NativeFill:
            def to_dict(self):
                return {"offline": "fill"}
        for name in ("AccountState", "OrderAccepted", "OrderCanceled", "OrderStatusReport",
                     "FillReport", "PositionStatusReport"):
            setattr(native, name, type(name, (), {}))
        native.OrderFilled = NativeFill
        converted = object()
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "OrderFilled", SimpleNamespace(from_dict=Mock(return_value=converted))):
            EXECUTION.DydxExecutionClient._handle_msg(client, NativeFill())
        client._send_order_event.assert_called_once_with(converted)

    async def test_legacy_external_numeric_terminal_never_allocates_or_removes_local_context(self):
        client, _, native = self.submission()
        client.dydx_demo_reconciliation_guard = False
        client._legacy_handle_msg = MethodType(EXECUTION.DydxExecutionClient._legacy_handle_msg, client)
        client._legacy_cleanup_order_context = MethodType(EXECUTION.DydxExecutionClient._legacy_cleanup_order_context, client)
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._order_contexts = {42: (1, None)}
        client._encoder.get = Mock(return_value=(42, 4))
        client._encoder.decode_registered = Mock(return_value="different-local-order")
        client._encoder.encode = Mock(side_effect=RuntimeError("numeric ID collision"))
        client._send_order_status_report = Mock()
        native.OrderStatusReport = type("NativeStatus", (), {})
        for name in ("AccountState", "OrderAccepted", "OrderFilled", "OrderCanceled", "FillReport", "PositionStatusReport"):
            setattr(native, name, type(name, (), {}))
        report = SimpleNamespace(client_order_id="42", order_status=next(iter(client._TERMINAL_STATUSES)))
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "OrderStatusReport", SimpleNamespace(from_pyo3=Mock(return_value=report))):
            EXECUTION.DydxExecutionClient._handle_msg(client, native.OrderStatusReport())
        client._encoder.encode.assert_not_called()
        self.assertEqual(client._order_contexts, {42: (1, None)})
        client._send_order_status_report.assert_called_once_with(report)

    async def test_legacy_cleanup_error_does_not_drop_terminal_report(self):
        client, _, native = self.submission()
        client.dydx_demo_reconciliation_guard = False
        client._legacy_handle_msg = MethodType(EXECUTION.DydxExecutionClient._legacy_handle_msg, client)
        client._legacy_cleanup_order_context = Mock(side_effect=RuntimeError("cleanup failed"))
        client._send_order_status_report = Mock()
        native.OrderStatusReport = type("NativeStatus", (), {})
        for name in ("AccountState", "OrderAccepted", "OrderFilled", "OrderCanceled", "FillReport", "PositionStatusReport"):
            setattr(native, name, type(name, (), {}))
        report = object()
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "OrderStatusReport", SimpleNamespace(from_pyo3=Mock(return_value=report))):
            EXECUTION.DydxExecutionClient._handle_msg(client, native.OrderStatusReport())
        client._send_order_status_report.assert_called_once_with(report)

    async def test_legacy_terminal_cleans_registered_o_format_context(self):
        client, _, _ = self.submission()
        client._TERMINAL_STATUSES = EXECUTION.DydxExecutionClient._TERMINAL_STATUSES
        client._order_contexts = {42: (1, None), 43: (1, None)}
        local_id = "O-20260131-174827-001-001-1"
        # O 格式无 forward 缓存，get 通过确定性计算得到 pair，reverse 证明本单已登记。
        client._encoder.get = Mock(return_value=(42, 123))
        client._encoder.decode_registered = Mock(return_value=local_id)
        client._encoder.encode = Mock(side_effect=RuntimeError("must not allocate"))
        report = SimpleNamespace(client_order_id=local_id, order_status=next(iter(client._TERMINAL_STATUSES)))
        EXECUTION.DydxExecutionClient._legacy_cleanup_order_context(client, report)
        self.assertEqual(client._order_contexts, {43: (1, None)})
        client._encoder.get.assert_called_once_with(local_id)
        client._encoder.decode_registered.assert_called_once_with(42, 123)
        client._encoder.encode.assert_not_called()

    async def test_successful_dispatch_still_delivers_native_fill(self):
        client, command, native = self.submission()
        class NativeFill:
            def to_dict(self):
                return {"offline": "fill"}
        # 不同类型用于覆盖 _handle_msg 的真实分派逻辑，不连接交易所。
        native.AccountState = type("AccountState", (), {})
        native.OrderAccepted = type("OrderAccepted", (), {})
        native.OrderFilled = NativeFill
        native.OrderCanceled = type("OrderCanceled", (), {})
        native.OrderStatusReport = type("OrderStatusReport", (), {})
        native.FillReport = type("FillReport", (), {})
        native.PositionStatusReport = type("PositionStatusReport", (), {})
        converted = SimpleNamespace(client_order_id="order-1")
        client._send_order_event = Mock()
        client._handle_stream_order_event = Mock(side_effect=client._send_order_event)
        client._private_origin_is_current = Mock(return_value=True)
        client._handle_demo_private_payload = MethodType(EXECUTION.DydxExecutionClient._handle_demo_private_payload, client)
        async def dispatch(*_args):
            EXECUTION.DydxExecutionClient._handle_msg(client, {"type": "demo_private_event", "epoch": 0,
                                                              "sequence": 1, "payload": NativeFill()})
        client._dispatch_order.side_effect = dispatch
        with patch.object(EXECUTION, "nautilus_pyo3", native), \
                patch.object(EXECUTION, "order_side_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "order_type_to_pyo3", return_value=1), \
                patch.object(EXECUTION, "OrderFilled", SimpleNamespace(from_dict=Mock(return_value=converted))):
            await EXECUTION.DydxExecutionClient._submit_order(client, command)
        client.generate_order_submitted.assert_called_once()
        client._send_order_event.assert_called_once_with(converted)
        client.generate_order_rejected.assert_not_called()


if __name__ == "__main__":
    unittest.main()
