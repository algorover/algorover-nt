# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Execution client for the dYdX v4 decentralized crypto exchange.

This client uses Rust-backed HTTP, WebSocket, and gRPC clients for order execution.

Supported order types:
  - MARKET: Immediate execution at best available price
  - LIMIT: Maker orders with optional post-only flag
  - STOP_MARKET: Triggered when price crosses trigger_price
  - STOP_LIMIT: Triggered stop with limit price
  - MARKET_IF_TOUCHED: Take profit market (triggers on price touch)
  - LIMIT_IF_TOUCHED: Take profit limit (triggers on price touch)

"""

import asyncio
import hashlib
import json
import os
import uuid
from decimal import Decimal

from nautilus_trader.adapters.dydx.config import DydxExecClientConfig
from nautilus_trader.adapters.dydx.constants import DYDX_VENUE
from nautilus_trader.adapters.dydx.providers import DydxInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.datetime import nanos_to_secs
from nautilus_trader.core.nautilus_pyo3 import DydxNetwork
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import BatchCancelOrders
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import QueryAccount
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.events import AccountState
from nautilus_trader.model.events import OrderAccepted
from nautilus_trader.model.events import OrderCanceled
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.functions import order_side_to_pyo3
from nautilus_trader.model.functions import order_side_to_str
from nautilus_trader.model.functions import order_status_to_str
from nautilus_trader.model.functions import order_type_to_pyo3
from nautilus_trader.model.functions import order_type_to_str
from nautilus_trader.model.functions import time_in_force_to_str
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.orders import LimitIfTouchedOrder
from nautilus_trader.model.orders import LimitOrder
from nautilus_trader.model.orders import MarketIfTouchedOrder
from nautilus_trader.model.orders import MarketOrder
from nautilus_trader.model.orders import Order
from nautilus_trader.model.orders import StopLimitOrder
from nautilus_trader.model.orders import StopMarketOrder


_DYDX_BASELINE_TIMEOUT_SECONDS = 90.0
_DYDX_ACCOUNT_TIMEOUT_SECONDS = 20.0
_DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS = 120.0


def _cancel_order_in_scope(client, command, order) -> bool:
    """撤单身份必须同时匹配账户、策略、交易者和交易所标的。"""
    return (order is not None and command.trader_id == client.trader_id and order.trader_id == command.trader_id
            and order.strategy_id == command.strategy_id and order.instrument_id == command.instrument_id
            and order.instrument_id.venue == client.venue and order.account_id == client.account_id
            and (order.is_open or order.is_inflight)
            and (command.venue_order_id is None or order.venue_order_id == command.venue_order_id))


async def _request_baseline_account(client, expected_cursor, deadline):
    """仅对可辨认的缺 Age 和请求超时有限重试，始终要求原私流连续。"""
    loop = asyncio.get_running_loop()
    last_error = None
    for attempt in range(12):
        if client._baseline_stream_cursor() != expected_cursor:
            raise RuntimeError("dYdX private stream changed during account snapshot retry")
        remaining = deadline - loop.time()
        if remaining <= 0:
            break
        try:
            return await asyncio.wait_for(
                client._http_client.request_account_snapshot_evidence(client._wallet_address, client._subaccount),
                timeout=min(_DYDX_ACCOUNT_TIMEOUT_SECONDS, remaining),
            )
        except TimeoutError as error:
            last_error = error
        except ValueError as error:
            # 原生层将错误转成 ValueError，只重试确定的缺头错误，其他错误原样传播。
            if str(error) != "dYdX subaccount response missing Age header":
                raise
            last_error = error
        if attempt < 11:
            remaining = deadline - loop.time()
            if remaining > 0:
                await asyncio.sleep(min(0.5, remaining))
    raise TimeoutError("dYdX account snapshot Age or response timed out") from last_error


def _get_expire_time_secs(order: Order) -> int | None:
    if hasattr(order, "expire_time_ns") and order.expire_time_ns:
        return int(nanos_to_secs(order.expire_time_ns))
    return None


_DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS = 5.0
# 与既有产品对账的可见延迟一致，连续稳定不等于交易所提供原子水位。
_DYDX_TERMINAL_POLL_INTERVAL_SECONDS = 60.0
_DYDX_TERMINAL_POLL_ROUNDS = 3
# 未决时定期提示；时间经过不能推断交易所终态。
_DYDX_UNCONFIRMED_ORDER_TIMEOUT_SECONDS = 90.0


class DydxExecutionClient(LiveExecutionClient):
    """
    Provides an execution client for the dYdX v4 decentralized crypto exchange.

    This client uses Rust-backed HTTP, WebSocket, and gRPC clients for order execution.
    Order submission uses the gRPC client for low-latency Cosmos SDK transactions.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.DydxHttpClient
        The dYdX HTTP client (Rust-backed).
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : DydxInstrumentProvider
        The instrument provider.
    config : DydxExecClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: nautilus_pyo3.DydxHttpClient,  # type: ignore[name-defined]
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: DydxInstrumentProvider,
        config: DydxExecClientConfig,
        name: str | None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or DYDX_VENUE.value),
            venue=DYDX_VENUE,
            oms_type=OmsType.NETTING,
            instrument_provider=instrument_provider,
            account_type=AccountType.MARGIN,
            base_currency=None,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        self._instrument_provider: DydxInstrumentProvider = instrument_provider

        # Configuration
        self._config = config
        self._subaccount = config.subaccount
        self._network = config.environment or DydxNetwork.MAINNET
        self._is_testnet = self._network == DydxNetwork.TESTNET
        self._log.info(f"network={self._network}", LogColor.BLUE)
        self._log.info(f"{config.subaccount=}", LogColor.BLUE)
        self._log.info(f"{config.max_retries=}", LogColor.BLUE)
        self._log.info(f"{config.retry_delay_initial_ms=}", LogColor.BLUE)
        self._log.info(f"{config.retry_delay_max_ms=}", LogColor.BLUE)

        # HTTP API
        self._http_client = client

        # Resolve URLs
        ws_url = config.base_url_ws or nautilus_pyo3.get_dydx_ws_url(self._network)  # type: ignore[attr-defined]
        grpc_urls = config.base_url_grpc or nautilus_pyo3.get_dydx_grpc_urls(self._network)  # type: ignore[attr-defined]

        # Initialize gRPC and order submitter (created on connect)
        self._grpc_client: nautilus_pyo3.DydxGrpcClient | None = None  # type: ignore[name-defined]
        self._order_submitter: nautilus_pyo3.DydxOrderSubmitter | None = None  # type: ignore[name-defined]
        self._grpc_urls = grpc_urls

        # Bidirectional client order ID encoder (set from WS client in _connect)
        self._encoder: nautilus_pyo3.DydxClientOrderIdEncoder | None = None  # type: ignore[name-defined]

        # Order context for cancellation (client_id_u32 -> (tif_value, expire_time_ns))
        self._order_contexts: dict[int, tuple[int | None, int | None]] = {}

        # WebSocket API (private client for account updates)
        self._ws_client: nautilus_pyo3.DydxWebSocketClient | None = None  # type: ignore[name-defined]
        self._ws_url = ws_url

        # Account tracking
        self._wallet_address: str | None = None
        self._pyo3_account_id: nautilus_pyo3.AccountId | None = None
        self._startup_reconciled = False
        self._startup_stream_changed = False
        self._submitted_identities = {}
        self._pending_accepted_events = {}
        self._acceptance_tasks = set()
        self._observed_block_height = 0
        self._observed_block_time_ns = 0
        self._edgepilot_account_fingerprint = None
        self._edgepilot_resolve_pair = None
        self._edgepilot_confirm_baseline = None
        self._edgepilot_stream_dirty = None
        self._edgepilot_record_prepared = None
        self._edgepilot_account_change = None
        self._edgepilot_account_freeze = None
        self._edgepilot_account_thaw = None
        self._edgepilot_zero_fill_account = None
        self._edgepilot_absent_ioc_account = None
        self._edgepilot_candidate_expiry = None
        self._edgepilot_candidate_terminal = None
        self._absent_account_lock = asyncio.Lock()
        self._edgepilot_order_terminal = None
        self._edgepilot_order_fills_committed = None
        self._edgepilot_begin_baseline = None
        self._edgepilot_broadcast_guard = None
        self._account_refresh_pending = False
        self._unconfirmed_order_evidence = False
        self._unverified_order_candidate = False
        self._pending_demo_candidates = {}
        self._pending_demo_candidate_metadata = {}
        self._demo_order_candidates = {}
        self._candidate_expiry_tasks = {}
        self._candidate_terminal_proofs = {}
        self._demo_candidate_conflicts = set()
        self._unconfirmed_order_timeout_task = None
        self._pending_native_fill_count = 0
        self._account_refresh_generation = 0
        self._account_refresh_height = 0
        self._account_refresh_event_height = 0
        self._account_refresh_event_ns = 0
        self._account_position_updates = {}
        self._account_asset_updates = {}
        self._account_verified_fills = {}
        self._account_refresh_task = None
        self._delivered_stream_cursor = None
        self._flat_baseline_cursor = None
        self._edgepilot_baseline_committed = False
        self._edgepilot_restore_checkpoint = None
        self.dydx_demo_reconciliation_guard = False

    def set_dydx_demo_reconciliation_guard(self, enabled: bool) -> None:
        """仅允许在连接前为 dYdX 测试网启用缺单保护。"""
        if type(enabled) is not bool or self._wallet_address is not None:
            raise ValueError("dYdX demo reconciliation guard must be configured before connect")
        if enabled and not self._is_testnet:
            raise ValueError("dYdX demo reconciliation guard requires testnet")
        self.dydx_demo_reconciliation_guard = enabled

    def set_dydx_identity_callbacks(
        self,
        *,
        account_fingerprint: str,
        resolve_pair,
        confirm_baseline,
        on_stream_dirty,
        record_prepared,
        on_account_change=None,
        on_account_freeze=None,
        on_account_thaw=None,
        on_order_terminal=None,
        begin_baseline=None,
        broadcast_guard=None,
        restore_checkpoint=None,
        are_order_fills_committed=None,
        on_zero_fill_account=None,
        on_absent_ioc_account=None,
        on_candidate_expiry=None,
        on_candidate_terminal=None,
    ) -> None:
        """连接前注入账户日志库回调；注入本身不解除启动或历史对账门禁。"""
        if self._edgepilot_account_fingerprint is not None or self._wallet_address is not None:
            raise RuntimeError("dYdX identity callbacks must be configured once before connect")
        if (not isinstance(account_fingerprint, str) or len(account_fingerprint) != 64
                or any(ch not in "0123456789abcdef" for ch in account_fingerprint)):
            raise ValueError("invalid dYdX account fingerprint")
        if not all(callable(fn) for fn in (resolve_pair, confirm_baseline, on_stream_dirty, record_prepared)):
            raise TypeError("dYdX identity callbacks must be callable")
        if any(fn is not None and not callable(fn) for fn in
               (on_account_change, on_account_freeze, on_account_thaw, on_order_terminal,
                begin_baseline, broadcast_guard, restore_checkpoint, are_order_fills_committed,
                on_zero_fill_account, on_absent_ioc_account, on_candidate_expiry, on_candidate_terminal)):
            raise TypeError("dYdX account coordination callbacks must be callable")
        self._edgepilot_account_fingerprint = account_fingerprint
        self._edgepilot_resolve_pair = resolve_pair
        self._edgepilot_confirm_baseline = confirm_baseline
        self._edgepilot_stream_dirty = on_stream_dirty
        self._edgepilot_record_prepared = record_prepared
        self._edgepilot_account_change = on_account_change
        self._edgepilot_account_freeze = on_account_freeze
        self._edgepilot_account_thaw = on_account_thaw
        self._edgepilot_order_terminal = on_order_terminal
        self._edgepilot_begin_baseline = begin_baseline
        self._edgepilot_broadcast_guard = broadcast_guard
        self._edgepilot_restore_checkpoint = restore_checkpoint
        self._edgepilot_order_fills_committed = are_order_fills_committed
        self._edgepilot_zero_fill_account = on_zero_fill_account
        self._edgepilot_absent_ioc_account = on_absent_ioc_account
        self._edgepilot_candidate_expiry = on_candidate_expiry
        self._edgepilot_candidate_terminal = on_candidate_terminal

    @property
    def pyo3_account_id(self) -> nautilus_pyo3.AccountId:
        """
        Return the PyO3 account ID, caching it if not already created.
        """
        if self._pyo3_account_id is None:
            self._pyo3_account_id = nautilus_pyo3.AccountId(self.account_id.value)
        return self._pyo3_account_id

    async def _connect(self) -> None:
        if self._pending_accepted_events or self._pending_native_fill_count:
            # 同进程重连不能把尚未处理的已接单事件当作干净启动。
            self._startup_stream_changed = True
            raise RuntimeError("dYdX pending accepted order events require reconciliation")
        # 每次连接重新建立启动屏障；账户余额事件仍需正常进入账户缓存。
        self._startup_reconciled = False
        self._startup_stream_changed = False
        self._observed_block_height = 0
        self._observed_block_time_ns = 0
        self._delivered_stream_cursor = None
        self._flat_baseline_cursor = None
        self._edgepilot_baseline_committed = False
        self._account_refresh_pending = False
        self._unconfirmed_order_evidence = False
        self._unverified_order_candidate = False
        self._pending_demo_candidates = {}
        self._pending_demo_candidate_metadata = {}
        self._demo_order_candidates = {}
        self._candidate_expiry_tasks = {}
        self._candidate_terminal_proofs = {}
        self._demo_candidate_conflicts = set()
        self._unconfirmed_order_timeout_task = None
        self._pending_native_fill_count = 0
        self._account_refresh_generation = 0
        self._account_refresh_height = 0
        self._account_refresh_event_height = 0
        self._account_refresh_event_ns = 0
        self._account_position_updates = {}
        self._account_asset_updates = {}
        self._account_verified_fills = {}
        # Load instruments
        await self._instrument_provider.initialize()

        # Fetch and cache instruments with full market params (needed for order quantization)
        await self._http_client.fetch_and_cache_instruments()

        # Initialize wallet from private key
        private_key = self._config.private_key
        if not private_key:
            env_var = "DYDX_TESTNET_PRIVATE_KEY" if self._is_testnet else "DYDX_PRIVATE_KEY"
            private_key = os.environ.get(env_var)

        if not private_key:
            # 不能返回成功，否则基类会错误地将执行客户端标记为已连接。
            raise RuntimeError(
                f"No private key provided. Set via config or "
                f"{'DYDX_TESTNET_PRIVATE_KEY' if self._is_testnet else 'DYDX_PRIVATE_KEY'} env var",
            )

        # Resolve wallet address: config → env var → derived from private key
        temp_wallet = nautilus_pyo3.DydxWallet.from_private_key(private_key)  # type: ignore[attr-defined]
        wallet_address = self._config.wallet_address
        if not wallet_address:
            wallet_env = (
                "DYDX_TESTNET_WALLET_ADDRESS" if self._is_testnet else "DYDX_WALLET_ADDRESS"
            )
            wallet_address = os.environ.get(wallet_env)
        if not wallet_address:
            wallet_address = temp_wallet.address()
        expected_fingerprint = getattr(self, "_edgepilot_account_fingerprint", None)
        if expected_fingerprint is not None:
            # 与 Host 冻结的主钱包和子账户身份一致；不输出地址或签名密钥。
            identity = f"{wallet_address}:{self._subaccount}".encode("ascii")
            if hashlib.sha256(identity).hexdigest() != expected_fingerprint:
                raise RuntimeError("dYdX account identity does not match the journal")
        self._wallet_address = wallet_address

        # Set account ID based on wallet address
        account_id = AccountId(f"{DYDX_VENUE.value}-{self._wallet_address}-{self._subaccount}")
        self._set_account_id(account_id)

        self._log.info(f"Wallet address: {self._wallet_address}", LogColor.BLUE)

        # Create gRPC client
        if isinstance(self._grpc_urls, str):
            # Single URL provided via config
            self._grpc_client = await nautilus_pyo3.DydxGrpcClient.connect_with_fallback(  # type: ignore[attr-defined]
                [self._grpc_urls],
            )
        else:
            # List of URLs from get_grpc_urls
            self._grpc_client = await nautilus_pyo3.DydxGrpcClient.connect_with_fallback(  # type: ignore[attr-defined]
                self._grpc_urls,
            )

        # Create order submitter (wallet owned internally)
        chain_id = "dydx-testnet-4" if self._is_testnet else "dydx-mainnet-1"
        self._order_submitter = nautilus_pyo3.DydxOrderSubmitter(  # type: ignore[attr-defined]
            grpc_client=self._grpc_client,
            http_client=self._http_client,
            private_key=private_key,
            wallet_address=self._wallet_address,
            subaccount_number=self._subaccount,
            chain_id=chain_id,
            grpc_rate_limit_per_second=self._config.grpc_rate_limit_per_second,
        )

        # Resolve authenticators for permissioned key trading
        await self._order_submitter.resolve_authenticators()

        # Connect private WebSocket for account updates
        self._ws_client = nautilus_pyo3.DydxWebSocketClient.new_private(  # type: ignore[attr-defined]
            url=self._ws_url,
            private_key=private_key,
            authenticator_ids=self._config.authenticator_ids or [],
            account_id=nautilus_pyo3.AccountId(account_id.value),
            heartbeat=20,
            proxy_url=self._config.proxy_url,
        )

        self._encoder = self._ws_client.encoder()
        self._ws_client.share_instrument_cache(self._http_client)

        instruments = self._instrument_provider.instruments_pyo3()
        await self._ws_client.connect(
            loop_=self._loop,
            instruments=instruments,
            callback=self._handle_msg,
            trader_id=nautilus_pyo3.TraderId(str(self.trader_id)),
            strict_demo=getattr(self, "dydx_demo_reconciliation_guard", False),
        )

        # Wait for connection
        await self._ws_client.wait_until_active(timeout_secs=30.0)
        # PyO3 暴露的属性名是 url，py_url 仅是 Rust 实现函数名。
        self._log.info(f"Connected to WebSocket {self._ws_client.url}", LogColor.BLUE)

        # Subscribe to account updates
        await self._ws_client.subscribe_subaccount(
            address=self._wallet_address,
            subaccount_number=self._subaccount,
        )
        # demo 需要当前连接的订阅确认作为账户基线证据。
        if getattr(self, "dydx_demo_reconciliation_guard", False):
            await self._ws_client.wait_until_subaccount_ready(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                timeout_secs=30.0,
            )

        # Subscribe to block height for order timing
        await self._ws_client.subscribe_block_height()

        # Fetch initial block height via gRPC and feed to submitter
        try:
            initial_height = await self._grpc_client.latest_block_height()
            self._order_submitter.set_block_height(initial_height)
            if initial_height > 0:
                self._observed_block_height = initial_height
                self._observed_block_time_ns = self._clock.timestamp_ns()
            self._log.info(f"Initial block height: {initial_height}", LogColor.BLUE)
        except Exception as e:
            self._log.warning(f"Failed to fetch initial block height: {e}")

        await self._await_account_registered(timeout_secs=30.0)

    async def _disconnect(self) -> None:
        self._startup_reconciled = False
        self._startup_stream_changed = True
        self._edgepilot_baseline_committed = False
        refresh_task = getattr(self, "_account_refresh_task", None)
        if refresh_task is not None:
            refresh_task.cancel()
            await asyncio.gather(refresh_task, return_exceptions=True)
            self._account_refresh_task = None
        for task in self._acceptance_tasks:
            task.cancel()
        if self._acceptance_tasks:
            await asyncio.gather(*self._acceptance_tasks, return_exceptions=True)
        # Delay to allow websocket to send any unsubscribe messages
        await asyncio.sleep(1.0)

        # Shutdown websocket
        if self._ws_client is not None and not self._ws_client.is_closed():
            self._log.debug("Disconnecting WebSocket")
            await self._ws_client.disconnect()
            self._log.debug("Disconnected from WebSocket")

    def _handle_msg(self, raw: object) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return self._legacy_handle_msg(raw)
        try:
            if isinstance(raw, dict) and raw.get("type") == "demo_private_event":
                # 证据失效已锁存后，同代排队的账户快照也不得继续更新。
                if self._startup_stream_changed:
                    return
                epoch, sequence = raw.get("epoch"), raw.get("sequence")
                if (type(epoch) is not int or type(sequence) is not int or epoch < 0 or sequence < 0
                        or not self._private_origin_is_current(epoch)):
                    self._trip_stream_guard("private stream frame origin changed")
                    return
                # 同一帧回调按 FIFO 到达；序号允许落后于原生已接收帧。
                self._active_private_origin_epoch = epoch
                try:
                    self._handle_demo_private_payload(raw.get("payload"))
                finally:
                    self._active_private_origin_epoch = None
                return
            if isinstance(raw, (nautilus_pyo3.AccountState, nautilus_pyo3.OrderAccepted,
                                nautilus_pyo3.OrderFilled, nautilus_pyo3.OrderCanceled,
                                nautilus_pyo3.OrderStatusReport, nautilus_pyo3.FillReport,
                                nautilus_pyo3.PositionStatusReport)):
                if self._startup_stream_changed:
                    return
                self._trip_stream_guard("private stream event missing frame origin")
                return
            if isinstance(raw, dict):
                if (self._startup_stream_changed
                        and raw.get("type") not in {"private_stream_error", "subaccount_stream_fence"}):
                    return
                self._handle_dict_message(raw)
            else:
                self._log.warning(f"Ignoring message of type {type(raw).__name__}")
        except Exception as e:
            self._log.error(f"Error handling WebSocket message: {e}")
            self._trip_stream_guard("private stream message could not be processed")

    def _private_origin_is_current(self, epoch: int) -> bool:
        """只比较连接代次，同连接内允许尚未交付的后续帧已被接收。"""
        try:
            native = self._ws_client.subaccount_stream_cursor(self._wallet_address, self._subaccount)
            delivered = getattr(self, "_delivered_stream_cursor", None)
            return (native is not None and native[0] == epoch
                    and (delivered is None or delivered[0] == epoch))
        except Exception:
            return False

    def _handle_demo_private_payload(self, raw: object) -> None:
        try:
            if self._startup_stream_changed and isinstance(raw, (
                nautilus_pyo3.OrderAccepted, nautilus_pyo3.OrderFilled, nautilus_pyo3.OrderCanceled,
                nautilus_pyo3.OrderStatusReport, nautilus_pyo3.FillReport, nautilus_pyo3.PositionStatusReport,
            )):
                # 断线或证据超时后，迟到回调不能在新的身份屏障建立前修改执行引擎。
                return
            if not self._startup_reconciled and isinstance(raw, (
                nautilus_pyo3.OrderAccepted, nautilus_pyo3.OrderFilled, nautilus_pyo3.OrderCanceled,
                nautilus_pyo3.OrderStatusReport, nautilus_pyo3.FillReport, nautilus_pyo3.PositionStatusReport,
            )):
                # REST 快照与私有流发生并发变化时，不能把旧快照当作当前状态；附带事件类型便于定位。
                self._trip_stream_guard(
                    f"private stream changed during startup reconciliation ({type(raw).__name__})")
                return
            if isinstance(raw, dict):
                self._handle_dict_message(raw)
            elif isinstance(raw, nautilus_pyo3.AccountState):
                self._handle_account_state(raw)
            elif isinstance(raw, nautilus_pyo3.OrderAccepted):
                event = OrderAccepted.from_dict(raw.to_dict())
                self._handle_stream_order_event(event, accepted=True)
            elif isinstance(raw, nautilus_pyo3.OrderFilled):
                event = OrderFilled.from_dict(raw.to_dict())
                self._handle_stream_order_event(event)
            elif isinstance(raw, nautilus_pyo3.OrderCanceled):
                event = OrderCanceled.from_dict(raw.to_dict())
                self._handle_stream_order_event(event)
            elif isinstance(raw, nautilus_pyo3.OrderStatusReport):
                report = OrderStatusReport.from_pyo3(raw)
                self._handle_stream_report(report, fill=False)
            elif isinstance(raw, nautilus_pyo3.FillReport):
                report = FillReport.from_pyo3(raw)
                self._handle_stream_report(report, fill=True)
            elif isinstance(raw, nautilus_pyo3.PositionStatusReport):
                # 未能与可信成交原子关联的仓位变动不能直接触发引擎合成对账。
                self._trip_stream_guard("unverified position update")
            else:
                self._log.warning(f"Ignoring message of type {type(raw).__name__}")
        except Exception as e:
            self._log.error(f"Error handling WebSocket message: {e}")
            self._trip_stream_guard("private stream message could not be processed")

    def _check_startup_stream(self) -> None:
        if self._startup_stream_changed:
            raise RuntimeError("dYdX private stream changed during startup reconciliation")
        if (self._ws_client is None or not self._wallet_address
                or not self._ws_client.is_subaccount_ready(self._wallet_address, self._subaccount)):
            self._trip_stream_guard("private stream disconnected during startup")
            raise RuntimeError("dYdX private stream disconnected during startup reconciliation")
        # 必须与已交付的私流水位和双快照基线一致；ACK 单独不足以放行。
        if self._flat_baseline_cursor is None or self.current_stream_cursor() != self._flat_baseline_cursor:
            self._trip_stream_guard("startup baseline stream cursor changed")
            raise RuntimeError("dYdX private stream continuity cannot be verified")

    def _finish_startup_reconciliation(self, success: bool) -> None:
        if success:
            self._check_startup_stream()
            self._startup_reconciled = True

    def _trip_stream_guard(self, reason: str) -> None:
        # 持续标记断连以使快照不健康，并阻止后续订单继续发送。
        # 私流代次失效后不能跨连接沿用任何尚未绑定的候选。
        getattr(self, "_pending_demo_candidates", {}).clear()
        getattr(self, "_pending_demo_candidate_metadata", {}).clear()
        getattr(self, "_candidate_terminal_proofs", {}).clear()
        getattr(self, "_demo_order_candidates", {}).clear()
        getattr(self, "_demo_candidate_conflicts", set()).clear()
        self._startup_stream_changed = True
        self._startup_reconciled = False
        self._edgepilot_baseline_committed = False
        self._set_connected(False)
        self._log.error(f"dYdX private stream identity unsafe: {reason}")
        dirty_callback = getattr(self, "_edgepilot_stream_dirty", None)
        if dirty_callback is not None:
            try:
                # Host 同步锁定下单准入；回调失败也不能释放本地屏障。
                dirty_callback(reason)
            except Exception as error:
                self._log.error(f"dYdX stream health callback failed: {type(error).__name__}")

    def _stream_allows_action(self) -> bool:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            # 非 demo 不依赖 Host 基线状态。
            return True
        if self._startup_reconciled and (self._ws_client is None or not self._wallet_address
                or not self._ws_client.is_subaccount_ready(self._wallet_address, self._subaccount)):
            self._trip_stream_guard("private stream disconnected")
        return (self._startup_reconciled and not self._startup_stream_changed
                and self._edgepilot_baseline_committed and not getattr(self, "_account_refresh_pending", False))

    def current_stream_cursor(self) -> tuple[int, int] | None:
        """返回当前已交付私流水位；不可证明时返回 None。"""
        try:
            return self._baseline_stream_cursor()
        except Exception:
            return None

    def commit_dydx_baseline(self, expected_cursor: tuple[int, int]) -> None:
        """Host 在日志事务确认基线后调用；Nautilus 启动成功本身不允许交易。"""
        if (not self._startup_reconciled or expected_cursor != self._flat_baseline_cursor
                or self.current_stream_cursor() != expected_cursor):
            self._trip_stream_guard("dYdX committed baseline cursor mismatch")
            raise RuntimeError("dYdX committed baseline cursor mismatch")
        self._edgepilot_baseline_committed = True

    def invalidate_dydx_baseline(self, reason: str) -> None:
        """Host 提交基线后再次检查失败时，立即关闭交易并通知日志库。"""
        self._trip_stream_guard(reason)

    def _trusted_stream_report(self, report: OrderStatusReport | FillReport) -> bool:
        try:
            self._restore_report_identity(report)
            if report.client_order_id is None:
                raise RuntimeError("unverified order identity")
            return True
        except Exception as e:
            self._trip_stream_guard(str(e))
            return False

    def _trusted_stream_order_event(self, event: object) -> bool:
        venue_id = event.venue_order_id
        local_id = event.client_order_id
        order = self._cache.order(local_id)
        if (venue_id is None or self._cache.client_order_id(venue_id) != local_id
                or self._cache.venue_order_id(local_id) != venue_id or order is None
                or order.venue_order_id != venue_id or order.instrument_id != event.instrument_id
                or (order.account_id is not None and order.account_id != event.account_id)
                or (hasattr(event, "order_side") and event.order_side != order.side)):
            self._trip_stream_guard("order event lacks verified venue identity")
            return False
        return True

    def _handle_stream_order_event(self, event: object, *, accepted: bool = False) -> None:
        local_id = event.client_order_id
        pending = self._pending_accepted_events.get(local_id)
        origin = getattr(self, "_active_private_origin_epoch", None)
        if pending is not None and origin is not None and pending.get("origin_epoch") != origin:
            self._trip_stream_guard("pending order events cross private stream epochs")
            return
        if getattr(self, "dydx_demo_reconciliation_guard", False) and isinstance(event, OrderCanceled):
            # demo 终态必须走带累计量的报告；裸撤单事件不足以证明没有迟到成交。
            self._trip_stream_guard("unverified cancellation event")
            return
        if getattr(self, "dydx_demo_reconciliation_guard", False) and isinstance(event, OrderFilled):
            # 同一交易所成交 ID 重播必须幂等；同 ID 内容冲突不能落账。
            order = self._cache.order(local_id)
            prior = [item for item in (order.events if order is not None else [])
                     if isinstance(item, OrderFilled) and item.trade_id == event.trade_id]
            if pending is not None:
                prior.extend(item for kind, item in pending["events"]
                             if kind == "event" and isinstance(item, OrderFilled) and item.trade_id == event.trade_id)
            if prior:
                fields = ("trader_id", "strategy_id", "account_id", "instrument_id", "client_order_id",
                          "venue_order_id", "position_id", "order_side", "order_type", "last_qty", "last_px",
                          "currency", "commission", "liquidity_side", "ts_event")
                if any(any(getattr(old, key) != getattr(event, key) for key in fields) for old in prior):
                    self._trip_stream_guard("duplicate fill identity conflicts")
                return
        if pending is not None:
            if event.venue_order_id != pending["venue_order_id"] or accepted:
                self._trip_stream_guard("conflicting or duplicate pending acceptance")
                return
            if len(pending["events"]) >= 256:
                self._trip_stream_guard("pending order event buffer exceeded")
                return
            pending["events"].append(("event", event))
            return

        if accepted and self._cache.client_order_id(event.venue_order_id) is None:
            identity = self._submitted_identities.get(local_id)
            order = self._cache.order(local_id)
            if (identity is None or order is None or order.venue_order_id is not None
                    or order.is_closed or event.venue_order_id is None
                    or event.account_id != self.account_id or event.strategy_id != identity["strategy_id"]
                    or event.instrument_id != identity["instrument_id"]
                    or order.client_order_id != local_id or order.instrument_id != identity["instrument_id"]
                    or order.side != identity["side"] or order.quantity != identity["quantity"]
                    or self._ws_client is None
                    or not self._ws_client.is_verified_order_identity(
                        nautilus_pyo3.ClientOrderId(str(local_id)),
                        nautilus_pyo3.VenueOrderId(str(event.venue_order_id)),
                    )):
                self._trip_stream_guard("first acceptance lacks verified submission identity")
                return

            if getattr(self, "dydx_demo_reconciliation_guard", False):
                if local_id in getattr(self, "_demo_candidate_conflicts", set()):
                    # 候选冲突尚未消解，不能由后续报告单方面选择一个 UUID。
                    self._freeze_pending_order_evidence()
                    return
                pending_candidate = getattr(self, "_pending_demo_candidates", {}).get(local_id)
                candidate = getattr(self, "_demo_order_candidates", {}).get(local_id)
                candidate_venue = candidate["venue_order_id"] if candidate is not None else pending_candidate
                if candidate_venue is not None and candidate_venue != str(event.venue_order_id):
                    # 带高度报告与先前候选冲突时不能认领任一 UUID。
                    self._pending_demo_candidates.pop(local_id, None)
                    getattr(self, "_pending_demo_candidate_metadata", {}).pop(local_id, None)
                    self._demo_order_candidates.pop(local_id, None)
                    self._demo_candidate_conflicts.add(local_id)
                    self._unverified_order_candidate = True
                    self._freeze_pending_order_evidence()
                    return
                if candidate_venue is not None and local_id not in getattr(self, "_candidate_terminal_proofs", {}):
                    # 同一真实 UUID 的带高度报告已完成原生身份校验，候选无需继续保留。
                    self._pending_demo_candidates.pop(local_id, None)
                    getattr(self, "_pending_demo_candidate_metadata", {}).pop(local_id, None)
                    self._demo_order_candidates.pop(local_id, None)
                    if (not self._pending_demo_candidates and not self._demo_order_candidates
                            and not self._demo_candidate_conflicts):
                        self._unverified_order_candidate = False

            # Accepted 先进异步引擎队列；随后成交先暂存，直到缓存确实建立双向映射。
            if origin is not None and not self._private_origin_is_current(origin):
                self._trip_stream_guard("private connection changed before acceptance")
                return
            self._pending_accepted_events[local_id] = {"venue_order_id": event.venue_order_id, "events": [],
                                                       "origin_epoch": origin}
            self._send_order_event(event)
            task = asyncio.create_task(self._flush_accepted_events(local_id))
            self._acceptance_tasks.add(task)
            task.add_done_callback(self._acceptance_tasks.discard)
            return

        if self._trusted_stream_order_event(event):
            # 普通成交同样等待引擎入账，后续报告与终态清理不得越过它。
            self._pending_accepted_events[local_id] = {
                "venue_order_id": event.venue_order_id, "events": [("event", event)],
                "origin_epoch": origin,
            }
            task = asyncio.create_task(self._flush_accepted_events(local_id))
            self._acceptance_tasks.add(task)
            task.add_done_callback(self._acceptance_tasks.discard)

    def _handle_stream_report(self, report: OrderStatusReport | FillReport, *, fill: bool) -> None:
        local_id = report.client_order_id
        pending = self._pending_accepted_events.get(local_id)
        origin = getattr(self, "_active_private_origin_epoch", None)
        if pending is not None and origin is not None and pending.get("origin_epoch") != origin:
            self._trip_stream_guard("pending order reports cross private stream epochs")
            return
        if pending is not None:
            identity = self._submitted_identities.get(local_id)
            if (identity is None or report.venue_order_id != pending["venue_order_id"]
                    or report.account_id != self.account_id or report.instrument_id != identity["instrument_id"]
                    or report.order_side != identity["side"]):
                self._trip_stream_guard("pending order report identity conflicts")
                return
            if len(pending["events"]) >= 256:
                self._trip_stream_guard("pending order event buffer exceeded")
                return
            pending["events"].append(("fill_report" if fill else "order_report", report))
            return
        if self._trusted_stream_report(report):
            # 报告也与订单事件共用队列，不能抢在尚未落账的成交之前对账。
            self._pending_accepted_events[local_id] = {
                "venue_order_id": report.venue_order_id,
                "events": [("fill_report" if fill else "order_report", report)],
                "origin_epoch": origin,
            }
            task = asyncio.create_task(self._flush_accepted_events(local_id))
            self._acceptance_tasks.add(task)
            task.add_done_callback(self._acceptance_tasks.discard)

    async def _sample_demo_ioc_terminal(self, local_id, venue_id, order, report):
        """采样已过期 IOC 的订单和真实成交；不一致或网络错误时返回未决。"""
        try:
            identity = self._submitted_identities.get(local_id)
            details = identity.get("prepared_details") if identity else None
            cursor = self.current_stream_cursor()
            if (not isinstance(details, dict) or cursor is None
                    or details.get("account_address") != self._wallet_address
                    or details.get("subaccount_number") != self._subaccount
                    or type(details.get("good_til_block")) is not int
                    or self._observed_block_height <= details["good_til_block"]
                    or self._observed_block_time_ns <= 0
                    or not 0 <= self._clock.timestamp_ns() - self._observed_block_time_ns <= 60_000_000_000
                    or report.order_status != OrderStatus.CANCELED
                    or report.filled_qty != order.filled_qty):
                return None
            raw_orders = await asyncio.wait_for(
                self._http_client.request_all_order_identities(self._wallet_address, self._subaccount),
                timeout=_DYDX_ACCOUNT_TIMEOUT_SECONDS,
            )
            if not isinstance(raw_orders, list) or len(raw_orders) >= 1000:
                return None
            matches = [row for row in raw_orders if isinstance(row, dict)
                       and row.get("numeric_id") == details["client_order_id"]
                       and row.get("venue_order_id") == str(venue_id)]
            if len(matches) != 1:
                return None
            row = matches[0]
            subaccount_id = str(uuid.uuid5(uuid.UUID("0f9da948-a6fb-4c45-9edc-4685c3f3317d"),
                                           f"{self._wallet_address}-{self._subaccount}"))
            if (row.get("venue_order_id") != str(venue_id) or row.get("subaccount_id") != subaccount_id
                    or row.get("subaccount_number") != self._subaccount
                    or row.get("client_metadata") != details["client_metadata"]
                    or row.get("clob_pair_id") != details["clob_pair_id"]
                    or row.get("order_flags") != details["order_flags"]
                    or row.get("good_til_block") != details["good_til_block"]
                    or f"{row.get('market')}-PERP.DYDX" != str(order.instrument_id)
                    or row.get("side") != order_side_to_str(order.side)
                    or row.get("order_type") not in {"MARKET", "LIMIT"} or row.get("time_in_force") != "IOC"
                    or row.get("post_only") is not False or row.get("reduce_only") is not details["reduce_only"]
                    or row.get("status") != "CANCELED"
                    or type(row.get("created_at_height")) is not int
                    or not details["submission_block_height"] <= row["created_at_height"] <= details["good_til_block"]
                    or type(row.get("updated_at_height")) is not int
                    or row["updated_at_height"] < row["created_at_height"]
                    or Decimal(str(row["price"])) != Decimal(details["price"])
                    or Decimal(str(row["size"])) != Decimal(details["size"])
                    or Decimal(str(row["total_filled"])) != order.filled_qty.as_decimal()):
                return None
            reports = await asyncio.wait_for(self.generate_fill_reports(GenerateFillReports(
                instrument_id=order.instrument_id, venue_order_id=venue_id, start=None, end=None,
                command_id=UUID4(), ts_init=self._clock.timestamp_ns(),
            )), timeout=_DYDX_ACCOUNT_TIMEOUT_SECONDS)
            fills = [item for item in reports if item.venue_order_id == venue_id]
            events = [item for item in order.events if isinstance(item, OrderFilled)]
            if len(fills) != len(events) or len({str(item.trade_id) for item in fills}) != len(fills):
                return None
            by_id = {str(item.trade_id): item for item in events}
            for fill in fills:
                item = by_id.get(str(fill.trade_id))
                if (item is None or fill.account_id != item.account_id or fill.instrument_id != item.instrument_id
                        or fill.order_side != item.order_side or fill.last_qty != item.last_qty
                        or fill.last_px != item.last_px or fill.commission != item.commission
                        or fill.liquidity_side != item.liquidity_side
                        or fill.ts_event != item.ts_event):
                    return None
            committed = getattr(self, "_edgepilot_order_fills_committed", None)
            trade_ids = tuple(str(item.trade_id) for item in events)
            if (self.current_stream_cursor() != cursor or self._submitted_identities.get(local_id) is not identity
                    or committed is None or committed(str(local_id), str(venue_id), str(order.filled_qty), trade_ids) is not True):
                return None
            # 多轮签名只比较同一真实订单和真实成交；不把等待本身当作链上证明。
            return (str(venue_id), str(order.filled_qty), tuple(sorted(trade_ids)), cursor,
                    row["created_at_height"], row["updated_at_height"])
        except Exception:
            # 原生 HTTP 的异常类型并不固定，读取失败仅重试，不得视为空成交。
            return None

    async def _flush_accepted_events(self, local_id: object) -> None:
        try:
            deadline = asyncio.get_running_loop().time() + _DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS
            terminal_signature, terminal_rounds, terminal_next = None, 0, 0.0
            while self._startup_reconciled and not self._startup_stream_changed:
                pending = self._pending_accepted_events.get(local_id)
                if pending is None:
                    return
                origin = pending.get("origin_epoch")
                if origin is not None and not self._private_origin_is_current(origin):
                    self._trip_stream_guard("pending private event belongs to an old connection")
                    return
                order = self._cache.order(local_id)
                venue_id = pending["venue_order_id"]
                if (order is not None and order.venue_order_id == venue_id
                        and self._cache.client_order_id(venue_id) == local_id
                        and self._cache.venue_order_id(local_id) == venue_id):
                    # 同步转发保留 Rust 提供的事件顺序，异常时不再继续处理。
                    while pending["events"]:
                        index = 0
                        kind, event = pending["events"][index]
                        if (getattr(self, "dydx_demo_reconciliation_guard", False)
                                and kind == "order_report"):
                            if event.filled_qty < order.filled_qty:
                                # 较早的撤单/状态可能晚于真实成交，不能倒退累计量或合成事件。
                                if not self._trusted_stream_report(event):
                                    return
                                if event.order_status in {OrderStatus.REJECTED, OrderStatus.DENIED}:
                                    self._trip_stream_guard("rejected status conflicts with real fills")
                                    return
                                if (event.order_status in self._TERMINAL_STATUSES
                                        and order.filled_qty == order.quantity):
                                    committed = getattr(self, "_edgepilot_order_fills_committed", None)
                                    trade_ids = tuple(str(item.trade_id) for item in order.events
                                                      if isinstance(item, OrderFilled))
                                    if committed is None:
                                        self._trip_stream_guard("order fill journal verification is unavailable")
                                        return
                                    if committed(str(local_id), str(venue_id), str(order.quantity), trade_ids) is not True:
                                        # 满量由真实成交确认，丢弃旧终态前还要逐笔核对 Host 成交日志。
                                        if not self._freeze_pending_order_evidence():
                                            return
                                        await asyncio.sleep(0.1)
                                        continue
                                if (event.order_status not in self._TERMINAL_STATUSES
                                        or order.filled_qty == order.quantity):
                                    pending["events"].pop(0)
                                    continue
                            fill_index = next((i for i, (kind_i, event_i) in enumerate(pending["events"][1:], 1)
                                               if kind_i == "event" and isinstance(event_i, OrderFilled)), -1)
                            if fill_index >= 0 and (event.filled_qty > order.filled_qty
                                                    or event.order_status in self._TERMINAL_STATUSES):
                                # 先处理已验证的真实成交；较早的零成交撤单不能挡住后续成交。
                                index = fill_index
                                kind, fill_event = pending["events"][index]
                                if order.filled_qty.as_decimal() + fill_event.last_qty.as_decimal() > order.quantity.as_decimal():
                                    self._trip_stream_guard("real fills exceed submitted order quantity")
                                    return
                                event = fill_event
                            elif (event.filled_qty > order.filled_qty
                                  or (event.filled_qty < order.filled_qty
                                      and event.order_status in self._TERMINAL_STATUSES)):
                                if not self._freeze_pending_order_evidence():
                                    return
                                await asyncio.sleep(0.1)
                                continue
                        if kind == "event":
                            if not self._trusted_stream_order_event(event):
                                return
                            if origin is not None and not self._private_origin_is_current(origin):
                                self._trip_stream_guard("private connection changed before order event")
                                return
                            if getattr(self, "dydx_demo_reconciliation_guard", False):
                                deadline = asyncio.get_running_loop().time() + _DYDX_ORDER_EVIDENCE_TIMEOUT_SECONDS
                            self._send_order_event(event)
                            # 引擎事件本身异步入队，必须等入账后才能处理后续同步报告。
                            while not any(item.id == event.id for item in order.events):
                                if (not self._startup_reconciled or self._startup_stream_changed
                                        or asyncio.get_running_loop().time() >= deadline):
                                    self._trip_stream_guard("order event was not applied by execution engine")
                                    return
                                await asyncio.sleep(0.01)
                        elif not self._trusted_stream_report(event):
                            return
                        elif kind == "fill_report":
                            if origin is not None and not self._private_origin_is_current(origin):
                                self._trip_stream_guard("private connection changed before fill report")
                                return
                            self._send_fill_report(event)
                        else:
                            # 未有足够真实成交时不能让引擎根据状态报告推断成交。
                            if event.filled_qty != order.filled_qty:
                                self._trip_stream_guard("order report fill quantity is unverified")
                                return
                            if (getattr(self, "dydx_demo_reconciliation_guard", False)
                                    and event.order_status in self._TERMINAL_STATUSES):
                                if event.order_status == OrderStatus.FILLED and event.filled_qty != order.quantity:
                                    self._trip_stream_guard("filled status does not match submitted quantity")
                                    return
                                if event.order_status != OrderStatus.FILLED:
                                    # IOC 到期后多轮核对真实订单、成交与日志；网络异常保持未决。
                                    if not self._freeze_pending_order_evidence():
                                        return
                                    now = asyncio.get_running_loop().time()
                                    sample = getattr(self, "_sample_demo_ioc_terminal", None)
                                    candidate_proof = getattr(self, "_candidate_terminal_proofs", {}).get(local_id)
                                    candidate = getattr(self, "_demo_order_candidates", {}).get(local_id)
                                    # Host 已核验同一候选的三轮真实订单/成交；仅本游标的真实报告可复用该证明。
                                    if (candidate_proof is not None and candidate is candidate_proof["candidate"]
                                            and candidate_proof["cursor"] == self.current_stream_cursor()
                                            and candidate_proof["generation"] == self._account_refresh_generation
                                            and candidate["venue_order_id"] == str(venue_id)
                                            and event.order_status == OrderStatus.CANCELED
                                            and event.filled_qty.as_decimal() == 0
                                            and not self._pending_native_fill_count
                                            and not self._account_position_updates and not self._account_asset_updates
                                            and not self._account_verified_fills
                                            and not self._pending_demo_candidates and not self._demo_candidate_conflicts):
                                        terminal_rounds = _DYDX_TERMINAL_POLL_ROUNDS
                                    elif sample is not None and now >= terminal_next:
                                        signature = await sample(local_id, venue_id, order, event)
                                        if (not self._startup_reconciled or self._startup_stream_changed
                                                or self._pending_accepted_events.get(local_id) is not pending):
                                            return
                                        if any(kind_i == "event" and isinstance(item, OrderFilled)
                                               for kind_i, item in pending["events"][1:]):
                                            terminal_signature, terminal_rounds, terminal_next = None, 0, 0.0
                                            continue
                                        if signature is None or signature != terminal_signature:
                                            terminal_signature, terminal_rounds = signature, int(signature is not None)
                                        else:
                                            terminal_rounds += 1
                                        terminal_next = asyncio.get_running_loop().time() + _DYDX_TERMINAL_POLL_INTERVAL_SECONDS
                                    if terminal_rounds < _DYDX_TERMINAL_POLL_ROUNDS:
                                        await asyncio.sleep(0.1)
                                        continue
                                committed = getattr(self, "_edgepilot_order_fills_committed", None)
                                if committed is None:
                                    self._trip_stream_guard("order fill journal verification is unavailable")
                                    return
                                # 同时核对成交 ID 集合，避免不同成交金额巧合相等而提前终结。
                                trade_ids = tuple(str(item.trade_id) for item in order.events if isinstance(item, OrderFilled))
                                if committed(str(local_id), str(venue_id), str(event.filled_qty), trade_ids) is not True:
                                    if not self._freeze_pending_order_evidence():
                                        return
                                    await asyncio.sleep(0.1)
                                    continue
                            if origin is not None and not self._private_origin_is_current(origin):
                                self._trip_stream_guard("private connection changed before order report")
                                return
                            self._send_order_status_report(event)
                            if (getattr(self, "dydx_demo_reconciliation_guard", False)
                                    and event.order_status == OrderStatus.CANCELED
                                    and event.filled_qty.as_decimal() == 0
                                    and local_id not in getattr(self, "_candidate_terminal_proofs", {})
                                    and getattr(self, "_edgepilot_zero_fill_account", None) is not None):
                                # 等引擎与 Host 均记录零成交撤单，再独立核验账户并解冻。
                                task = asyncio.create_task(self._finish_zero_fill_account(local_id, venue_id))
                                self._acceptance_tasks.add(task)
                                task.add_done_callback(self._acceptance_tasks.discard)
                            if not getattr(self, "dydx_demo_reconciliation_guard", False):
                                self._cleanup_order_context(event)
                        pending["events"].pop(index)
                    # 原生身份保留到 Host 确认成交日志；仅有引擎终态不足以证明日志已落账。
                    self._pending_accepted_events.pop(local_id, None)
                    if (order.is_closed and local_id in self._submitted_identities
                            and local_id not in getattr(self, "_candidate_terminal_proofs", {})
                            and getattr(self, "_edgepilot_order_terminal", None) is not None):
                        task = asyncio.create_task(self._cleanup_confirmed_terminal(local_id, venue_id))
                        self._acceptance_tasks.add(task)
                        task.add_done_callback(self._acceptance_tasks.discard)
                    return
                if asyncio.get_running_loop().time() >= deadline:
                    self._trip_stream_guard("accepted order was not indexed by execution engine")
                    return
                await asyncio.sleep(0.01)
        except Exception as e:
            self._log.error(f"Unable to forward accepted order events: {type(e).__name__}")
            self._trip_stream_guard("accepted order event processing failed")

    def _freeze_pending_order_evidence(self) -> bool:
        """等待真实成交或持久回执时同步冻结后续提交。"""
        if self._account_refresh_pending:
            return True
        self._account_refresh_pending = True
        try:
            if self._edgepilot_account_freeze is None or self._edgepilot_account_freeze() is False:
                raise RuntimeError("account freeze unavailable")
            return True
        except Exception:
            self._trip_stream_guard("account freeze failed")
            return False

    async def _expire_unconfirmed_order_evidence(self) -> None:
        """定期记录未决状态；时间经过既不证明终态，也不能阻断迟到成交。"""
        while self._startup_reconciled and not self._startup_stream_changed and self._unconfirmed_order_evidence:
            await asyncio.sleep(_DYDX_UNCONFIRMED_ORDER_TIMEOUT_SECONDS)
            if self._startup_reconciled and not self._startup_stream_changed and self._unconfirmed_order_evidence:
                self._log.warning("dYdX order evidence remains unresolved")

    async def _finish_zero_fill_account(self, local_id, venue_id) -> None:
        """独立核对零成交订单后的账户；无法核实时持续冻结。"""
        try:
            while self._startup_reconciled and not self._startup_stream_changed and self._account_refresh_pending:
                order = self._cache.order(local_id)
                cursor = self.current_stream_cursor()
                account_task = self._account_refresh_task
                if (order is None or order.status != OrderStatus.CANCELED
                        or order.venue_order_id != venue_id or order.filled_qty.as_decimal() != 0
                        or cursor is None or self._pending_accepted_events or self._pending_native_fill_count
                        or getattr(self, "_unverified_order_candidate", False)
                        or self._account_position_updates or self._account_asset_updates or self._account_verified_fills
                        or (account_task is not None and not account_task.done())
                        or any((item := self._cache.order(other)) is None or not item.is_closed
                               for other in self._submitted_identities)
                        or self._edgepilot_order_terminal is None
                        or self._edgepilot_order_terminal(str(local_id), str(venue_id)) is not True):
                    await asyncio.sleep(0.1)
                    continue
                generation = self._account_refresh_generation
                lock = getattr(self, "_absent_account_lock", None)
                if lock is None:
                    lock = self._absent_account_lock = asyncio.Lock()
                async with lock:
                    if not self._account_refresh_pending:
                        return
                    try:
                        verified = await self._edgepilot_zero_fill_account(cursor, str(local_id), str(venue_id))
                    except Exception:
                        verified = "retry"
                    if (not self._startup_reconciled or self._startup_stream_changed):
                        return
                    if (verified is not True or self.current_stream_cursor() != cursor
                            or generation != self._account_refresh_generation or self._pending_accepted_events
                            or self._pending_native_fill_count or self._account_position_updates
                            or getattr(self, "_unverified_order_candidate", False)
                            or self._account_asset_updates or self._account_verified_fills
                            or any((item := self._cache.order(other)) is None or not item.is_closed
                                   for other in self._submitted_identities)):
                        await asyncio.sleep(1.0)
                        continue
                    # Host 仍冻结时先完成原生及本地身份清理，避免解冻后清理失败的抢单窗口。
                    for other, identity in list(self._submitted_identities.items()):
                        item = self._cache.order(other)
                        if (item is None or not item.is_closed or (item.venue_order_id is not None
                                and self._edgepilot_order_terminal(str(other), str(item.venue_order_id)) is not True)):
                            self._trip_stream_guard("zero-fill group terminal changed before cleanup")
                            return
                        self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(other)))
                        self._submitted_identities.pop(other, None)
                        self._order_contexts.pop(identity["encoded_client_id"], None)
                    if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                            or self._pending_accepted_events or self._pending_native_fill_count):
                        self._trip_stream_guard("private stream changed during zero-fill cleanup")
                        return
                    if self._edgepilot_account_thaw(cursor) is not True:
                        # 身份已清理，不能把失败当作可直接重试的未清理状态。
                        self._trip_stream_guard("zero-fill account thaw declined after cleanup")
                        return
                    if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                            or self._pending_accepted_events or self._pending_native_fill_count):
                        self._trip_stream_guard("private stream changed during zero-fill account thaw")
                        return
                    self._account_refresh_pending = False
                    self._unconfirmed_order_evidence = False
                    self._unverified_order_candidate = False
                    if self._unconfirmed_order_timeout_task is not None:
                        self._unconfirmed_order_timeout_task.cancel()
                        self._unconfirmed_order_timeout_task = None
                    return
            if self._startup_reconciled and not self._startup_stream_changed and not self._account_refresh_pending:
                # 同组其他订单完成账户核验时，本单仍须按 Host 终态记录回收身份。
                identity = self._submitted_identities.get(local_id)
                order = self._cache.order(local_id)
                if (identity is not None and order is not None and order.is_closed
                        and order.venue_order_id == venue_id and self._edgepilot_order_terminal is not None
                        and self._edgepilot_order_terminal(str(local_id), str(venue_id)) is True):
                    self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                    self._submitted_identities.pop(local_id, None)
                    self._order_contexts.pop(identity["encoded_client_id"], None)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self._log.error(f"dYdX zero-fill cleanup failed: {type(error).__name__}")
            self._trip_stream_guard("zero-fill account cleanup failed")

    async def _resolve_candidate_terminal(self, local_id) -> None:
        """真实撤单经 Host 证明及原生回放后，等待引擎、日志和账户各自完成。"""
        callback = self._edgepilot_candidate_terminal
        try:
            while self._startup_reconciled and not self._startup_stream_changed:
                candidate = self._demo_order_candidates.get(local_id)
                identity = self._submitted_identities.get(local_id)
                order = self._cache.order(local_id)
                if candidate is None or identity is None or order is None:
                    return
                details = identity.get("prepared_details")
                if (not isinstance(details, dict) or type(details.get("good_til_block")) is not int
                        or candidate["status"] != "CANCELED" or not candidate["explicit_zero_filled"]):
                    return
                cursor = self.current_stream_cursor()
                origin = candidate["cursor"]
                if (cursor is None or cursor[0] != origin[0] or cursor[1] < origin[1]
                        or self._observed_block_height <= details["good_til_block"]
                        or order.status != OrderStatus.SUBMITTED or order.venue_order_id is not None
                        or order.filled_qty.as_decimal() != 0 or len(self._submitted_identities) != 1
                        or len(self._demo_order_candidates) != 1 or not self._unverified_order_candidate
                        or self._pending_demo_candidates or self._demo_candidate_conflicts
                        or self._pending_accepted_events or self._pending_native_fill_count
                        or self._account_position_updates or self._account_asset_updates or self._account_verified_fills):
                    await asyncio.sleep(1.0)
                    continue
                if not self._freeze_pending_order_evidence():
                    return
                generation = self._account_refresh_generation
                async with self._absent_account_lock:
                    try:
                        verified = await callback(cursor, str(local_id), candidate["venue_order_id"], "prove")
                    except Exception:
                        verified = "retry"
                    if not self._startup_reconciled or self._startup_stream_changed:
                        return
                    if (verified == "no_row" and self.current_stream_cursor() == cursor
                            and generation == self._account_refresh_generation
                            and self._demo_order_candidates.get(local_id) is candidate
                            and self._submitted_identities.get(local_id) is identity
                            and len(self._demo_order_candidates) == 1 and len(self._submitted_identities) == 1
                            and order.status == OrderStatus.SUBMITTED and order.venue_order_id is None
                            and order.filled_qty.as_decimal() == 0
                            and not self._pending_demo_candidates and not self._demo_candidate_conflicts
                            and not self._pending_accepted_events and not self._pending_native_fill_count
                            and not self._account_position_updates and not self._account_asset_updates
                            and not self._account_verified_fills):
                        # 仅将 no_row 作为切换提示；新任务仍须独立完成三轮完整核验。
                        task = asyncio.create_task(self._resolve_candidate_expiry(local_id, allow_terminal_no_row=True))
                        tasks = self._candidate_expiry_tasks
                        tasks[local_id] = task
                        self._acceptance_tasks.add(task)
                        task.add_done_callback(self._acceptance_tasks.discard)
                        task.add_done_callback(lambda done: tasks.pop(local_id, None) if tasks.get(local_id) is done else None)
                        return
                    if (verified is not True or self.current_stream_cursor() != cursor
                            or generation != self._account_refresh_generation
                            or self._demo_order_candidates.get(local_id) is not candidate
                            or self._submitted_identities.get(local_id) is not identity
                            or self._pending_demo_candidates or self._demo_candidate_conflicts
                            or self._pending_accepted_events or self._pending_native_fill_count
                            or self._account_position_updates or self._account_asset_updates or self._account_verified_fills
                            or order.status != OrderStatus.SUBMITTED or order.venue_order_id is not None):
                        await asyncio.sleep(1.0)
                        continue
                    # 证明绑定确切的私流游标；回放只交付原有真实状态，不制造成交。
                    self._candidate_terminal_proofs[local_id] = {"candidate": candidate, "cursor": cursor,
                                                                  "generation": generation}
                    try:
                        await self._ws_client.confirm_demo_order_candidate(
                            nautilus_pyo3.ClientOrderId(str(local_id)),
                            nautilus_pyo3.VenueOrderId(candidate["venue_order_id"]),
                            self._wallet_address, self._subaccount, *cursor, *origin,
                        )
                    except Exception:
                        self._trip_stream_guard("candidate replay failed or became uncertain")
                        return
                    # native 的成功只代表回调已排队，必须等待真实引擎和 Host 日志。
                    while self._startup_reconciled and not self._startup_stream_changed:
                        if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                                or self._demo_order_candidates.get(local_id) is not candidate
                                or self._pending_demo_candidates or self._demo_candidate_conflicts
                                or self._pending_native_fill_count or self._account_position_updates
                                or self._account_asset_updates or self._account_verified_fills):
                            self._trip_stream_guard("candidate changed after replay")
                            return
                        if (order.status == OrderStatus.CANCELED and str(order.venue_order_id) == candidate["venue_order_id"]
                                and order.filled_qty.as_decimal() == 0 and not self._pending_accepted_events):
                            break
                        await asyncio.sleep(0.1)
                    else:
                        return
                    while self._startup_reconciled and not self._startup_stream_changed:
                        try:
                            verified = await callback(cursor, str(local_id), candidate["venue_order_id"], "account")
                        except Exception:
                            verified = "retry"
                        if (not self._startup_reconciled or self._startup_stream_changed):
                            return
                        if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                                or self._demo_order_candidates.get(local_id) is not candidate
                                or self._pending_accepted_events or self._pending_native_fill_count
                                or self._pending_demo_candidates or self._demo_candidate_conflicts
                                or self._account_position_updates or self._account_asset_updates or self._account_verified_fills):
                            self._trip_stream_guard("candidate changed during account verification")
                            return
                        if verified is True:
                            break
                        await asyncio.sleep(1.0)
                    else:
                        return
                    self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                    self._submitted_identities.pop(local_id, None)
                    self._order_contexts.pop(identity["encoded_client_id"], None)
                    if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                            or self._pending_accepted_events or self._pending_native_fill_count):
                        self._trip_stream_guard("candidate stream changed during terminal cleanup")
                        return
                    if self._edgepilot_account_thaw(cursor) is not True:
                        self._trip_stream_guard("candidate terminal account thaw declined")
                        return
                    if self.current_stream_cursor() != cursor or generation != self._account_refresh_generation:
                        self._trip_stream_guard("candidate changed during terminal thaw")
                        return
                    self._candidate_terminal_proofs.pop(local_id, None)
                    self._demo_order_candidates.pop(local_id, None)
                    self._unverified_order_candidate = False
                    self._unconfirmed_order_evidence = False
                    self._account_refresh_pending = False
                    self._account_refresh_height = 0
                    if self._unconfirmed_order_timeout_task is not None:
                        self._unconfirmed_order_timeout_task.cancel()
                        self._unconfirmed_order_timeout_task = None
                    return
        except asyncio.CancelledError:
            # 取消时 native 命令可能已提交，保留冻结并走中断恢复。
            if local_id in self._candidate_terminal_proofs:
                self._trip_stream_guard("candidate replay task cancelled")
            raise
        except Exception as error:
            self._log.error(f"dYdX candidate terminal cleanup failed: {type(error).__name__}")
            self._trip_stream_guard("candidate terminal account cleanup failed")

    async def _resolve_candidate_expiry(self, local_id, *, allow_terminal_no_row: bool = False) -> None:
        """在 Host 完成有限可见延迟核验后，记录本地推断而非交易所撤单。"""
        callback = self._edgepilot_candidate_expiry
        rejected = False
        try:
            while self._startup_reconciled and not self._startup_stream_changed:
                candidate = self._demo_order_candidates.get(local_id)
                identity = self._submitted_identities.get(local_id)
                order = self._cache.order(local_id)
                if candidate is None or identity is None or order is None:
                    return
                details = identity.get("prepared_details")
                if not isinstance(details, dict) or type(details.get("good_til_block")) is not int:
                    return
                if (candidate["status"] == "CANCELED" and candidate["explicit_zero_filled"]
                        and not allow_terminal_no_row and not rejected):
                    return  # 可原样转发的真实终态不得被本地推断覆盖。
                if candidate["total_filled_present"] and not candidate["explicit_zero_filled"]:
                    return  # 原始成交量非零或非法，不能推断零成交。
                if order.venue_order_id is not None or order.filled_qty.as_decimal() != 0:
                    return
                if order.status not in ({OrderStatus.SUBMITTED, OrderStatus.REJECTED} if rejected
                                        else {OrderStatus.INITIALIZED, OrderStatus.SUBMITTED}):
                    return
                cursor = self.current_stream_cursor()
                origin = candidate["cursor"]
                if (cursor is None or cursor[0] != origin[0] or cursor[1] < origin[1]
                        or self._observed_block_height <= details["good_til_block"]
                        or not self._unverified_order_candidate
                        or len(self._submitted_identities) != 1 or len(self._demo_order_candidates) != 1
                        or self._pending_demo_candidates or self._demo_candidate_conflicts
                        or self._pending_accepted_events or self._pending_native_fill_count
                        or self._account_position_updates or self._account_asset_updates
                        or self._account_verified_fills):
                    await asyncio.sleep(1.0)
                    continue
                if not self._freeze_pending_order_evidence():
                    return
                self._unconfirmed_order_evidence = True
                generation = self._account_refresh_generation
                if (rejected and order.status != OrderStatus.REJECTED) or (not rejected and order.status != OrderStatus.SUBMITTED):
                    await asyncio.sleep(0.1)
                    continue
                async with self._absent_account_lock:
                    # 证明期间只接受同一连接及同一候选；任何新事件使本轮证明失效。
                    try:
                        verified = await callback(cursor, str(local_id), candidate["venue_order_id"],
                                                  "account" if rejected else "prove")
                    except Exception:
                        verified = "retry"
                    if (not self._startup_reconciled or self._startup_stream_changed):
                        return
                    if (verified == "order_row_appeared" and allow_terminal_no_row and not rejected
                            and candidate["status"] == "CANCELED" and candidate["explicit_zero_filled"]
                            and self.current_stream_cursor() == cursor and generation == self._account_refresh_generation
                            and self._demo_order_candidates.get(local_id) is candidate
                            and self._submitted_identities.get(local_id) is identity
                            and len(self._submitted_identities) == 1 and len(self._demo_order_candidates) == 1
                            and self._unverified_order_candidate and not self._pending_demo_candidates
                            and not self._demo_candidate_conflicts and not self._pending_accepted_events
                            and not self._pending_native_fill_count and not self._account_position_updates
                            and not self._account_asset_updates and not self._account_verified_fills
                            and order.status == OrderStatus.SUBMITTED and order.venue_order_id is None
                            and order.filled_qty.as_decimal() == 0):
                        # 真实订单行出现后重新走独立终态证明，不能把它当成本地无行结论。
                        task = asyncio.create_task(self._resolve_candidate_terminal(local_id))
                        tasks = self._candidate_expiry_tasks
                        tasks[local_id] = task
                        self._acceptance_tasks.add(task)
                        task.add_done_callback(self._acceptance_tasks.discard)
                        task.add_done_callback(lambda done: tasks.pop(local_id, None) if tasks.get(local_id) is done else None)
                        return
                    if (verified is not True or self.current_stream_cursor() != cursor
                            or generation != self._account_refresh_generation
                            or self._demo_order_candidates.get(local_id) is not candidate
                            or self._submitted_identities.get(local_id) is not identity
                            or len(self._submitted_identities) != 1 or len(self._demo_order_candidates) != 1
                            or not self._unverified_order_candidate
                            or self._pending_demo_candidates or self._demo_candidate_conflicts
                            or self._pending_accepted_events or self._pending_native_fill_count
                            or self._account_position_updates or self._account_asset_updates
                            or self._account_verified_fills or order.venue_order_id is not None
                            or order.filled_qty.as_decimal() != 0):
                        await asyncio.sleep(1.0)
                        continue
                    if not rejected:
                        if order.status != OrderStatus.SUBMITTED:
                            return
                        self.generate_order_rejected(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                                                     client_order_id=local_id,
                                                     reason="client_inferred_gtb_expired_no_fills",
                                                     ts_event=self._clock.timestamp_ns())
                        rejected = True
                        continue
                    if order.status != OrderStatus.REJECTED:
                        continue
                    refresh = self._account_refresh_task
                    if refresh is not None and not refresh.done():
                        refresh.cancel()
                        await asyncio.gather(refresh, return_exceptions=True)
                        if self._account_refresh_task is refresh:
                            self._account_refresh_task = None
                        if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                                or self._demo_order_candidates.get(local_id) is not candidate):
                            continue
                    # native 清理在 Host 解冻前完成；候选保留供 Host 最后复核。
                    self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                    self._submitted_identities.pop(local_id, None)
                    self._order_contexts.pop(identity["encoded_client_id"], None)
                    if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                            or self._pending_accepted_events or self._pending_native_fill_count
                            or self._pending_demo_candidates or self._demo_candidate_conflicts
                            or self._account_position_updates or self._account_asset_updates or self._account_verified_fills):
                        self._trip_stream_guard("candidate stream changed during cleanup")
                        return
                    if self._edgepilot_account_thaw(cursor) is not True:
                        self._trip_stream_guard("candidate account thaw declined after cleanup")
                        return
                    if self.current_stream_cursor() != cursor or generation != self._account_refresh_generation:
                        self._trip_stream_guard("candidate stream changed during account thaw")
                        return
                    self._demo_order_candidates.pop(local_id, None)
                    self._unverified_order_candidate = False
                    self._unconfirmed_order_evidence = False
                    self._account_refresh_pending = False
                    self._account_refresh_height = 0
                    if self._unconfirmed_order_timeout_task is not None:
                        self._unconfirmed_order_timeout_task.cancel()
                        self._unconfirmed_order_timeout_task = None
                    return
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self._log.error(f"dYdX candidate expiry cleanup failed: {type(error).__name__}")
            self._trip_stream_guard("candidate expiry account cleanup failed")

    async def _resolve_absent_ioc(self, local_id) -> None:
        """从已持久预构订单主动检查缺席；未找到使用产品的本地 not_found 语义。"""
        callback = getattr(self, "_edgepilot_absent_ioc_account", None)
        if callback is None:
            return
        rejected = False
        absence_armed = False
        try:
            while self._startup_reconciled and not self._startup_stream_changed:
                identity = self._submitted_identities.get(local_id)
                order = self._cache.order(local_id)
                if identity is None or order is None:
                    return
                details = identity.get("prepared_details")
                if not isinstance(details, dict) or type(details.get("good_til_block")) is not int:
                    return
                if order.venue_order_id is not None or order.filled_qty.as_decimal() != 0:
                    return  # 已有可归属的交易所事件，交由正常订单队列处理。
                if not rejected and order.status not in {OrderStatus.INITIALIZED, OrderStatus.SUBMITTED}:
                    return
                if rejected and order.status not in {OrderStatus.SUBMITTED, OrderStatus.REJECTED}:
                    return
                if rejected and order.status == OrderStatus.REJECTED and not self._account_refresh_pending:
                    # 同组另一任务已完成账户核验与解冻，仅回收本单身份。
                    self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                    self._submitted_identities.pop(local_id, None)
                    self._order_contexts.pop(identity["encoded_client_id"], None)
                    return
                cursor = self.current_stream_cursor()
                if (cursor is None or self._observed_block_height <= details["good_til_block"]
                        or self._pending_accepted_events or self._pending_native_fill_count
                        or getattr(self, "_unverified_order_candidate", False)):
                    await asyncio.sleep(1.0)
                    continue
                if not self._freeze_pending_order_evidence():
                    return
                # 其他账户刷新也必须等待同账户的全部未决订单闭合。
                self._unconfirmed_order_evidence = True
                if not absence_armed:
                    # 使已经排队的账户快照失效，防止其跨越新发现的待决订单。
                    self._account_refresh_generation += 1
                    absence_armed = True
                generation = self._account_refresh_generation
                if not rejected and order.status != OrderStatus.SUBMITTED:
                    await asyncio.sleep(0.1)
                    continue
                if rejected and order.status != OrderStatus.REJECTED:
                    await asyncio.sleep(0.1)
                    continue
                if rejected:
                    # 并发缺席单逐个确认后，账户组仅能由一个任务执行最终核验与解冻。
                    lock = getattr(self, "_absent_account_lock", None)
                    if lock is None:
                        lock = self._absent_account_lock = asyncio.Lock()
                    async with lock:
                        if not self._account_refresh_pending:
                            self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                            self._submitted_identities.pop(local_id, None)
                            self._order_contexts.pop(identity["encoded_client_id"], None)
                            return
                        if any((item := self._cache.order(other)) is None or not item.is_closed
                               for other in self._submitted_identities):
                            await asyncio.sleep(0.1)
                            continue
                        evidence_present = bool(self._account_position_updates or self._account_asset_updates
                                                or self._account_verified_fills)
                        if (evidence_present and (self._observed_block_height <= self._account_refresh_event_height
                                or self._observed_block_time_ns <= self._account_refresh_event_ns
                                or self._observed_block_height < self._account_refresh_height)):
                            await asyncio.sleep(0.1)
                            continue
                        account_task = self._account_refresh_task
                        if account_task is not None and not account_task.done():
                            # 账户组负责合并真实证据；停止旧刷新但保留队列，失败仍维持冻结。
                            account_task.cancel()
                            await asyncio.gather(account_task, return_exceptions=True)
                            if self._account_refresh_task is account_task:
                                self._account_refresh_task = None
                            if generation != self._account_refresh_generation or self.current_stream_cursor() != cursor:
                                continue
                        evidence = {"minimum_height": self._observed_block_height,
                                    "position_updates": list(self._account_position_updates.values()),
                                    "asset_updates": list(self._account_asset_updates.values()),
                                    "verified_fills": list(self._account_verified_fills.values())}
                        try:
                            if evidence_present:
                                verified = await callback(cursor, str(local_id), "account", evidence)
                            else:
                                verified = await callback(cursor, str(local_id), "account")
                        except Exception:
                            verified = "retry"
                        if not self._startup_reconciled or self._startup_stream_changed:
                            return
                        if (verified is not True or self.current_stream_cursor() != cursor
                                or generation != self._account_refresh_generation or self._pending_accepted_events
                                or self._pending_native_fill_count
                                or getattr(self, "_unverified_order_candidate", False)
                                or self._submitted_identities.get(local_id) is not identity
                                or any((item := self._cache.order(other)) is None or not item.is_closed
                                       for other in self._submitted_identities)):
                            await asyncio.sleep(1.0)
                            continue
                        # 账户仍冻结时清理身份，成功后才能向 Host 请求解冻。
                        for other, other_identity in list(self._submitted_identities.items()):
                            item = self._cache.order(other)
                            if (item is None or not item.is_closed or (item.venue_order_id is not None
                                    and self._edgepilot_order_terminal(str(other), str(item.venue_order_id)) is not True)):
                                self._trip_stream_guard("absent-order group terminal changed before cleanup")
                                return
                            self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(other)))
                            self._submitted_identities.pop(other, None)
                            self._order_contexts.pop(other_identity["encoded_client_id"], None)
                        if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                                or self._pending_accepted_events or self._pending_native_fill_count):
                            self._trip_stream_guard("private stream changed during absent-order cleanup")
                            return
                        if self._edgepilot_account_thaw(cursor) is not True:
                            self._trip_stream_guard("absent-order account thaw declined after cleanup")
                            return
                        if (self.current_stream_cursor() != cursor or generation != self._account_refresh_generation
                                or self._pending_accepted_events or self._pending_native_fill_count):
                            self._trip_stream_guard("private stream changed during absent-order account thaw")
                            return
                        self._account_refresh_pending = False
                        self._unconfirmed_order_evidence = False
                        self._unverified_order_candidate = False
                        self._account_refresh_height = 0
                        self._account_position_updates.clear()
                        self._account_asset_updates.clear()
                        self._account_verified_fills.clear()
                        if self._unconfirmed_order_timeout_task is not None:
                            self._unconfirmed_order_timeout_task.cancel()
                            self._unconfirmed_order_timeout_task = None
                        return
                try:
                    # Host 的 prove 阶段执行完整分页和三轮可见延迟采样。
                    evidence_present = bool(self._account_position_updates or self._account_asset_updates
                                            or self._account_verified_fills)
                    if evidence_present:
                        if (self._observed_block_height <= self._account_refresh_event_height
                                or self._observed_block_time_ns <= self._account_refresh_event_ns
                                or self._observed_block_height < self._account_refresh_height):
                            await asyncio.sleep(0.1)
                            continue
                        evidence = {"minimum_height": self._observed_block_height,
                                    "position_updates": list(self._account_position_updates.values()),
                                    "asset_updates": list(self._account_asset_updates.values()),
                                    "verified_fills": list(self._account_verified_fills.values())}
                        verified = await callback(cursor, str(local_id), "prove", evidence)
                    else:
                        verified = await callback(cursor, str(local_id), "prove")
                except Exception:
                    verified = "retry"
                if not self._startup_reconciled or self._startup_stream_changed:
                    return
                if (verified is not True or self.current_stream_cursor() != cursor
                        or generation != self._account_refresh_generation or self._pending_accepted_events
                        or self._pending_native_fill_count
                        or getattr(self, "_unverified_order_candidate", False)
                        or self._submitted_identities.get(local_id) is not identity
                        or order.venue_order_id is not None or order.filled_qty.as_decimal() != 0):
                    await asyncio.sleep(1.0)
                    continue
                if order.status != OrderStatus.SUBMITTED:
                    return
                # 表示产品对账未找到，不声称交易所拒单或撤单，也不产生虚假成交。
                self.generate_order_rejected(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                                             client_order_id=local_id, reason="not_found_at_venue",
                                             ts_event=self._clock.timestamp_ns())
                rejected = True
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self._log.error(f"dYdX absent-order cleanup failed: {type(error).__name__}")
            self._trip_stream_guard("absent-order account cleanup failed")

    async def _cleanup_confirmed_terminal(self, local_id: object, venue_id: object) -> None:
        """等待 Host 证明终态及成交已落库，避免纯撤单无限占用身份表。"""
        deadline = asyncio.get_running_loop().time() + 90.0
        try:
            while self._startup_reconciled and not self._startup_stream_changed:
                identity = self._submitted_identities.get(local_id)
                if identity is None:
                    return
                if asyncio.get_running_loop().time() >= deadline:
                    self._log.warning("dYdX terminal order identity remains unresolved")
                    return
                order = self._cache.order(local_id)
                cursor = self.current_stream_cursor()
                if (order is None or not order.is_closed or order.venue_order_id != venue_id
                        or local_id in self._pending_accepted_events or cursor is None):
                    await asyncio.sleep(0.1)
                    continue
                # 给同帧回调与 journal 留出处理窗口；发生任何新私流事件则重验。
                await asyncio.sleep(0.1)
                if (local_id in self._pending_accepted_events or self.current_stream_cursor() != cursor
                        or local_id not in self._submitted_identities):
                    continue
                if self._edgepilot_order_terminal(str(local_id), str(venue_id)) is not True:
                    continue
                if (local_id in self._pending_accepted_events or self.current_stream_cursor() != cursor):
                    continue
                self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                self._submitted_identities.pop(local_id, None)
                self._order_contexts.pop(identity["encoded_client_id"], None)
                return
        except Exception as error:
            self._log.error(f"dYdX terminal identity cleanup failed: {type(error).__name__}")
            self._trip_stream_guard("terminal order identity cleanup failed")

    def _handle_account_change(self, msg: dict) -> None:
        fields = ("positions", "assets", "transfers", "rewards", "unknown")
        if (any(type(msg.get(field)) is not bool for field in fields)
                or msg["transfers"] or msg["rewards"] or msg["unknown"]
                or not (msg["positions"] or msg["assets"])):
            self._trip_stream_guard("unverified subaccount state change")
            return
        positions, assets = msg.get("position_updates"), msg.get("asset_updates")
        if (not isinstance(positions, list) or not isinstance(assets, list)
                or bool(positions) != msg["positions"] or bool(assets) != msg["assets"]):
            self._trip_stream_guard("subaccount absolute updates unavailable")
            return
        self._queue_account_evidence(positions, assets, msg.get("verified_fills"), msg.get("block_height"))

    def _queue_account_evidence(self, positions, assets, fills, block_height) -> None:
        """累积同帧已解析变化；未经账户/字段验证的数据不能解除冻结。"""
        if (not isinstance(positions, list) or not isinstance(assets, list) or not isinstance(fills, list)
                or not (positions or assets or fills)
                or len(positions) + len(assets) + len(fills) > 1024
                or (block_height is not None and (type(block_height) is not int or block_height <= 0))):
            self._trip_stream_guard("subaccount evidence invalid")
            return
        for items, keys in ((positions, ("market", "side", "status", "size")),
                            (assets, ("asset_id", "symbol", "side", "size"))):
            for item in items:
                if (not isinstance(item, dict) or item.get("address") != self._wallet_address
                        or type(item.get("subaccount_number")) is not int
                        or item["subaccount_number"] != self._subaccount
                        or any(not isinstance(item.get(key), str) or not item[key] for key in keys)):
                    self._trip_stream_guard("subaccount update identity invalid")
                    return
        for item in fills:
            if (not isinstance(item, dict) or any(not isinstance(item.get(key), str) or not item[key]
                                                  for key in ("trade_id", "venue_order_id"))
                    or type(item.get("created_at_height")) is not int or item["created_at_height"] <= 0):
                self._trip_stream_guard("verified fill evidence invalid")
                return
        if (not self._startup_reconciled or not getattr(self, "_edgepilot_baseline_committed", False)
                or self._startup_stream_changed or getattr(self, "_edgepilot_account_change", None) is None
                or getattr(self, "_edgepilot_account_freeze", None) is None
                or getattr(self, "_edgepilot_account_thaw", None) is None):
            self._trip_stream_guard("subaccount state changed without snapshot coordinator")
            return
        # 先同步阻止新订单，但继续消费本帧 Accepted/Fill 与 fence。
        if not self._account_refresh_pending:
            self._account_refresh_pending = True
            try:
                # Host 同步锁住 gateway，防止刷新排队期间继续预留或出队。
                if self._edgepilot_account_freeze() is False:
                    raise RuntimeError("account freeze was declined")
            except Exception:
                self._trip_stream_guard("account freeze failed")
                return
        self._account_refresh_generation += 1
        # 对账水位是事件后独立收到的新链头，不把旧块高冒充变化发生高度。
        self._account_refresh_event_height = self._observed_block_height
        self._account_refresh_event_ns = self._clock.timestamp_ns()
        self._account_refresh_height = max(self._account_refresh_height, block_height or 0,
                                           *(item["created_at_height"] for item in fills))
        for item in positions:
            self._account_position_updates[item["market"]] = dict(item)
        for item in assets:
            self._account_asset_updates[item["asset_id"]] = dict(item)
        for item in fills:
            previous = self._account_verified_fills.get(item["trade_id"])
            if previous is not None and previous != item:
                self._trip_stream_guard("verified fill evidence conflicts")
                return
            self._account_verified_fills[item["trade_id"]] = dict(item)
        if (len(self._account_position_updates) + len(self._account_asset_updates)
                + len(self._account_verified_fills) > 1024):
            self._trip_stream_guard("subaccount evidence capacity exceeded")
            return
        if self._account_refresh_task is None or self._account_refresh_task.done():
            self._account_refresh_task = asyncio.create_task(self._refresh_account_after_change())

    async def _refresh_account_after_change(self) -> None:
        """等待引擎入账后交给 Host 核验快照；任何不确定性保持禁止下单。"""
        # 成交落库及 Indexer 刷新可能跨多个区块，保持冻结并给完整刷新有界时间。
        deadline = asyncio.get_running_loop().time() + _DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS
        expected_epoch = self._flat_baseline_cursor[0] if self._flat_baseline_cursor else None
        # 超时时记录最后一个等待条件（固定分类），用于定位未收敛原因。
        waiting = "start"
        try:
            while True:
                if not self._startup_reconciled or self._startup_stream_changed:
                    return
                if asyncio.get_running_loop().time() >= deadline:
                    if (self._pending_accepted_events or self._unconfirmed_order_evidence
                            or getattr(self, "_unverified_order_candidate", False)):
                        # 仍有订单证据待确认时继续冻结并等待，不因超时丢弃后续真实成交。
                        deadline = asyncio.get_running_loop().time() + _DYDX_ACCOUNT_REFRESH_TIMEOUT_SECONDS
                    else:
                        self._log.error(f"dYdX account refresh timed out waiting for {waiting}")
                        raise TimeoutError("account refresh did not settle")
                cursor = self.current_stream_cursor()
                if cursor is None or self._pending_accepted_events or self._pending_native_fill_count:
                    waiting = "stream_events"
                    await asyncio.sleep(0.01)
                    continue
                if getattr(self, "_unverified_order_candidate", False):
                    # 无法归属的候选不能被其他订单的账户刷新顺便清除。
                    waiting = "unverified_candidate"
                    await asyncio.sleep(0.05)
                    continue
                if cursor[0] != expected_epoch:
                    raise RuntimeError("private stream epoch changed")
                if (getattr(self, "_unconfirmed_order_evidence", False)
                        and any((order := self._cache.order(local_id)) is None or not order.is_closed
                                for local_id in self._submitted_identities)):
                    # 临时撤单尚未成为可核验终态，其他账户变化不能提前解冻它。
                    waiting = "unconfirmed_order_terminal"
                    await asyncio.sleep(0.05)
                    continue
                if (not (self._account_position_updates or self._account_asset_updates or self._account_verified_fills)
                        or self._observed_block_height <= self._account_refresh_event_height
                        or self._observed_block_time_ns <= self._account_refresh_event_ns
                        or self._observed_block_height < self._account_refresh_height):
                    waiting = "evidence_or_block_height"
                    await asyncio.sleep(0.05)
                    continue
                generation = self._account_refresh_generation
                evidence = {"minimum_height": self._observed_block_height,
                            "position_updates": list(self._account_position_updates.values()),
                            "asset_updates": list(self._account_asset_updates.values()),
                            "verified_fills": list(self._account_verified_fills.values())}
                remaining = deadline - asyncio.get_running_loop().time()
                verified = await asyncio.wait_for(self._edgepilot_account_change(cursor, evidence), timeout=remaining)
                if (generation != self._account_refresh_generation or self._pending_accepted_events
                        or self._pending_native_fill_count
                        or self.current_stream_cursor() != cursor):
                    # 新一轮变化与快照并发时重读，不使用已过期的确认。
                    continue
                if verified == "retry":
                    waiting = "host_verification_retry"
                    # 成交日志或 Indexer 高度可能稍晚到达；总期限仍由外层统一约束。
                    await asyncio.sleep(min(0.1, max(0.0, deadline - asyncio.get_running_loop().time())))
                    continue
                if verified is not True:
                    raise RuntimeError("account snapshot or journal was not verified")
                terminal_check = getattr(self, "_edgepilot_order_terminal", None)
                closed_orders = [(local_id, identity, order) for local_id, identity in self._submitted_identities.items()
                                 if (order := self._cache.order(local_id)) is not None and order.is_closed]
                if any(terminal_check is None or order.venue_order_id is None
                       or terminal_check(str(local_id), str(order.venue_order_id)) is not True
                       for local_id, _, order in closed_orders):
                    # 完全成交即使没有后续 FILLED 报告，也要等 Host 的终态及成交日志确认。
                    waiting = "host_order_terminal"
                    await asyncio.sleep(0.1)
                    continue
                for local_id, identity, _ in closed_orders:
                    # 终态和成交日志均已确认，才释放原生绑定。
                    self._ws_client.remove_order_identity(nautilus_pyo3.ClientOrderId(str(local_id)))
                    self._submitted_identities.pop(local_id)
                    self._order_contexts.pop(identity["encoded_client_id"], None)
                if self.current_stream_cursor() != cursor:
                    continue
                # Host 在同账户 gate 内再次核验后释放；适配器随后还要同步复核。
                if self._edgepilot_account_thaw(cursor) is not True:
                    raise RuntimeError("account thaw was declined")
                if (self.current_stream_cursor() != cursor or self._pending_accepted_events
                        or self._pending_native_fill_count
                        or generation != self._account_refresh_generation):
                    raise RuntimeError("private stream changed during account thaw")
                self._account_refresh_pending = False
                self._unconfirmed_order_evidence = False
                self._unverified_order_candidate = False
                timeout_task = self._unconfirmed_order_timeout_task
                if timeout_task is not None:
                    timeout_task.cancel()
                    self._unconfirmed_order_timeout_task = None
                self._account_refresh_height = 0
                self._account_position_updates.clear()
                self._account_asset_updates.clear()
                self._account_verified_fills.clear()
                return
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self._log.error(f"dYdX account refresh failed: {type(error).__name__}")
            self._trip_stream_guard("subaccount snapshot or journal verification failed")

    def _handle_dict_message(self, msg: dict) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return self._legacy_handle_dict_message(msg)
        msg_type = msg.get("type")
        if msg_type == "block_height":
            self._handle_block_height(msg)
        elif msg_type == "private_stream_error":
            # 原生解析失败意味着订单和成交可能丢失，锁存不健康直到重新完成安全恢复。
            # 原因是原生固定分类（含源码位置），仅保留安全字符用于定位。
            reason = msg.get("reason")
            safe = "".join(ch for ch in reason if ch.isalnum() or ch in "_@:")[:64] if isinstance(reason, str) else ""
            self._trip_stream_guard(f"private stream processing failed ({safe or 'unknown'})")
        elif msg_type == "pending_order_evidence":
            # BEST_EFFORT_CANCELED 不是终态；冻结提交但继续消费该订单的真实成交。
            if not self._startup_reconciled or self._startup_stream_changed:
                self._trip_stream_guard("unconfirmed order during startup")
            else:
                self._unconfirmed_order_evidence = True
                # 已发起的账户快照不得越过这次新的订单状态变化。
                self._account_refresh_generation += 1
                if self._freeze_pending_order_evidence() and self._unconfirmed_order_timeout_task is None:
                    task = asyncio.create_task(self._expire_unconfirmed_order_evidence())
                    self._unconfirmed_order_timeout_task = task
                    self._acceptance_tasks.add(task)
                    task.add_done_callback(self._acceptance_tasks.discard)
        elif msg_type == "pending_fill_count":
            # 原生 fence 只证明消息已交付，不能越过仍在原生缓冲区的成交。
            count = msg.get("count")
            if type(count) is not int or not 0 <= count <= 256:
                self._trip_stream_guard("invalid pending fill count")
            elif not self._startup_reconciled or self._startup_stream_changed:
                self._trip_stream_guard("pending fill during startup")
            else:
                self._pending_native_fill_count = count
                self._account_refresh_generation += 1
                if count:
                    self._freeze_pending_order_evidence()
        elif msg_type == "demo_order_candidate":
            # 原生只发送符合预构字段的候选；本消息不绑定 UUID，也不是最终订单状态。
            if not self._startup_reconciled or self._startup_stream_changed:
                return
            local, venue = msg.get("client_order_id"), msg.get("venue_order_id")
            status, explicit_zero = msg.get("status"), msg.get("explicit_zero_filled")
            total_filled_present = msg.get("total_filled_present")
            observed_json = msg.get("observed_fields_json")
            matches = [key for key in self._submitted_identities if str(key) == local]
            try:
                if (len(matches) != 1 or not isinstance(venue, str) or str(uuid.UUID(venue)) != venue
                        or status not in {"BEST_EFFORT_OPENED", "BEST_EFFORT_CANCELED", "CANCELED"}
                        or type(explicit_zero) is not bool or type(total_filled_present) is not bool
                        or (explicit_zero and not total_filled_present) or not isinstance(observed_json, str)
                        or not 0 < len(observed_json.encode("utf-8")) <= 16_384):
                    raise ValueError("invalid candidate identity")
                local_id = matches[0]
                if local_id in self._demo_candidate_conflicts:
                    return
                previous = self._pending_demo_candidates.get(local_id)
                confirmed = self._demo_order_candidates.get(local_id)
                if ((previous is not None and previous != venue)
                        or (confirmed is not None and confirmed["venue_order_id"] != venue)):
                    # 同生命周期出现不同 UUID，不认领任何一个，继续冻结等待独立核验。
                    self._pending_demo_candidates.pop(local_id, None)
                    self._pending_demo_candidate_metadata.pop(local_id, None)
                    self._demo_order_candidates.pop(local_id, None)
                    self._demo_candidate_conflicts.add(local_id)
                else:
                    self._pending_demo_candidates[local_id] = venue
                    self._pending_demo_candidate_metadata[local_id] = {
                        "status": status, "explicit_zero_filled": explicit_zero,
                        "total_filled_present": total_filled_present,
                        # 仅摘要原生已解析的原始字段，不含签名或私钥。
                        "observed_fields_sha256": hashlib.sha256(observed_json.encode("utf-8")).hexdigest(),
                    }
                self._unverified_order_candidate = True
                self._account_refresh_generation += 1
                self._freeze_pending_order_evidence()
            except (ValueError, TypeError, AttributeError):
                self._trip_stream_guard("invalid unbound order candidate")
        elif msg_type == "subaccount_state_changed":
            self._handle_account_change(msg)
        elif msg_type == "verified_fill_evidence":
            self._queue_account_evidence([], [], msg.get("verified_fills"), None)
        elif msg_type == "subaccount_stream_fence":
            # 原生在同帧其他回调之后发出此水位；不等同于交易事件已写入日志库。
            epoch, sequence = msg.get("epoch"), msg.get("sequence")
            # 网络层首条连接的代次为 0；仅拒绝负值和非整数。
            if type(epoch) is not int or type(sequence) is not int or epoch < 0 or sequence < 0:
                self._trip_stream_guard("invalid private stream delivery fence")
            else:
                self._delivered_stream_cursor = (epoch, sequence)
                # fence 在同一私流帧全部回调之后到达，只记录当前连接候选，不进行身份绑定。
                pending = getattr(self, "_pending_demo_candidates", {})
                if pending:
                    if self.current_stream_cursor() == (epoch, sequence):
                        for local_id, venue in pending.items():
                            metadata = self._pending_demo_candidate_metadata.get(local_id)
                            if metadata is None:
                                self._trip_stream_guard("candidate status unavailable")
                                return
                            self._demo_order_candidates[local_id] = {
                                "venue_order_id": venue, "cursor": (epoch, sequence),
                                **metadata,
                            }
                            self._schedule_candidate_resolution(local_id)
                    # 同帧 fence 无法核实也不能延后绑定到另一帧。
                    pending.clear()
                    self._pending_demo_candidate_metadata.clear()
        elif msg_type == "subaccounts_channel_data":
            pass  # Handled by Rust WS handler, parsed into typed reports

    def _schedule_candidate_resolution(self, local_id) -> None:
        """候选状态变化时切换对应证明，已推断单仍需 Host 持久标记约束。"""
        candidate = self._demo_order_candidates.get(local_id)
        if candidate is None or local_id in self._candidate_expiry_tasks:
            return
        terminal = candidate["status"] == "CANCELED" and candidate["explicit_zero_filled"]
        callback = self._edgepilot_candidate_terminal if terminal else self._edgepilot_candidate_expiry
        if callback is None:
            return
        tasks = self._candidate_expiry_tasks
        task = asyncio.create_task(self._resolve_candidate_terminal(local_id) if terminal
                                   else self._resolve_candidate_expiry(local_id))
        tasks[local_id] = task
        self._acceptance_tasks.add(task)
        task.add_done_callback(self._acceptance_tasks.discard)

        def finished(done):
            if tasks.get(local_id) is not done:
                return
            tasks.pop(local_id, None)
            current = self._demo_order_candidates.get(local_id)
            if (current is not None and self._startup_reconciled and not self._startup_stream_changed
                    and (current["status"] == "CANCELED" and current["explicit_zero_filled"]) != terminal):
                self._schedule_candidate_resolution(local_id)

        task.add_done_callback(finished)

    def _handle_block_height(self, msg: dict) -> None:
        height = msg.get("height")
        time_str = msg.get("time")

        if height is not None and self._order_submitter is not None:
            try:
                self._order_submitter.record_block(height, time_str)
                # 重复或倒退高度不能刷新新鲜度，避免旧高度长期被误认为最新。
                if height > self._observed_block_height:
                    self._observed_block_height = height
                    self._observed_block_time_ns = self._clock.timestamp_ns()
            except Exception as e:
                self._log.warning(f"Failed to record block height: {e}")

    def _handle_account_state(self, msg: nautilus_pyo3.AccountState) -> None:
        account_state = AccountState.from_dict(msg.to_dict())
        self.generate_account_state(
            balances=account_state.balances,
            margins=account_state.margins,
            reported=account_state.is_reported,
            ts_event=account_state.ts_event,
        )

    async def _query_account(self, command: QueryAccount) -> None:
        if not self._wallet_address:
            self._log.warning("Cannot query account: wallet not initialized")
            return

        try:
            pyo3_account_state = await self._http_client.request_account_state(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
            )
            account_state = AccountState.from_dict(pyo3_account_state.to_dict())
            self.generate_account_state(
                balances=account_state.balances,
                margins=account_state.margins,
                reported=account_state.is_reported,
                ts_event=account_state.ts_event,
            )
        except Exception as e:
            self._log.error(f"Failed to query account state: {e}")

    _TERMINAL_STATUSES = frozenset(
        {
            OrderStatus.FILLED,
            OrderStatus.CANCELED,
            OrderStatus.EXPIRED,
            OrderStatus.REJECTED,
            OrderStatus.DENIED,
        },
    )

    def _resolve_persisted_pair(self, client_order_id: object) -> tuple[int, int]:
        """只使用 Host 已持久化的订单编码；同一映射供提交、撤单与私流复用。"""
        resolver = self._edgepilot_resolve_pair
        if resolver is None or self._encoder is None:
            raise RuntimeError("dYdX persisted order identity is unavailable")
        pair = resolver(str(client_order_id))
        if (not isinstance(pair, tuple) or len(pair) != 2
                or any(type(value) is not int for value in pair)
                or not 0 < pair[0] <= 0xFFFFFFFF or pair[1] != 0xFFFFFFFF):
            raise RuntimeError("dYdX persisted order identity is invalid")
        self._encoder.register_persisted(str(client_order_id), pair[0], pair[1])
        if self._encoder.get(str(client_order_id)) != pair:
            raise RuntimeError("dYdX persisted order identity conflicts with native encoder")
        return pair

    def _cleanup_order_context(self, report: OrderStatusReport) -> None:
        if report.order_status not in self._TERMINAL_STATUSES:
            return
        if report.client_order_id is None:
            return
        identity = self._submitted_identities.get(report.client_order_id)
        if identity is None:
            return
        client_order_id_u32 = identity["encoded_client_id"]
        if self._order_contexts.pop(client_order_id_u32, None) is not None:
            self._log.debug(
                f"Cleaned up order context for {report.client_order_id} "
                f"(status={report.order_status.name})",
            )

    # 非 demo 沿用原交易适配器路径，不依赖 Host 账户日志或模拟盘屏障。
    def _legacy_handle_msg(self, raw: object) -> None:
        try:
            if isinstance(raw, dict):
                self._legacy_handle_dict_message(raw)
            elif isinstance(raw, nautilus_pyo3.AccountState):
                self._handle_account_state(raw)
            elif isinstance(raw, nautilus_pyo3.OrderAccepted):
                event = OrderAccepted.from_dict(raw.to_dict())
                self._send_order_event(event)
            elif isinstance(raw, nautilus_pyo3.OrderFilled):
                event = OrderFilled.from_dict(raw.to_dict())
                self._send_order_event(event)
            elif isinstance(raw, nautilus_pyo3.OrderCanceled):
                event = OrderCanceled.from_dict(raw.to_dict())
                self._send_order_event(event)
            elif isinstance(raw, nautilus_pyo3.OrderStatusReport):
                report = OrderStatusReport.from_pyo3(raw)
                try:
                    self._legacy_cleanup_order_context(report)
                except Exception as e:
                    # 清理是辅助动作，不能吞掉交易所的真实终态报告。
                    self._log.error(f"Error cleaning up terminal order context: {e}")
                self._send_order_status_report(report)
            elif isinstance(raw, nautilus_pyo3.FillReport):
                report = FillReport.from_pyo3(raw)
                self._send_fill_report(report)
            elif isinstance(raw, nautilus_pyo3.PositionStatusReport):
                report = PositionStatusReport.from_pyo3(raw)
                self._send_position_status_report(report)
            else:
                self._log.warning(f"Ignoring message of type {type(raw).__name__}")
        except Exception as e:
            self._log.error(f"Error handling WebSocket message: {e}")

    def _legacy_handle_dict_message(self, msg: dict) -> None:
        msg_type = msg.get("type")
        if msg_type == "block_height":
            self._handle_block_height(msg)
        elif msg_type == "subaccounts_channel_data":
            pass  # Handled by Rust WS handler, parsed into typed reports

    async def _legacy_submit_order(self, command: SubmitOrder) -> None:
        if self._order_submitter is None:
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason="Order submitter not initialized - connect first",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Check block height is available for short-term orders
        if self._order_submitter.get_block_height() == 0:
            reason = "Block height not initialized"
            self._log.warning(
                f"Cannot submit order {command.order.client_order_id}: {reason}",
                LogColor.YELLOW,
            )
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        order = command.order
        instrument = self._instrument_provider.find(order.instrument_id)

        if instrument is None:
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Instrument {order.instrument_id} not found",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Encode client_order_id to (u32, u32) pair using bidirectional encoder
        assert self._encoder is not None
        client_order_id_u32, client_metadata = self._encoder.encode(str(order.client_order_id))

        # Register order context for cancellation
        tif_value = order.time_in_force.value if hasattr(order, "time_in_force") else None
        expire_ns = order.expire_time_ns if hasattr(order, "expire_time_ns") else None
        self._order_contexts[client_order_id_u32] = (tif_value, expire_ns)

        self._log.debug(f"Submit {order}")

        assert self._ws_client is not None
        self._ws_client.register_order_identity(
            client_order_id=nautilus_pyo3.ClientOrderId(str(order.client_order_id)),
            instrument_id=nautilus_pyo3.InstrumentId.from_str(str(order.instrument_id)),
            strategy_id=nautilus_pyo3.StrategyId(str(order.strategy_id)),
            order_side=order_side_to_pyo3(order.side),
            order_type=order_type_to_pyo3(order.order_type),
        )

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        try:
            await self._dispatch_order(order, client_order_id_u32, client_metadata)
            self._log.debug(f"Submitted order {order.client_order_id}")
        except Exception as e:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Order submission failed: {e}",
                ts_event=self._clock.timestamp_ns(),
            )

    async def _legacy_cancel_order(self, command: CancelOrder) -> None:
        if self._order_submitter is None:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason="Order submitter not initialized - connect first",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Get the order from cache to get instrument_id
        order = self._cache.order(command.client_order_id)
        if order is None:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=f"Order {command.client_order_id} not found in cache",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Encode client_order_id using bidirectional encoder
        assert self._encoder is not None
        client_order_id_u32, _ = self._encoder.encode(str(command.client_order_id))

        # Get order context for time_in_force/expire_time_ns
        tif_value, expire_ns = self._order_contexts.get(client_order_id_u32, (None, None))

        try:
            await self._order_submitter.cancel_order(
                instrument_id=str(order.instrument_id),
                client_order_id=client_order_id_u32,
                time_in_force=tif_value,
                expire_time_ns=expire_ns,
            )
            self._log.debug(f"Cancelled order {command.client_order_id}")
        except Exception as e:
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=order.venue_order_id,
                reason=f"Order cancellation failed: {e}",
                ts_event=self._clock.timestamp_ns(),
            )

    async def _legacy_cancel_all_orders(self, command: CancelAllOrders) -> None:
        if self._order_submitter is None:
            self._log.error("Order submitter not initialized - connect first")
            return

        # Get all open orders from cache
        if command.instrument_id:
            open_orders = self._cache.orders_open(instrument_id=command.instrument_id)
        else:
            open_orders = self._cache.orders_open(venue=self.venue)

        if not open_orders:
            self._log.info("No open orders to cancel")
            return

        # Collect all open orders into batch list
        assert self._encoder is not None
        batch = []

        for order in open_orders:
            client_order_id_u32, _ = self._encoder.encode(str(order.client_order_id))
            if client_order_id_u32 not in self._order_contexts:
                self._log.debug(
                    f"Skipping cancel for {order.client_order_id}: "
                    "order context already cleaned up (terminal)",
                )
                continue
            tif_value, expire_ns = self._order_contexts[client_order_id_u32]
            batch.append((str(order.instrument_id), client_order_id_u32, tif_value, expire_ns))

        if batch:
            try:
                await self._order_submitter.cancel_orders_batch(batch)
                self._log.info(
                    f"Batch cancelled {len(batch)} orders in single transaction"
                    f" for {command.instrument_id or 'all instruments'}",
                )
            except Exception as e:
                self._log.error(f"Batch cancel failed: {e}")

    async def _legacy_batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        if self._order_submitter is None:
            self._log.error("Order submitter not initialized - connect first")
            return

        if not command.cancels:
            self._log.info("No orders to cancel in batch")
            return

        # Collect all orders into batch list
        assert self._encoder is not None
        batch = []

        for cancel in command.cancels:
            order = self._cache.order(cancel.client_order_id)
            if order is None:
                self._log.warning(
                    f"Order {cancel.client_order_id} not found in cache, skipping",
                )
                continue
            client_order_id_u32, _ = self._encoder.encode(str(cancel.client_order_id))
            if client_order_id_u32 not in self._order_contexts:
                self._log.debug(
                    f"Skipping cancel for {cancel.client_order_id}: "
                    "order context already cleaned up (terminal)",
                )
                continue
            tif_value, expire_ns = self._order_contexts[client_order_id_u32]
            batch.append((str(order.instrument_id), client_order_id_u32, tif_value, expire_ns))

        if batch:
            try:
                await self._order_submitter.cancel_orders_batch(batch)
                self._log.info(f"Batch cancelled {len(batch)} orders in single transaction")
            except Exception as e:
                self._log.error(f"Batch cancel failed: {e}")

    async def _legacygenerate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        """
        Generate a single order status report by searching for the specified order.
        """
        reports = await self.generate_order_status_reports(
            GenerateOrderStatusReports(
                instrument_id=command.instrument_id,
                start=None,
                end=None,
                open_only=False,
                command_id=command.id,
                ts_init=command.ts_init,
            ),
        )

        # Search for matching order by client_order_id or venue_order_id
        for report in reports:
            if command.client_order_id and report.client_order_id == command.client_order_id:
                return report
            if command.venue_order_id and report.venue_order_id == command.venue_order_id:
                return report

        return None

    async def _legacygenerate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        """
        Generate order status reports for the configured subaccount.
        """
        if not self._wallet_address:
            self._log.warning("Cannot generate order reports: wallet not initialized")
            return []

        self._log.debug(
            f"Requesting OrderStatusReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[OrderStatusReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_order_status_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
            )

            for pyo3_report in pyo3_reports:
                report = OrderStatusReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "OrderStatusReports")

        self._log_report_receipt(
            len(reports),
            "OrderStatusReport",
            command.log_receipt_level,
        )

        return reports

    async def _legacygenerate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        """
        Generate fill reports for the configured subaccount.
        """
        if not self._wallet_address:
            self._log.warning("Cannot generate fill reports: wallet not initialized")
            return []

        self._log.debug(
            f"Requesting FillReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[FillReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_fill_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
            )

            for pyo3_report in pyo3_reports:
                report = FillReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "FillReports")

        self._log_report_receipt(len(reports), "FillReport", LogLevel.INFO)

        return reports

    async def _legacygenerate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        """
        Generate position status reports for the configured subaccount.
        """
        if not self._wallet_address:
            self._log.warning("Cannot generate position reports: wallet not initialized")
            return []

        self._log.debug(
            f"Requesting PositionStatusReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[PositionStatusReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_position_status_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
            )

            for pyo3_report in pyo3_reports:
                report = PositionStatusReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "PositionStatusReports")

        self._log_report_receipt(
            len(reports),
            "PositionStatusReport",
            command.log_receipt_level,
        )

        return reports

    def _legacy_cleanup_order_context(self, report: OrderStatusReport) -> None:
        if report.order_status not in self._TERMINAL_STATUSES:
            return
        if self._encoder is None or report.client_order_id is None:
            return
        local_id = str(report.client_order_id)
        # 只查询已登记映射；外部订单不能通过清理触发分配或碰撞。
        pair = self._encoder.get(local_id)
        if pair is None:
            return
        client_order_id_u32, metadata = pair
        if self._encoder.decode_registered(client_order_id_u32, metadata) != local_id:
            return
        if self._order_contexts.pop(client_order_id_u32, None) is not None:
            self._log.debug(
                f"Cleaned up order context for {report.client_order_id} "
                f"(status={report.order_status.name})",
            )


    async def _submit_order(self, command: SubmitOrder) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacy_submit_order(command)
        if not self._stream_allows_action():
            # 本地屏障在调用原生提交前拒绝，已发送但结果未知的订单不走此分支。
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason="dYdX private stream is not reconciled",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if self._order_submitter is None:
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason="Order submitter not initialized - connect first",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Check block height is available for short-term orders
        submitted_block_height = self._order_submitter.get_block_height()
        if submitted_block_height <= 0:
            reason = "Block height not initialized"
            self._log.warning(
                f"Cannot submit order {command.order.client_order_id}: {reason}",
                LogColor.YELLOW,
            )
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        age_ns = self._clock.timestamp_ns() - self._observed_block_time_ns
        if (submitted_block_height != self._observed_block_height
                or self._observed_block_time_ns <= 0 or age_ns < 0 or age_ns > 60_000_000_000):
            self._trip_stream_guard("block height is stale or inconsistent")
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.order.instrument_id,
                client_order_id=command.order.client_order_id,
                reason="dYdX block height is stale or inconsistent",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        order = command.order
        if order.order_type != OrderType.MARKET:
            # 市价单 flags 固定为短期；其他类型的动态 flags 尚无安全共享计算接口。
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason="dYdX verified submission currently supports market orders only",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        instrument = self._instrument_provider.find(order.instrument_id)

        if instrument is None:
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Instrument {order.instrument_id} not found",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        try:
            client_order_id_u32, client_metadata = self._resolve_persisted_pair(order.client_order_id)
        except Exception as e:
            # 未取得已提交的持久编码时，原生广播尚未开始。
            self._trip_stream_guard("persisted order identity unavailable")
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"dYdX persisted order identity unavailable: {type(e).__name__}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        try:
            # 先构造唯一真实协议消息，再持久化消息字段；不能先广播再补日志。
            prepared = self._order_submitter.prepare_market_order(
                instrument_id=str(order.instrument_id), client_order_id=client_order_id_u32,
                side=int(order.side), quantity=str(order.quantity), client_metadata=client_metadata,
                reduce_only=bool(order.is_reduce_only),
            )
            details = prepared.details()
            integer_fields = ("client_order_id", "client_metadata", "order_flags", "submission_block_height",
                              "good_til_block", "clob_pair_id", "side", "quantums", "subticks",
                              "atomic_resolution", "quantum_conversion_exponent", "time_in_force")
            if (not isinstance(details, dict) or any(type(details.get(key)) is not int for key in integer_fields)
                    or details.get("account_address") != self._wallet_address
                    or details.get("subaccount_number") != self._subaccount
                    or details.get("instrument_id") != str(order.instrument_id)
                    or details["client_order_id"] != client_order_id_u32
                    or details["client_metadata"] != client_metadata or details["order_flags"] != 0
                    or details["submission_block_height"] != self._observed_block_height
                    or details["good_til_block"] <= details["submission_block_height"]
                    or details["clob_pair_id"] < 0 or details["side"] != int(order.side)
                    or details["quantums"] <= 0 or details["subticks"] <= 0
                    or details["time_in_force"] != 1
                    or type(details.get("reduce_only")) is not bool
                    or details["reduce_only"] != bool(order.is_reduce_only)
                    # 价格和数量由同一 proto 反算，必须能与 intent 精确核对。
                    or not isinstance(details.get("price"), str) or not isinstance(details.get("size"), str)
                    or not Decimal(details["price"]).is_finite() or Decimal(details["price"]) <= 0
                    or not Decimal(details["size"]).is_finite()
                    or Decimal(details["size"]) != Decimal(str(order.quantity))
                    or Decimal(str(details.get("quantity"))) != Decimal(str(order.quantity))):
                raise RuntimeError("prepared market order does not match the local intent")
            if (self._edgepilot_record_prepared is None
                    or self._edgepilot_record_prepared(str(order.client_order_id), details, prepared) is not True):
                raise RuntimeError("prepared market order journal was not committed")
            submission_cursor = self.current_stream_cursor()
            if not self._stream_allows_action() or submission_cursor is None:
                raise RuntimeError("private stream changed before broadcast")
        except Exception as e:
            self._trip_stream_guard("prepared order could not be verified or journaled")
            self.generate_order_rejected(
                strategy_id=command.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"dYdX prepared order unavailable: {type(e).__name__}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Register order context for cancellation
        tif_value = order.time_in_force.value if hasattr(order, "time_in_force") else None
        expire_ns = order.expire_time_ns if hasattr(order, "expire_time_ns") else None

        self._log.debug(f"Submit {order}")

        assert self._ws_client is not None
        native_client_id = nautilus_pyo3.ClientOrderId(str(order.client_order_id))
        context_registered = False
        dispatch_started = False
        future = None
        try:
            if order.client_order_id in self._submitted_identities:
                raise RuntimeError("duplicate local submission identity")
            if len(self._submitted_identities) >= 1024:
                raise RuntimeError("verified submission capacity exceeded")
            demo_identity = {}
            if getattr(self, "dydx_demo_reconciliation_guard", False):
                # Indexer 子账户 UUID 与同一已持久化协议消息必须同时匹配。
                namespace = uuid.UUID("0f9da948-a6fb-4c45-9edc-4685c3f3317d")
                demo_identity = {
                    "demo_subaccount_id": str(uuid.uuid5(namespace, f"{self._wallet_address}-{self._subaccount}")),
                    "demo_clob_pair_id": details["clob_pair_id"],
                    "demo_good_til_block": details["good_til_block"],
                    "demo_reduce_only": details["reduce_only"],
                }
            self._ws_client.register_order_context(
                client_order_id=native_client_id,
                encoded_client_id=client_order_id_u32,
                client_metadata=client_metadata,
                trader_id=nautilus_pyo3.TraderId(str(self.trader_id)),
                strategy_id=nautilus_pyo3.StrategyId(str(order.strategy_id)),
                instrument_id=nautilus_pyo3.InstrumentId.from_str(str(order.instrument_id)),
                order_side=order_side_to_pyo3(order.side),
                quantity=nautilus_pyo3.Quantity.from_str(str(order.quantity)),
                # 模拟盘市价单实际是带保护价的 IOC，核对已持久化 proto 的价格。
                price=(nautilus_pyo3.Price.from_str(details["price"]) if demo_identity else None),
                order_flags=0,
                submitted_block_height=submitted_block_height,
                **demo_identity,
            )
            context_registered = True
            self._ws_client.register_order_identity(
                client_order_id=native_client_id,
                instrument_id=nautilus_pyo3.InstrumentId.from_str(str(order.instrument_id)),
                strategy_id=nautilus_pyo3.StrategyId(str(order.strategy_id)),
                order_side=order_side_to_pyo3(order.side),
                order_type=order_type_to_pyo3(order.order_type),
            )
            self._submitted_identities[order.client_order_id] = {
                "strategy_id": order.strategy_id, "instrument_id": order.instrument_id,
                "side": order.side, "quantity": order.quantity, "encoded_client_id": client_order_id_u32,
                # 与广播相同的预构字段用于后续匹配 Indexer 生命周期。
                "prepared_details": dict(details),
            }
            self._order_contexts[client_order_id_u32] = (tif_value, expire_ns)
            # 注册上下文期间如果原生私流已前进，即使回调尚未执行也不能广播。
            if not self._stream_allows_action() or self.current_stream_cursor() != submission_cursor:
                raise RuntimeError("private stream changed while registering submission")
            # gate 内做最终账户风控并调用原生方法；网络等待不持锁。
            with self._edgepilot_broadcast_guard(str(order.client_order_id), details, prepared):
                if not self._stream_allows_action() or self.current_stream_cursor() != submission_cursor:
                    raise RuntimeError("private stream changed before native dispatch")
                self.generate_order_submitted(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )
                # PyO3 方法调用本身可能启动异步任务，不等 await 才视为已发送。
                dispatch_started = True
                future = self._order_submitter.submit_prepared_market_order(prepared)
                # 原生调用期间私流可能并发前进；该笔已是未知结果，立即冻结而不能伪造拒单。
                if self.current_stream_cursor() != submission_cursor:
                    self._trip_stream_guard("private stream changed during native dispatch")
        except Exception as e:
            if dispatch_started:
                self._log.error(f"Order submission outcome unknown: {order.client_order_id} ({type(e).__name__})")
                self._trip_stream_guard("broadcast guard failed after native dispatch")
                if future is not None:
                    try:
                        await future
                    except Exception:
                        pass  # 已记录未知结果，不能据此伪造拒单。
                return
            # 上下文校验失败发生在任何原生下单之前，可明确拒绝且禁止发送。
            if context_registered:
                try:
                    self._ws_client.remove_order_identity(native_client_id)
                except Exception as cleanup_error:
                    self._log.error(f"dYdX submission context cleanup failed: {type(cleanup_error).__name__}")
                self._submitted_identities.pop(order.client_order_id, None)
                self._order_contexts.pop(client_order_id_u32, None)
            self._trip_stream_guard("cannot register verified submission context")
            self.generate_order_rejected(
                strategy_id=command.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"dYdX submission context unavailable: {type(e).__name__}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if getattr(self, "_edgepilot_absent_ioc_account", None) is not None:
            # 匿名 BEST_EFFORT 回调不提供订单身份；从本次已持久化提交主动启动缺席核验。
            task = asyncio.create_task(self._resolve_absent_ioc(order.client_order_id))
            self._acceptance_tasks.add(task)
            task.add_done_callback(self._acceptance_tasks.discard)
        try:
            # 持久化与上下文登记完成后，只广播刚才校验过的同一个预构消息。
            await future
            self._log.debug(f"Submitted order {order.client_order_id}")
        except asyncio.CancelledError:
            # 取消时广播可能已到达节点；保留 submitted，交由上层未决订单对账。
            self._log.warning(f"Order submission outcome unknown: {order.client_order_id} (cancelled)")
            raise
        except Exception as e:
            # native 当前不暴露发送阶段，超时和明确拒绝不能靠异常文本区分。
            # 不能伪造终态，否则可能释放仍在交易所的风险敞口。
            self._log.error(f"Order submission outcome unknown: {order.client_order_id} ({type(e).__name__})")

    async def _dispatch_order(
        self,
        order: Order,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        dispatch_map = {
            OrderType.MARKET: self._submit_market_order,
            OrderType.LIMIT: self._submit_limit_order,
            OrderType.STOP_MARKET: self._submit_stop_market_order,
            OrderType.STOP_LIMIT: self._submit_stop_limit_order,
            OrderType.MARKET_IF_TOUCHED: self._submit_take_profit_market_order,
            OrderType.LIMIT_IF_TOUCHED: self._submit_take_profit_limit_order,
        }

        handler = dispatch_map.get(order.order_type)
        if handler is None:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Unsupported order type: {order.order_type}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        await handler(order, client_order_id_u32, client_metadata)

    async def _submit_market_order(
        self,
        order: MarketOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        await self._order_submitter.submit_market_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            quantity=str(order.quantity),
            client_metadata=client_metadata,
            # 避免平台平仓时丢失交易所的只减仓保护。
            reduce_only=order.is_reduce_only,
        )

    async def _submit_limit_order(
        self,
        order: LimitOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        tif_value = order.time_in_force.value

        self._log.debug(
            f"Submitting limit order: "
            f"price={order.price}, qty={order.quantity}, tif={order.time_in_force}",
        )

        await self._order_submitter.submit_limit_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            price=str(order.price),
            quantity=str(order.quantity),
            time_in_force=tif_value,
            post_only=order.is_post_only,
            reduce_only=order.is_reduce_only,
            expire_time=_get_expire_time_secs(order),
            client_metadata=client_metadata,
        )

    async def _submit_stop_market_order(
        self,
        order: StopMarketOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        await self._order_submitter.submit_stop_market_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            trigger_price=str(order.trigger_price),
            quantity=str(order.quantity),
            reduce_only=order.is_reduce_only,
            expire_time=_get_expire_time_secs(order),
            client_metadata=client_metadata,
        )

    async def _submit_stop_limit_order(
        self,
        order: StopLimitOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        tif_value = order.time_in_force.value

        await self._order_submitter.submit_stop_limit_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            trigger_price=str(order.trigger_price),
            limit_price=str(order.price),
            quantity=str(order.quantity),
            time_in_force=tif_value,
            post_only=order.is_post_only,
            reduce_only=order.is_reduce_only,
            expire_time=_get_expire_time_secs(order),
            client_metadata=client_metadata,
        )

    async def _submit_take_profit_market_order(
        self,
        order: MarketIfTouchedOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        await self._order_submitter.submit_take_profit_market_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            trigger_price=str(order.trigger_price),
            quantity=str(order.quantity),
            reduce_only=order.is_reduce_only,
            expire_time=_get_expire_time_secs(order),
            client_metadata=client_metadata,
        )

    async def _submit_take_profit_limit_order(
        self,
        order: LimitIfTouchedOrder,
        client_order_id_u32: int,
        client_metadata: int,
    ) -> None:
        assert self._order_submitter is not None
        tif_value = order.time_in_force.value

        await self._order_submitter.submit_take_profit_limit_order(
            instrument_id=str(order.instrument_id),
            client_order_id=client_order_id_u32,
            side=order.side.value,
            trigger_price=str(order.trigger_price),
            limit_price=str(order.price),
            quantity=str(order.quantity),
            time_in_force=tif_value,
            post_only=order.is_post_only,
            reduce_only=order.is_reduce_only,
            expire_time=_get_expire_time_secs(order),
            client_metadata=client_metadata,
        )

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        # Submit orders individually for now
        for order in command.order_list.orders:
            submit_cmd = SubmitOrder(
                trader_id=command.trader_id,
                strategy_id=command.strategy_id,
                order=order,
                position_id=command.position_id,
                command_id=UUID4(),
                ts_init=self._clock.timestamp_ns(),
            )
            await self._submit_order(submit_cmd)

    async def _modify_order(self, command: ModifyOrder) -> None:
        # dYdX doesn't support order modification, reject
        self._log.warning("dYdX does not support order modification")
        self.generate_order_modify_rejected(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=command.venue_order_id,
            reason="Order modification not supported by dYdX",
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacy_cancel_order(command)
        if not self._stream_allows_action():
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason="dYdX private stream is not reconciled",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if self._order_submitter is None:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason="Order submitter not initialized - connect first",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Get the order from cache to get instrument_id
        order = self._cache.order(command.client_order_id)
        if order is None:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=f"Order {command.client_order_id} not found in cache",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if not _cancel_order_in_scope(self, command, order):
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                reason="dYdX cancel order scope is inconsistent", ts_event=self._clock.timestamp_ns(),
            )
            return

        try:
            client_order_id_u32, _ = self._resolve_persisted_pair(command.client_order_id)
        except Exception as e:
            self._trip_stream_guard("persisted cancel identity unavailable")
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                reason=f"dYdX persisted cancel identity unavailable: {type(e).__name__}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        # Get order context for time_in_force/expire_time_ns
        tif_value, expire_ns = self._order_contexts.get(client_order_id_u32, (None, None))

        if (not self._stream_allows_action() or self._cache.order(command.client_order_id) is not order
                or not _cancel_order_in_scope(self, command, order)):
            self._trip_stream_guard("cancel target changed before dispatch")
            return

        try:
            await self._order_submitter.cancel_order(
                instrument_id=str(order.instrument_id),
                client_order_id=client_order_id_u32,
                time_in_force=tif_value,
                expire_time_ns=expire_ns,
            )
            self._log.debug(f"Cancelled order {command.client_order_id}")
        except Exception as e:
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=order.venue_order_id,
                reason=f"Order cancellation failed: {e}",
                ts_event=self._clock.timestamp_ns(),
            )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacy_cancel_all_orders(command)
        if not self._stream_allows_action():
            self._log.error("Cannot cancel orders: dYdX private stream is not reconciled")
            return
        if self._order_submitter is None:
            self._log.error("Order submitter not initialized - connect first")
            return

        # CancelAll 是策略和标的范围的命令，缺少身份时不能扩大到账户范围。
        if (command.trader_id != self.trader_id or command.strategy_id is None or command.instrument_id is None
                or command.instrument_id.venue != self.venue
                or command.order_side not in (OrderSide.NO_ORDER_SIDE, OrderSide.BUY, OrderSide.SELL)):
            self._log.error("Cannot cancel orders: dYdX command scope is invalid")
            return
        open_orders = self._cache.orders_open(instrument_id=command.instrument_id,
                                               strategy_id=command.strategy_id, side=command.order_side)

        if not open_orders:
            self._log.info("No open orders to cancel")
            return

        # 批量撤单也必须逐笔读取原始持久编码，不能重新生成 ID。
        batch = []
        targets = []

        for order in open_orders:
            if (order.strategy_id != command.strategy_id or order.trader_id != command.trader_id
                    or order.account_id != self.account_id
                    or order.instrument_id != command.instrument_id or not order.is_open
                    or (command.order_side != OrderSide.NO_ORDER_SIDE and order.side != command.order_side)):
                self._trip_stream_guard("batch cancel order scope is inconsistent")
                return
            try:
                client_order_id_u32, _ = self._resolve_persisted_pair(order.client_order_id)
            except Exception:
                self._trip_stream_guard("persisted batch cancel identity unavailable")
                return
            if client_order_id_u32 not in self._order_contexts:
                self._trip_stream_guard("open batch cancel order context is unavailable")
                return
            tif_value, expire_ns = self._order_contexts[client_order_id_u32]
            batch.append((str(order.instrument_id), client_order_id_u32, tif_value, expire_ns))
            targets.append(order)

        if batch:
            # 最后同步复核对象与归属，避免目标在准备期间终结或被替换后误撤。
            if (not self._stream_allows_action() or any(
                self._cache.order(order.client_order_id) is not order or not order.is_open
                or order.strategy_id != command.strategy_id or order.trader_id != command.trader_id
                or order.account_id != self.account_id
                or order.instrument_id != command.instrument_id
                or (command.order_side != OrderSide.NO_ORDER_SIDE and order.side != command.order_side)
                for order in targets
            )):
                self._trip_stream_guard("batch cancel targets changed before dispatch")
                return
            try:
                await self._order_submitter.cancel_orders_batch(batch)
                self._log.info(
                    f"Batch cancelled {len(batch)} orders in single transaction"
                    f" for {command.instrument_id or 'all instruments'}",
                )
            except Exception as e:
                self._log.error(f"Batch cancel failed: {e}")

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacy_batch_cancel_orders(command)
        if not self._stream_allows_action():
            self._log.error("Cannot batch cancel: dYdX private stream is not reconciled")
            return
        if self._order_submitter is None:
            self._log.error("Order submitter not initialized - connect first")
            return

        if not command.cancels:
            self._log.info("No orders to cancel in batch")
            return

        # 任一撤单缺少持久编码时整批不发送。
        batch = []
        targets = []

        for cancel in command.cancels:
            if (cancel.trader_id != command.trader_id or cancel.strategy_id != command.strategy_id
                    or cancel.instrument_id != command.instrument_id):
                self._trip_stream_guard("batch cancel command scope is inconsistent")
                return
            order = self._cache.order(cancel.client_order_id)
            if not _cancel_order_in_scope(self, cancel, order):
                self._trip_stream_guard("batch cancel order scope is inconsistent")
                return
            try:
                client_order_id_u32, _ = self._resolve_persisted_pair(cancel.client_order_id)
            except Exception:
                self._trip_stream_guard("persisted batch cancel identity unavailable")
                return
            if client_order_id_u32 not in self._order_contexts:
                self._trip_stream_guard("batch cancel order context is unavailable")
                return
            tif_value, expire_ns = self._order_contexts[client_order_id_u32]
            batch.append((str(order.instrument_id), client_order_id_u32, tif_value, expire_ns))
            targets.append((cancel, order))

        if batch:
            if (not self._stream_allows_action() or any(
                self._cache.order(cancel.client_order_id) is not order
                or not _cancel_order_in_scope(self, cancel, order) for cancel, order in targets
            )):
                self._trip_stream_guard("batch cancel targets changed before dispatch")
                return
            try:
                await self._order_submitter.cancel_orders_batch(batch)
                self._log.info(f"Batch cancelled {len(batch)} orders in single transaction")
            except Exception as e:
                self._log.error(f"Batch cancel failed: {e}")

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacygenerate_order_status_report(command)
        """
        Generate a single order status report by searching for the specified order.
        """
        if command.client_order_id is None and command.venue_order_id is None:
            raise RuntimeError("Cannot query dYdX order without an order identifier")
        reports = await self.generate_order_status_reports(
            GenerateOrderStatusReports(
                instrument_id=command.instrument_id,
                start=None,
                end=None,
                open_only=False,
                command_id=command.id,
                ts_init=command.ts_init,
            ),
        )

        # Indexer 缺记录不能证明订单不存在；多个标识同时提供时必须指向同一笔。
        matches = [
            report for report in reports
            if (command.client_order_id is None or report.client_order_id == command.client_order_id)
            and (command.venue_order_id is None or report.venue_order_id == command.venue_order_id)
        ]
        if len(matches) != 1:
            raise RuntimeError("dYdX order identity or status could not be confirmed")
        return matches[0]

    def _restore_report_identity(self, report: OrderStatusReport | FillReport) -> None:
        """只使用缓存中双向一致的交易所订单映射恢复本地订单身份。"""
        venue_id = report.venue_order_id
        if venue_id is None:
            raise RuntimeError("dYdX report has no venue order ID")
        local_id = self._cache.client_order_id(venue_id)
        if local_id is None:
            # 原始数字 clientId 不等于全局本地订单 ID；若碰巧命中缓存则必须阻断。
            if report.client_order_id is not None and self._cache.order(report.client_order_id) is not None:
                raise RuntimeError("dYdX report order identity is ambiguous")
            for order in self._cache.orders(instrument_id=report.instrument_id):
                # 正反索引丢失，或同一市场仍有 venue ID 未知的订单，不能排除是本人的订单。
                if order.venue_order_id == venue_id or (order.venue_order_id is None and not order.is_closed):
                    raise RuntimeError("dYdX report order identity is unresolved")
            # 保留真实 venue ID、清除不可信的本地 ID，避免下游日志库误认领外单。
            report.client_order_id = None
            return
        order = self._cache.order(local_id)
        if (order is None or self._cache.venue_order_id(local_id) != venue_id
                or order.client_order_id != local_id or order.venue_order_id != venue_id
                or order.instrument_id != report.instrument_id or order.side != report.order_side
                or (order.account_id is not None and order.account_id != report.account_id)):
            raise RuntimeError("dYdX report order identity conflicts with cached order")
        report.client_order_id = local_id

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacygenerate_order_status_reports(command)
        """
        Generate order status reports for the configured subaccount.
        """
        if not self._wallet_address:
            raise RuntimeError("Cannot generate order reports: wallet not initialized")

        self._log.debug(
            f"Requesting OrderStatusReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[OrderStatusReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_order_status_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
                # 原生层先检查原始分页完整性，再应用调用方的状态与时间过滤。
                open_only=bool(getattr(command, "open_only", False)),
                start_ns=getattr(getattr(command, "start", None), "value", None),
                end_ns=getattr(getattr(command, "end", None), "value", None),
                strict_demo=True,
            )

            venue_ids = set()
            for pyo3_report in pyo3_reports:
                report = OrderStatusReport.from_pyo3(pyo3_report)
                self._restore_report_identity(report)
                # MassStatus 用 venue ID 建字典，重复记录会被静默覆盖。
                if report.venue_order_id in venue_ids:
                    raise RuntimeError("dYdX order reports contain duplicate venue order IDs")
                venue_ids.add(report.venue_order_id)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except Exception as e:
            self._log_report_error(e, "OrderStatusReports")
            # 查询失败不能伪装为空账户，调用方必须将快照标记为不健康。
            raise

        self._log_report_receipt(
            len(reports),
            "OrderStatusReport",
            command.log_receipt_level,
        )

        return reports

    async def generate_mass_status(
        self,
        lookback_mins: int | None = None,
    ) -> ExecutionMassStatus | None:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await super().generate_mass_status(lookback_mins)
        # 在通用引擎调整或重放任何订单前验证，避免历史 ID 复用导致错误落账。
        try:
            if self._edgepilot_confirm_baseline is not None:
                # 将历史查询、两轮账户快照和 Host 校验一起纳入总预算。
                return await asyncio.wait_for(
                    self._generate_flat_baseline(), timeout=_DYDX_BASELINE_TIMEOUT_SECONDS,
                )
            mass = await super().generate_mass_status(lookback_mins)
            if mass is None:
                return None
            self._validate_mass_status(mass)
            return mass
        finally:
            self.reconciliation_active = False

    def _baseline_stream_cursor(self) -> tuple[int, int]:
        if self._startup_stream_changed or self._ws_client is None or not self._wallet_address:
            raise RuntimeError("dYdX private stream is not healthy")
        cursor = self._ws_client.subaccount_stream_cursor(self._wallet_address, self._subaccount)
        if (not isinstance(cursor, tuple) or len(cursor) != 2
                or any(type(value) is not int for value in cursor)
                or cursor[0] < 0 or cursor[1] < 0 or cursor != self._delivered_stream_cursor):
            raise RuntimeError("dYdX private stream delivery is not synchronized")
        return cursor

    async def capture_account_reconciliation_round(self, cursor: tuple[int, int], minimum_height: int) -> dict:
        """独立读取一轮账户、订单和成交；返回原始归属和可审计水位。"""
        if (not self._is_testnet or type(minimum_height) is not int or minimum_height <= 0
                or self._baseline_stream_cursor() != cursor):
            raise RuntimeError("dYdX account snapshot cursor or minimum height is invalid")
        cursor_before = cursor
        # 数字 ID 不能证明订单归属，保留同账户响应中的原始生命周期字段。
        identities = await self._http_client.request_all_order_identities(self._wallet_address, self._subaccount)
        required = {"venue_order_id", "subaccount_id", "subaccount_number", "numeric_id", "client_metadata",
                    "market", "clob_pair_id", "order_flags", "side", "size", "price", "time_in_force",
                    "good_til_block", "good_til_block_time", "status", "created_at_height", "updated_at_height",
                    "reduce_only", "post_only", "order_type", "total_filled"}
        integer_fields = ("subaccount_number", "numeric_id", "client_metadata", "clob_pair_id", "order_flags")
        text_fields = ("venue_order_id", "subaccount_id", "market", "side", "size", "price",
                       "time_in_force", "status", "order_type", "total_filled")
        if (not isinstance(identities, list) or len(identities) >= 1000 or any(
            not isinstance(item, dict) or not required.issubset(item)
            or any(type(item.get(key)) is not int or not 0 <= item[key] <= 0xFFFFFFFF for key in integer_fields)
            or item["subaccount_number"] != self._subaccount
            or any(not isinstance(item.get(key), str) or not item[key] for key in text_fields)
            or any(type(item.get(key)) is not bool for key in ("reduce_only", "post_only"))
            or any(item.get(key) is not None and (type(item[key]) is not int or item[key] < 0)
                   for key in ("good_til_block", "created_at_height", "updated_at_height"))
            or (item.get("good_til_block_time") is not None and not isinstance(item["good_til_block_time"], str))
            for item in identities
        )):
            raise RuntimeError("dYdX raw order identity evidence is invalid")
        # 不合并相同数字 ID 的不同记录，交由 Host 判断生命周期归属和冲突。
        identities = sorted(identities, key=lambda item: json.dumps(item, sort_keys=True))
        # 数字 ID 清单与原始订单取自同一响应，避免重复查询时引入时间差。
        observed = sorted((item["numeric_id"], item["client_metadata"]) for item in identities)
        fill_ids = await self._http_client.request_all_fill_ids(self._wallet_address, self._subaccount)
        if (not isinstance(fill_ids, list) or any(not isinstance(value, str) or not value for value in fill_ids)
                or len(set(fill_ids)) != len(fill_ids)):
            raise RuntimeError("dYdX observed fill identity evidence is invalid")
        fill_set = set(fill_ids)

        # 成交必须保留交易所订单 ID 与成交 ID，不能从历史数字 clientId 猜测本地归属。
        fill_reports = await self.generate_fill_reports(GenerateFillReports(
            instrument_id=None, venue_order_id=None, start=None, end=None, command_id=UUID4(),
            ts_init=self._clock.timestamp_ns(),
        ))
        fills = sorted(({
            "trade_id": str(report.trade_id), "venue_order_id": str(report.venue_order_id),
            "instrument_id": str(report.instrument_id), "side": order_side_to_str(report.order_side),
            "quantity": str(report.last_qty), "price": str(report.last_px),
            "commission": str(report.commission), "ts_event_ns": report.ts_event,
        } for report in fill_reports), key=lambda report: report["trade_id"])
        if (len(fills) != len(fill_set) or {report["trade_id"] for report in fills} != fill_set
                or any(not report["venue_order_id"] or report["venue_order_id"] == "None"
                       or not report["instrument_id"] or report["side"] not in {"BUY", "SELL"}
                       or type(report["ts_event_ns"]) is not int or report["ts_event_ns"] <= 0
                       for report in fills)):
            raise RuntimeError("dYdX fill identity evidence is incomplete")

        orders = await self.generate_order_status_reports(GenerateOrderStatusReports(
            instrument_id=None, start=None, end=None, open_only=True, command_id=UUID4(),
            ts_init=self._clock.timestamp_ns(),
        ))
        # 仅保留缓存双向索引已验证的本地 ID；未知身份必须维持 None。
        open_orders = sorted(({
            "venue_order_id": str(report.venue_order_id),
            "client_order_id": str(report.client_order_id) if report.client_order_id is not None else None,
            "instrument_id": str(report.instrument_id), "side": order_side_to_str(report.order_side),
            "order_type": order_type_to_str(report.order_type),
            "time_in_force": time_in_force_to_str(report.time_in_force),
            "status": order_status_to_str(report.order_status),
            "quantity": str(report.quantity), "filled_quantity": str(report.filled_qty),
            "price": str(report.price) if report.price is not None else None,
            "ts_accepted_ns": report.ts_accepted, "ts_last_ns": report.ts_last,
            "reduce_only": report.reduce_only, "post_only": report.post_only,
        } for report in orders), key=lambda report: report["venue_order_id"])
        if (len({report["venue_order_id"] for report in open_orders}) != len(open_orders)
                or any(not report["venue_order_id"] or report["venue_order_id"] == "None"
                       for report in open_orders)):
            raise RuntimeError("dYdX open order identity evidence is incomplete")
        # 前面的历史查询不消耗账户请求的单次预算；外层仍限制整轮总时长。
        account_retry_deadline = asyncio.get_running_loop().time() + _DYDX_ACCOUNT_TIMEOUT_SECONDS
        account = await _request_baseline_account(self, cursor_before, account_retry_deadline)
        if (not isinstance(account, dict) or account.get("address") != self._wallet_address
                or account.get("subaccount_number") != self._subaccount
                or type(account.get("latest_processed_block_height")) is not int
                or "response_age_seconds" not in account
                or (account["response_age_seconds"] is not None
                    and type(account["response_age_seconds"]) is not int)
                or type(account.get("open_position_count")) is not int
                or not isinstance(account.get("open_positions"), list)
                or len(account["open_positions"]) != account["open_position_count"]
                or not isinstance(account.get("asset_positions"), list)
                or not isinstance(account.get("equity"), str)
                or not isinstance(account.get("free_collateral"), str)):
            raise RuntimeError("dYdX account snapshot evidence is invalid")
        height = account["latest_processed_block_height"]
        age_ns = self._clock.timestamp_ns() - self._observed_block_time_ns
        # Indexer 与链的有限延迟以 10 个区块、60 秒为上限；它不构成原子快照。
        # 缺 Age 只表示未知，仍须满足独立链高新鲜度、双轮与私流连续性。
        if (height < minimum_height or height <= 0 or (account["response_age_seconds"] is not None
                            and not 0 <= account["response_age_seconds"] <= 5)
                or self._observed_block_time_ns <= 0 or not 0 <= age_ns <= 60_000_000_000
                or not 0 <= self._observed_block_height - height <= 10):
            raise RuntimeError("dYdX account snapshot is not flat or sufficiently current")
        cursor = self._baseline_stream_cursor()
        if cursor != cursor_before:
            raise RuntimeError("dYdX private stream changed during baseline")
        return {"open_order_count": len(orders), "open_position_count": account["open_position_count"],
                       "account_verified": True, "history_complete": True,
                       "checked_at_ns": self._clock.timestamp_ns(), "indexer_height": height,
                       "chain_height": self._observed_block_height, "chain_head_age_ns": age_ns,
                       "response_age_seconds": account["response_age_seconds"],
                       "open_positions": account["open_positions"], "asset_positions": account["asset_positions"],
                       "equity": account["equity"], "free_collateral": account["free_collateral"],
                       "fills": fills, "open_orders": open_orders,
                       "observed_order_identities": identities,
                       "observed_numeric_ids": sorted(observed), "observed_fill_ids": sorted(fill_set),
                       "address": account["address"], "subaccount_number": account["subaccount_number"]}

    async def _generate_flat_baseline(self) -> ExecutionMassStatus:
        """双轮读取账户证据；仅允许 Host 验证真实检查点后恢复带仓缓存。"""
        if (not self._is_testnet or not self._edgepilot_account_fingerprint
                or self._edgepilot_resolve_pair is None or self._edgepilot_confirm_baseline is None
                or self._edgepilot_stream_dirty is None or self._edgepilot_record_prepared is None
                or self._edgepilot_begin_baseline is None or self._edgepilot_broadcast_guard is None
                or self._edgepilot_account_change is None or self._edgepilot_account_freeze is None
                or self._edgepilot_account_thaw is None
                or not self._wallet_address):
            raise RuntimeError("dYdX scoped demo baseline callbacks are unavailable")
        if (self._pending_accepted_events or self._submitted_identities or self._cache.orders_open()
                or self._cache.orders_inflight() or self._cache.positions_open()):
            raise RuntimeError("dYdX local exposure requires reconciliation")

        # 双轮观察开始前先持有跨进程账户锁，直到 Host 会话结束才释放。
        if self._edgepilot_begin_baseline() is not True:
            raise RuntimeError("dYdX account lock unavailable before baseline")

        # 等待 ACK 对应的回调水位进入 Python；超时不能推断事件已经消费。
        deadline = asyncio.get_running_loop().time() + 2.0
        while True:
            try:
                cursor_before = self._baseline_stream_cursor()
                break
            except RuntimeError:
                if self._startup_stream_changed or asyncio.get_running_loop().time() >= deadline:
                    raise
                await asyncio.sleep(0.01)

        rounds = []
        seen_ids = None
        seen_fill_ids = None
        seen_fills = None
        seen_orders = None
        seen_order_identities = None
        seen_funding = None
        cursors = []
        for index in range(2):
            round_data = await self.capture_account_reconciliation_round(cursor_before, 1)
            if round_data["open_position_count"] and callable(getattr(self, "_edgepilot_restore_checkpoint", None)):
                # 资金费索引独立于账户索引；原始记录可以审计，但不能借账户高度伪造资金费水位。
                funding = await self._http_client.request_funding_payments_evidence(self._wallet_address, self._subaccount)
                if (not isinstance(funding, dict) or funding.get("address") != self._wallet_address
                        or funding.get("subaccount_number") != self._subaccount
                        or type(funding.get("total_results")) is not int
                        or not isinstance(funding.get("payments"), list)
                        or not 0 <= funding["total_results"] < 1000
                        or len(funding["payments"]) != funding["total_results"]
                        or "response_age_seconds" not in funding
                        or (funding["response_age_seconds"] is not None
                            and (type(funding["response_age_seconds"]) is not int
                                 or not 0 <= funding["response_age_seconds"] <= 5))):
                    raise RuntimeError("dYdX funding evidence is incomplete or stale")
                rows = funding["payments"]
                fields = {"subaccount_number", "created_at", "created_at_height", "perpetual_id", "ticker",
                          "side", "oracle_price", "size", "rate", "payment", "funding_index"}
                if any(not isinstance(row, dict) or not fields.issubset(row)
                       or type(row["subaccount_number"]) is not int or row["subaccount_number"] != self._subaccount
                       or type(row["created_at_height"]) is not int or row["created_at_height"] <= 0
                       or type(row["perpetual_id"]) is not int or not 0 <= row["perpetual_id"] <= 0xFFFFFFFF
                       or row["side"] not in {"LONG", "SHORT"}
                       or any(not isinstance(row[k], str) or not row[k] for k in
                              ("created_at", "ticker", "oracle_price", "size", "rate", "payment", "funding_index"))
                       for row in rows):
                    raise RuntimeError("dYdX funding evidence has invalid rows")
                for row in rows:
                    numbers = [Decimal(row[k]) for k in ("oracle_price", "size", "rate", "payment", "funding_index")]
                    if any(not number.is_finite() for number in numbers) or numbers[0] <= 0:
                        raise RuntimeError("dYdX funding evidence has invalid amounts")
                keys = [(row["created_at_height"], row["perpetual_id"]) for row in rows]
                if len(set(keys)) != len(keys):
                    raise RuntimeError("dYdX funding evidence has duplicate payments")
                payments = sorted(rows, key=lambda row: (row["created_at_height"], row["perpetual_id"]))
                if seen_funding is not None and seen_funding != payments:
                    raise RuntimeError("dYdX funding payments changed during baseline")
                seen_funding = payments
                round_data["funding_evidence"] = {**funding, "payments": payments}
                # 当前接口不提供 funding 专用处理水位，False 必须原样传给 Host。
                round_data["funding_coverage_complete"] = False
                if self._baseline_stream_cursor() != cursor_before:
                    raise RuntimeError("dYdX private stream changed during funding query")
            observed_set = round_data["observed_numeric_ids"]
            fill_set = set(round_data["observed_fill_ids"])
            fills = round_data["fills"]
            open_orders = round_data["open_orders"]
            order_identities = round_data["observed_order_identities"]
            if seen_ids is not None and observed_set != seen_ids:
                raise RuntimeError("dYdX historical order identities changed during baseline")
            if seen_fill_ids is not None and fill_set != seen_fill_ids:
                raise RuntimeError("dYdX historical fills changed during baseline")
            if seen_fills is not None and fills != seen_fills:
                raise RuntimeError("dYdX fill reports changed during baseline")
            if seen_orders is not None and open_orders != seen_orders:
                raise RuntimeError("dYdX open orders changed during baseline")
            if seen_order_identities is not None and order_identities != seen_order_identities:
                raise RuntimeError("dYdX raw order identities changed during baseline")
            seen_ids, seen_fill_ids, seen_fills, seen_orders = observed_set, fill_set, fills, open_orders
            seen_order_identities = order_identities
            cursors.append(cursor_before)
            rounds.append(round_data)
            if index == 0:
                # 连续两轮间留出事件回调处理窗口，不将两次 REST 读取描述为原子操作。
                await asyncio.sleep(1.0)
                if self._baseline_stream_cursor() != cursor_before:
                    raise RuntimeError("dYdX private stream changed during baseline quiet window")

        evidence = {"account_fingerprint": self._edgepilot_account_fingerprint, "chain_id": "dydx-testnet-4",
                    "cursor_before": cursor_before, "cursor_after_first": cursors[0],
                    "cursor_after_second": cursors[1], "rounds": rounds,
                    "observed_numeric_ids": sorted(seen_ids or ()),
                    "observed_fill_ids": sorted(seen_fill_ids or ())}
        try:
            if self._edgepilot_confirm_baseline(evidence) is not True:
                raise RuntimeError("dYdX journal declined the account baseline")
            if self._baseline_stream_cursor() != cursor_before:
                raise RuntimeError("dYdX private stream changed after journal baseline")
            if any(round_data["open_order_count"] for round_data in rounds):
                raise RuntimeError("dYdX active order restoration is unavailable")
            reports = []
            if any(round_data["open_position_count"] for round_data in rounds):
                restore = getattr(self, "_edgepilot_restore_checkpoint", None)
                if restore is None:
                    raise RuntimeError("dYdX Nautilus position restoration is unavailable")
                if any(round_data.get("funding_coverage_complete") is not True for round_data in rounds):
                    raise RuntimeError("dYdX funding processing watermark is unavailable")
                if restore(evidence) is not True:
                    raise RuntimeError("dYdX Nautilus position restoration is unavailable")
                if self._baseline_stream_cursor() != cursor_before:
                    raise RuntimeError("dYdX private stream changed during checkpoint restoration")
                reports = self._verify_restored_positions(rounds)
            elif self._cache.positions_open():
                raise RuntimeError("dYdX flat account has unexpected cached positions")
            if self._pending_accepted_events or self._submitted_identities or self._cache.orders_open() or self._cache.orders_inflight():
                raise RuntimeError("dYdX restored checkpoint contains unresolved orders")
            if self._baseline_stream_cursor() != cursor_before:
                raise RuntimeError("dYdX private stream changed after checkpoint restoration")
        except Exception:
            # Host 可能已写入证据，必须同步使其失效，不能留下已放行标记。
            self._trip_stream_guard("dYdX flat baseline could not be finalized")
            raise
        self._flat_baseline_cursor = cursor_before
        mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=self.venue,
                                   report_id=UUID4(), ts_init=self._clock.timestamp_ns())
        mass.add_position_reports(reports)
        return mass

    def _verify_restored_positions(self, rounds: list[dict]) -> list[PositionStatusReport]:
        """核对两轮账户原始仓位、真实缓存事件与成交；不从快照构造仓位事件。"""
        first, second = rounds
        if first["open_positions"] != second["open_positions"]:
            raise RuntimeError("dYdX account positions changed during checkpoint restoration")
        raw_positions = first["open_positions"]
        fills = {fill["trade_id"]: fill for fill in first["fills"]}
        cached = self._cache.positions_open(account_id=self.account_id)
        if len(cached) != len(raw_positions) or len(fills) != len(first["fills"]):
            raise RuntimeError("dYdX checkpoint position count is inconsistent")
        by_market = {}
        for position in cached:
            instrument = self._cache.instrument(position.instrument_id)
            if instrument is None or position.instrument_id.venue != self.venue:
                raise RuntimeError("dYdX checkpoint instrument is unavailable")
            market = str(instrument.raw_symbol)
            if market in by_market:
                raise RuntimeError("dYdX checkpoint position ownership is ambiguous")
            by_market[market] = position
            for event in position.events:
                fill = fills.get(str(event.trade_id))
                if (fill is None or fill["venue_order_id"] != str(event.venue_order_id)
                        or fill["instrument_id"] != str(event.instrument_id)
                        or fill["side"] != order_side_to_str(event.order_side)
                        or Decimal(fill["quantity"]) != event.last_qty.as_decimal()
                        or Decimal(fill["price"]) != event.last_px.as_decimal()
                        or fill["commission"] != str(event.commission)
                        or fill["ts_event_ns"] != event.ts_event):
                    raise RuntimeError("dYdX checkpoint fill evidence is inconsistent")
        reports = []
        for raw in raw_positions:
            if not isinstance(raw, dict) or not {"market", "status", "side", "size"}.issubset(raw):
                raise RuntimeError("dYdX account position evidence is incomplete")
            position = by_market.pop(raw["market"], None)
            if (position is None or raw["status"] != "OPEN" or raw["side"] not in {"LONG", "SHORT"}
                    or Decimal(raw["size"]) != position.signed_decimal_qty()):
                raise RuntimeError("dYdX checkpoint and account position disagree")
            if (raw["side"] == "LONG") != (position.signed_decimal_qty() > 0):
                raise RuntimeError("dYdX checkpoint position direction disagrees")
            reports.append(PositionStatusReport(account_id=self.account_id, instrument_id=position.instrument_id,
                           position_side=position.side, quantity=position.quantity, report_id=UUID4(),
                           ts_last=self._clock.timestamp_ns(), ts_init=self._clock.timestamp_ns()))
        if by_market:
            raise RuntimeError("dYdX checkpoint contains unobserved positions")
        return reports

    def _validate_mass_status(self, mass: ExecutionMassStatus) -> None:
        # 当前 Indexer 会跨订单生命周期复用 venue ID，历史成交无法可靠分配。
        # 有成交或非零仓位时先阻断，不允许通用引擎推断成交或合成持仓。
        if mass.fill_reports or any(
            report.quantity.as_decimal() != 0
            for reports in mass.position_reports.values()
            for report in reports
        ):
            raise RuntimeError("dYdX startup reconciliation requires verified fill and position history")

        # 通用引擎会在对账结果最终确认前修改订单；暂不接受任何非空订单恢复。
        if mass.order_reports:
            raise RuntimeError("dYdX startup reconciliation requires verified order replay")
        if self._cache.orders_open() or self._cache.orders_inflight() or self._cache.positions_open():
            raise RuntimeError("dYdX startup reconciliation has unresolved cached exposure")

    async def generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacygenerate_fill_reports(command)
        """
        Generate fill reports for the configured subaccount.
        """
        if not self._wallet_address:
            raise RuntimeError("Cannot generate fill reports: wallet not initialized")

        self._log.debug(
            f"Requesting FillReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[FillReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_fill_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
                start_ns=getattr(getattr(command, "start", None), "value", None),
                end_ns=getattr(getattr(command, "end", None), "value", None),
                strict_demo=True,
            )

            for pyo3_report in pyo3_reports:
                report = FillReport.from_pyo3(pyo3_report)
                self._restore_report_identity(report)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except Exception as e:
            self._log_report_error(e, "FillReports")
            raise

        self._log_report_receipt(len(reports), "FillReport", LogLevel.INFO)

        return reports

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        if not getattr(self, "dydx_demo_reconciliation_guard", False):
            return await self._legacygenerate_position_status_reports(command)
        """
        Generate position status reports for the configured subaccount.
        """
        if not self._wallet_address:
            raise RuntimeError("Cannot generate position reports: wallet not initialized")

        self._log.debug(
            f"Requesting PositionStatusReports"
            f" {repr(command.instrument_id) if command.instrument_id else ''}"
            " ...",
        )

        reports: list[PositionStatusReport] = []

        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_position_status_reports(
                address=self._wallet_address,
                subaccount_number=self._subaccount,
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
                strict_demo=True,
            )

            for pyo3_report in pyo3_reports:
                report = PositionStatusReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.NORMAL)
                reports.append(report)
        except Exception as e:
            self._log_report_error(e, "PositionStatusReports")
            raise

        self._log_report_receipt(
            len(reports),
            "PositionStatusReport",
            command.log_receipt_level,
        )

        return reports
