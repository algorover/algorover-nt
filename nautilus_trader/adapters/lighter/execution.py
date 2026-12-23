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
Lighter execution client for the Python (Cython) ``TradingNode``.

Transactions are signed and sent by the Rust ``LighterHttpClient`` binding
(HTTP ``sendTx``, serialized nonces). Order, fill, position and account state
arrive on the authenticated account WebSocket streams; REST is used for
reconciliation and post-ack probes.
"""

from __future__ import annotations

import asyncio
import json
from collections import deque
from typing import Any

from nautilus_trader.adapters.lighter.config import LighterExecClientConfig
from nautilus_trader.adapters.lighter.constants import LIGHTER_ACCOUNT_STREAMS
from nautilus_trader.adapters.lighter.constants import LIGHTER_ERROR_INTEGRATOR_NOT_APPROVED
from nautilus_trader.adapters.lighter.constants import LIGHTER_VENUE
from nautilus_trader.adapters.lighter.ids import ClientOrderIndexCollisionError
from nautilus_trader.adapters.lighter.ids import LighterClientOrderIndexMap
from nautilus_trader.adapters.lighter.ids import derive_client_order_index
from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.datetime import dt_to_unix_nanos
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
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.data import OrderBookDeltas
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.events import AccountState
from nautilus_trader.model.functions import order_side_to_pyo3
from nautilus_trader.model.functions import order_type_to_pyo3
from nautilus_trader.model.functions import time_in_force_to_pyo3
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Price
from nautilus_trader.model.orders import Order


LIGHTER_SUPPORTED_ORDER_TYPES = frozenset(
    {
        OrderType.MARKET,
        OrderType.LIMIT,
        OrderType.STOP_MARKET,
        OrderType.STOP_LIMIT,
        OrderType.MARKET_IF_TOUCHED,
        OrderType.LIMIT_IF_TOUCHED,
    },
)
_TRIGGERABLE_TYPES = frozenset(
    {OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED, OrderType.STOP_MARKET},
)
_CONDITIONAL_MARKET_TYPES = frozenset({OrderType.STOP_MARKET, OrderType.MARKET_IF_TOUCHED})
_MARKET_TIME_IN_FORCES = frozenset({TimeInForce.GTC, TimeInForce.IOC})
_MAX_TRACKED_TRADE_IDS = 50_000
_TERMINAL_FILL_WAIT_SECS = 2.0


def lighter_order_denial_reason(order: Order) -> str | None:
    """
    Return a reason when ``order`` cannot be represented on Lighter, else ``None``.
    """
    if order.order_type not in LIGHTER_SUPPORTED_ORDER_TYPES:
        return f"UNSUPPORTED_ORDER_TYPE: {order.type_string()} is not supported by Lighter"
    if order.is_quote_quantity:
        return "UNSUPPORTED_QUOTE_QUANTITY: Lighter orders are sized in base units"
    if order.time_in_force == TimeInForce.FOK:
        return "UNSUPPORTED_TIME_IN_FORCE: Lighter has no fill-or-kill"
    if order.time_in_force in (TimeInForce.AT_THE_OPEN, TimeInForce.AT_THE_CLOSE):
        return f"UNSUPPORTED_TIME_IN_FORCE: {order.tif_string()}"
    # 与原生 nautilus_to_lighter_tif 保持一致，在本地拒绝而不是等原生下单报错。
    if order.order_type == OrderType.MARKET and order.time_in_force not in _MARKET_TIME_IN_FORCES:
        return (
            "UNSUPPORTED_TIME_IN_FORCE: Lighter MARKET orders support only GTC or IOC, "
            f"was {order.tif_string()}"
        )
    if order.order_type in _CONDITIONAL_MARKET_TYPES and order.time_in_force == TimeInForce.IOC:
        return (
            f"UNSUPPORTED_TIME_IN_FORCE: Lighter {order.type_string()} needs a trigger expiry; "
            "IOC is the post-trigger execution on the venue"
        )
    return None


def lighter_rejection_due_post_only(reason: str) -> bool:
    normalized = "".join(ch for ch in reason.lower() if ch.isalnum())
    return "postonly" in normalized or "postwouldexecute" in normalized


def lighter_app_error(event_info: str | None) -> str | None:
    """
    Extract the sequencer application error (``ae``) from a tx ``event_info`` JSON string.
    """
    if not event_info or not event_info.strip():
        return None
    try:
        value = json.loads(event_info)
    except (TypeError, ValueError):
        return None
    if isinstance(value, dict):
        error = value.get("ae")
        if isinstance(error, str) and error:
            return error
    return None


def best_prices_from_deltas(deltas: OrderBookDeltas) -> tuple[Price | None, Price | None]:
    """
    Return ``(best_bid, best_ask)`` from an order book snapshot.
    """
    best_bid: Price | None = None
    best_ask: Price | None = None
    for delta in deltas.deltas:
        if delta.action == BookAction.CLEAR or delta.order.size.as_double() <= 0:
            continue
        price = delta.order.price
        if delta.order.side == OrderSide.BUY:
            if best_bid is None or price > best_bid:
                best_bid = price
        elif delta.order.side == OrderSide.SELL and (best_ask is None or price < best_ask):
            best_ask = price
    return best_bid, best_ask


class LighterExecutionClient(LiveExecutionClient):
    """
    Lighter (zkLighter) perpetuals execution client for the Python ``TradingNode``.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.LighterHttpClient
        The Lighter HTTP client (credentials + signing).
    ws_client : nautilus_pyo3.LighterWebSocketClient
        The Lighter WebSocket client used for the account streams.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : LighterInstrumentProvider
        The instrument provider.
    config : LighterExecClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        ws_client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: LighterInstrumentProvider,
        config: LighterExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or LIGHTER_VENUE.value),
            venue=LIGHTER_VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=None,  # Unified margin; USDC collateral reported as a balance
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        self._config = config
        self._client = client
        self._ws_client = ws_client
        self._instrument_provider: LighterInstrumentProvider = instrument_provider

        self._account_index: int | None = client.account_index
        account_suffix = str(self._account_index) if self._account_index is not None else "000"
        self._set_account_id(AccountId(f"{self.id.value}-{account_suffix}"))

        environment = config.environment or nautilus_pyo3.LighterEnvironment.MAINNET
        self._log.info(f"config.environment={environment}", LogColor.BLUE)
        self._log.info(f"account_index={self._account_index}", LogColor.BLUE)
        self._log.info(
            f"config.market_order_slippage_bps={config.market_order_slippage_bps}",
            LogColor.BLUE,
        )
        self._log.info(
            f"config.integrator_attribution={config.integrator_attribution} "
            f"(submit_integrator_approval={config.submit_integrator_approval})",
            LogColor.BLUE,
        )

        self._cloid_map = LighterClientOrderIndexMap()
        self._accepted: set[ClientOrderId] = set()
        self._terminal: set[ClientOrderId] = set()
        self._processed_trade_ids: set[str] = set()
        self._processed_trade_order: deque[str] = deque()
        self._positions: dict[InstrumentId, PositionStatusReport] = {}
        self._positions_snapshot_ready = asyncio.Event()
        self._positions_snapshot_ts = 0
        self._last_account_state: AccountState | None = None
        self._streams_ready: dict[str, asyncio.Event] = {}
        self._account_state_ready = asyncio.Event()
        self._auth_refresh_task: asyncio.Task | None = None
        # 撤销终态先到时, 必须等待对应成交入账, 不能提前关闭订单丢掉迟到成交。
        self._pending_terminal: dict[ClientOrderId, OrderStatusReport] = {}
        self._fill_recovery_pending: set[ClientOrderId] = set()
        self._reconnect_task: asyncio.Task | None = None
        self._reconnecting = False
        self._pending_cancels: set[ClientOrderId] = set()

    # -- CONNECTION -------------------------------------------------------------------------------

    @property
    def lighter_instrument_provider(self) -> LighterInstrumentProvider:
        return self._instrument_provider

    def _cache_instruments(self) -> None:
        for pyo3_instrument in self._instrument_provider.instruments_pyo3():
            self._client.cache_instrument(pyo3_instrument)
            market_index = self._client.market_index(pyo3_instrument.id)
            if market_index is not None:
                self._ws_client.cache_instrument(market_index, pyo3_instrument)

    def _rebuild_client_order_index_map(self) -> int:
        orders = self._cache.orders(venue=self.venue)
        open_first = sorted(orders, key=lambda o: (o.is_closed, o.ts_init))
        return self._cloid_map.rebuild(o.client_order_id for o in open_first)

    async def _connect(self) -> None:
        if not self._client.has_credentials or self._account_index is None:
            raise RuntimeError(
                "Lighter execution client requires credentials: set private_key, account_index "
                "and api_key_index (or LIGHTER_[TESTNET_]API_SECRET / ACCOUNT_INDEX / "
                "API_KEY_INDEX)",
            )

        await self._instrument_provider.initialize()
        if self._instrument_provider.count == 0:
            await self._instrument_provider.load_all_async()
        self._cache_instruments()

        mapped = self._rebuild_client_order_index_map()
        if mapped:
            self._log.info(f"Rebuilt {mapped} Lighter client_order_index mapping(s)", LogColor.BLUE)

        next_nonce = await self._client.refresh_nonce()
        self._log.debug(f"Lighter next nonce {next_nonce}")

        await self._maybe_submit_integrator_approval()

        self._streams_ready = {name: asyncio.Event() for name in LIGHTER_ACCOUNT_STREAMS}
        self._account_state_ready = asyncio.Event()
        self._positions_snapshot_ready.clear()

        await self._ws_client.connect(self._loop, self._handle_msg)
        try:
            await self._ws_client.set_execution_context(
                nautilus_pyo3.AccountId(self.account_id.value),
                self._account_index,
            )
            await self._ws_client.subscribe_account_streams(
                self._account_index,
                self._client.auth_token(),
            )
            await self._await_account_streams(self._config.account_streams_timeout_secs)
        except BaseException:
            await self._ws_client.close()
            raise

        self._log.info(f"Connected to WebSocket {self._ws_client.url}", LogColor.BLUE)
        self._auth_refresh_task = self.create_task(self._auth_token_refresh_loop())

    async def _maybe_submit_integrator_approval(self) -> None:
        if not (self._config.integrator_attribution and self._config.submit_integrator_approval):
            self._log.info("Lighter integrator approval not submitted (disabled by config)")
            return
        try:
            tx_hash = await self._client.submit_integrator_approval()
        except ValueError as e:
            if LIGHTER_ERROR_INTEGRATOR_NOT_APPROVED in str(e):
                raise RuntimeError(
                    f"Lighter account is not integrator-approved; orders cannot be placed: {e}",
                ) from e
            # Approval is account-scoped and may already be in place
            self._log.error(f"Lighter integrator approval failed; continuing: {e}")
            return
        except RuntimeError as e:
            self._log.warning(f"Lighter integrator approval outcome unknown; continuing: {e}")
            return
        if tx_hash is None:
            self._log.warning("Lighter integrator approval skipped: API key is maker-only")
        else:
            self._log.info(f"Submitted zero-fee Lighter integrator approval tx_hash={tx_hash}")

    async def _await_account_streams(self, timeout_secs: float) -> None:
        waiters = [event.wait() for event in self._streams_ready.values()]
        waiters.append(self._account_state_ready.wait())
        waiters.append(self._positions_snapshot_ready.wait())
        try:
            await asyncio.wait_for(asyncio.gather(*waiters), timeout=timeout_secs)
        except TimeoutError as e:
            missing = [name for name, ev in self._streams_ready.items() if not ev.is_set()]
            if not self._account_state_ready.is_set():
                missing.append("account_state")
            if not self._positions_snapshot_ready.is_set():
                missing.append("complete_positions_snapshot")
            raise RuntimeError(
                f"Lighter account streams not ready after {timeout_secs}s: {missing}",
            ) from e
        # Event.wait 一旦被唤醒不会因后续 clear 撤销；返回前复核当前状态。
        if (
            not all(event.is_set() for event in self._streams_ready.values())
            or not self._account_state_ready.is_set()
            or not self._positions_snapshot_ready.is_set()
        ):
            raise RuntimeError("Lighter account streams invalidated before readiness completed")

    async def _auth_token_refresh_loop(self) -> None:
        interval = self._config.auth_token_refresh_mins * 60
        try:
            while True:
                await asyncio.sleep(interval)
                try:
                    await self._ws_client.subscribe_account_streams(
                        self._account_index,
                        self._client.auth_token(),
                    )
                    self._log.debug("Rotated Lighter account stream auth token")
                except Exception as e:
                    self._log.error(f"Failed to rotate Lighter auth token: {e}")
        except asyncio.CancelledError:
            pass

    async def _disconnect(self) -> None:
        self._positions_snapshot_ready.clear()
        if self._reconnect_task is not None:
            self._reconnect_task.cancel()
            self._reconnect_task = None
        if self._auth_refresh_task is not None:
            self._auth_refresh_task.cancel()
            self._auth_refresh_task = None
        await self._ws_client.close()
        self._log.info(f"Disconnected from WebSocket {self._ws_client.url}", LogColor.BLUE)

    # -- WEBSOCKET MESSAGES -----------------------------------------------------------------------

    def _handle_msg(self, msg: Any) -> None:
        try:
            if isinstance(msg, nautilus_pyo3.OrderStatusReport):
                self._handle_order_status_report(OrderStatusReport.from_pyo3(msg))
            elif isinstance(msg, nautilus_pyo3.FillReport):
                self._handle_fill_report(FillReport.from_pyo3(msg))
            elif isinstance(msg, nautilus_pyo3.AccountState):
                self._handle_account_state(AccountState.from_dict(msg.to_dict()))
            elif isinstance(msg, tuple) and msg:
                self._handle_control(msg)
            else:
                self._log.debug(f"Ignoring Lighter message {type(msg).__name__}")
        except Exception as e:
            self._log.exception("Error handling Lighter websocket message", e)

    def _handle_control(self, msg: tuple) -> None:
        kind = msg[0]
        if kind == "positions_snapshot":
            reports = [PositionStatusReport.from_pyo3(r) for r in msg[1]]
            self._apply_positions(reports, snapshot=True, complete=msg[2])
        elif kind == "positions_update":
            if not msg[2]:
                # 丢失任一增量后，旧快照也不再证明当前账户完整，等待新快照。
                self._positions_snapshot_ready.clear()
                return
            reports = [PositionStatusReport.from_pyo3(r) for r in msg[1]]
            self._apply_positions(reports, snapshot=False)
        elif kind == "account_stream_ready":
            event = self._streams_ready.get(msg[1])
            if event is not None:
                event.set()
        elif kind == "reconnected":
            # 原连接的 token/ready 不证明新连接已恢复; 确认新快照后才继续提交订单。
            self._reconnecting = True
            self._positions_snapshot_ready.clear()
            if self._reconnect_task is not None:
                self._reconnect_task.cancel()
            self._reconnect_task = self.create_task(self._recover_connection())
        else:
            self._log.debug(f"Ignoring Lighter control message {kind!r}")

    async def _recover_connection(self) -> None:
        """刷新鉴权并等待账户快照, 再补查断线期间的订单和成交。"""
        self._streams_ready = {name: asyncio.Event() for name in LIGHTER_ACCOUNT_STREAMS}
        self._account_state_ready.clear()
        self._positions_snapshot_ready.clear()
        try:
            await self._ws_client.subscribe_account_streams(
                self._account_index,
                self._client.auth_token(),
            )
            await self._await_account_streams(self._config.account_streams_timeout_secs)
            await self._reconcile_open_orders()
        except Exception as error:
            self._log.error(
                f"Lighter account recovery incomplete; new orders remain blocked: {error}"
            )
            return
        self._reconnecting = False

    def _apply_positions(
        self,
        reports: list[PositionStatusReport],
        snapshot: bool,
        complete: bool = False,
    ) -> None:
        if snapshot:
            self._positions.clear()
            # 仅原生层确认无遗漏的完整快照，才能把缺席标的解释为零仓位。
            self._positions_snapshot_ready.clear()
            if complete:
                self._positions_snapshot_ts = self._clock.timestamp_ns()
                self._positions_snapshot_ready.set()
        for report in reports:
            self._positions[report.instrument_id] = report

    def _handle_account_state(self, state: AccountState) -> None:
        self._last_account_state = state
        self.generate_account_state(
            balances=state.balances,
            margins=state.margins,
            reported=True,
            ts_event=state.ts_event,
        )
        self._account_state_ready.set()

    def _resolve_client_order_id(
        self,
        venue_order_id: VenueOrderId | None,
        client_order_id: ClientOrderId | None,
    ) -> ClientOrderId | None:
        if venue_order_id is not None:
            cached = self._cache.client_order_id(venue_order_id)
            if cached is not None:
                return cached
        if client_order_id is None:
            return None
        resolved = self._cloid_map.resolve(client_order_id)
        if resolved is not None:
            return resolved
        if self._cache.order(client_order_id) is not None:
            return client_order_id
        return None

    def _ensure_accepted(
        self,
        order: Order,
        venue_order_id: VenueOrderId | None,
        ts_event: int,
    ) -> None:
        if order.client_order_id in self._accepted:
            return
        if order.status not in (OrderStatus.SUBMITTED, OrderStatus.PENDING_UPDATE):
            if order.status != OrderStatus.INITIALIZED:
                self._accepted.add(order.client_order_id)
            return
        if venue_order_id is None:
            return
        self._accepted.add(order.client_order_id)
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=ts_event,
        )

    def _handle_order_status_report(self, report: OrderStatusReport) -> None:
        client_order_id = self._resolve_client_order_id(
            report.venue_order_id,
            report.client_order_id,
        )
        report.client_order_id = client_order_id
        order = self._cache.order(client_order_id) if client_order_id is not None else None
        if order is None:
            self._send_order_status_report(report)  # External order: engine reconciles
            return

        if client_order_id in self._terminal or order.is_closed:
            return

        status = report.order_status
        ts = report.ts_last
        if status in (
            OrderStatus.ACCEPTED,
            OrderStatus.PARTIALLY_FILLED,
            OrderStatus.FILLED,
            OrderStatus.PENDING_CANCEL,
            OrderStatus.PENDING_UPDATE,
        ):
            self._ensure_accepted(order, report.venue_order_id, ts)
            if report.filled_qty > order.filled_qty:
                self._schedule_fill_recovery(report)
        elif status == OrderStatus.TRIGGERED:
            self._ensure_accepted(order, report.venue_order_id, ts)
            if order.order_type in _TRIGGERABLE_TYPES:
                self.generate_order_triggered(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=report.venue_order_id,
                    ts_event=ts,
                )
        elif status == OrderStatus.REJECTED and order.client_order_id not in self._accepted:
            self._terminal.add(client_order_id)
            reason = report.cancel_reason or "Order rejected by Lighter"
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=reason,
                ts_event=ts,
                due_post_only=lighter_rejection_due_post_only(reason),
            )
            self._cloid_map.remove(client_order_id)
        elif status in (OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.REJECTED):
            self._ensure_accepted(order, report.venue_order_id, ts)
            if report.filled_qty > order.filled_qty:
                self._pending_terminal[client_order_id] = report
                self._schedule_fill_recovery(report)
            else:
                self._emit_terminal(order, report)

    def _schedule_fill_recovery(self, report: OrderStatusReport) -> None:
        """同一订单只保留一个补成交任务, 避免重复终态造成查询风暴。"""
        client_order_id = report.client_order_id
        if client_order_id is None or client_order_id in self._fill_recovery_pending:
            return
        self._fill_recovery_pending.add(client_order_id)
        self.create_task(self._finalize_after_fills(report))

    def _emit_terminal(self, order: Order, report: OrderStatusReport) -> None:
        self._pending_cancels.discard(order.client_order_id)
        if order.client_order_id in self._terminal or order.is_closed:
            return
        self._pending_terminal.pop(order.client_order_id, None)
        self._terminal.add(order.client_order_id)
        venue_order_id = report.venue_order_id or order.venue_order_id
        if report.order_status == OrderStatus.EXPIRED:
            self.generate_order_expired(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                ts_event=report.ts_last,
            )
        else:
            self.generate_order_canceled(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                ts_event=report.ts_last,
            )

    async def _finalize_after_fills(self, report: OrderStatusReport) -> None:
        client_order_id = report.client_order_id
        try:
            await self._recover_report_fills(report)
        finally:
            self._fill_recovery_pending.discard(client_order_id)

    async def _recover_report_fills(self, report: OrderStatusReport) -> None:
        client_order_id = report.client_order_id
        # 使用事件循环单调时钟, 避免测试时钟或系统时间回拨使等待无法结束。
        deadline = self._loop.time() + _TERMINAL_FILL_WAIT_SECS
        while self._loop.time() < deadline:
            order = self._cache.order(client_order_id)
            if order is None or order.is_closed or order.filled_qty >= report.filled_qty:
                break
            await asyncio.sleep(0.1)

        order = self._cache.order(client_order_id)
        if order is None or order.is_closed:
            return
        if order.filled_qty < report.filled_qty:
            await self._apply_missing_fills(order)
            order = self._cache.order(client_order_id)
            if order is None or order.is_closed:
                return
        if order.filled_qty < report.filled_qty:
            self._log.warning(
                f"Lighter fills incomplete for {client_order_id!r}; retaining unresolved order",
            )
            return
        terminal = self._pending_terminal.get(client_order_id)
        if terminal is not None:
            self._emit_terminal(order, terminal)

    async def _apply_missing_fills(self, order: Order) -> None:
        try:
            pyo3_reports = await self._client.request_fill_reports(
                nautilus_pyo3.AccountId(self.account_id.value),
                nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                order.ts_init,
                None,
                5,
            )
        except Exception as e:
            self._log.warning(f"Failed to fetch Lighter fills for {order.client_order_id!r}: {e}")
            return
        for pyo3_report in reversed(pyo3_reports):  # Oldest first
            report = FillReport.from_pyo3(pyo3_report)
            if order.venue_order_id is not None and report.venue_order_id != order.venue_order_id:
                continue
            self._handle_fill_report(report)

    def _remember_trade(self, trade_id: str) -> None:
        self._processed_trade_ids.add(trade_id)
        self._processed_trade_order.append(trade_id)
        while len(self._processed_trade_order) > _MAX_TRACKED_TRADE_IDS:
            self._processed_trade_ids.discard(self._processed_trade_order.popleft())

    def _handle_fill_report(self, report: FillReport) -> None:
        trade_id = report.trade_id.value
        if trade_id in self._processed_trade_ids:
            return

        client_order_id = self._resolve_client_order_id(
            report.venue_order_id,
            report.client_order_id,
        )
        report.client_order_id = client_order_id
        order = self._cache.order(client_order_id) if client_order_id is not None else None
        if order is None:
            self._remember_trade(trade_id)
            self._send_fill_report(report)  # External order fill
            return

        if order.is_closed:
            self._pending_cancels.discard(order.client_order_id)
            self._pending_terminal.pop(client_order_id, None)
            self._log.debug(f"Ignoring Lighter fill {trade_id} for closed {client_order_id!r}")
            return

        instrument = self._cache.instrument(order.instrument_id)
        if instrument is None:
            self._log.error(f"Cannot process fill: instrument {order.instrument_id} not cached")
            return

        self._remember_trade(trade_id)
        self._ensure_accepted(order, report.venue_order_id, report.ts_event)
        self.generate_order_filled(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=report.venue_order_id,
            venue_position_id=None,
            trade_id=report.trade_id,
            order_side=order.side,
            order_type=order.order_type,
            last_qty=report.last_qty,
            last_px=report.last_px,
            quote_currency=instrument.quote_currency,
            commission=report.commission,
            liquidity_side=report.liquidity_side,
            ts_event=report.ts_event,
        )
        terminal = self._pending_terminal.get(client_order_id)
        if terminal is not None:
            if order.is_closed:
                self._pending_terminal.pop(client_order_id, None)
            elif order.filled_qty >= terminal.filled_qty:
                self._emit_terminal(order, terminal)

    # -- COMMANDS ---------------------------------------------------------------------------------

    async def _reference_price(self, order: Order) -> Price | None:
        """
        Best far-side price for a MARKET order: cached quote, REST book, last trade.
        """
        quote = self._cache.quote_tick(order.instrument_id)
        if quote is not None:
            return quote.ask_price if order.side == OrderSide.BUY else quote.bid_price

        try:
            pyo3_deltas = await self._client.request_order_book_snapshot(
                nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                5,
            )
            best_bid, best_ask = best_prices_from_deltas(OrderBookDeltas.from_pyo3(pyo3_deltas))
            price = best_ask if order.side == OrderSide.BUY else best_bid
            if price is not None:
                return price
        except Exception as e:
            self._log.warning(f"Lighter book snapshot for {order.instrument_id} failed: {e}")

        trade = self._cache.trade_tick(order.instrument_id)
        return trade.price if trade is not None else None

    def _slippage_bps(self, params: dict | None) -> int:
        if params:
            value = params.get("market_order_slippage_bps")
            if value is not None:
                return int(value)
        return self._config.market_order_slippage_bps

    def _reject(self, order: Order, reason: str) -> None:
        self._terminal.add(order.client_order_id)
        self._cloid_map.remove(order.client_order_id)
        self.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
            due_post_only=lighter_rejection_due_post_only(reason),
        )

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        if order.is_closed:
            self._log.warning(f"Order {order} is already closed")
            return
        if self._reconnecting or not self._positions_snapshot_ready.is_set():
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason="ACCOUNT_STREAMS_NOT_READY: Lighter account recovery is incomplete",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if order.client_order_id in self._accepted or order.status != OrderStatus.INITIALIZED:
            # 重复分发不能重新发送交易; 原订单状态交给回报与对账继续推进。
            self._log.warning(
                f"Lighter order {order.client_order_id!r} already submitted; not resending"
            )
            return

        denial = lighter_order_denial_reason(order)
        if denial is not None:
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=denial,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        try:
            client_order_index = self._cloid_map.register(order.client_order_id)
        except ClientOrderIndexCollisionError as e:
            self._reject(order, str(e))
            return

        price: Price | None = order.price if order.has_price else None
        if order.order_type == OrderType.MARKET:
            price = await self._reference_price(order)
            if price is None:
                self._reject(
                    order,
                    f"No reference price for MARKET order on {order.instrument_id}: "
                    "subscribe to quotes or retry when the book is available",
                )
                return

        trigger_price = order.trigger_price if order.has_trigger_price else None
        expire_time_ns = (
            order.expire_time_ns
            if order.time_in_force == TimeInForce.GTD and order.expire_time_ns
            else None
        )

        # MARKET 的参考价格查询可能让出事件循环，发送前再次确认账户快照有效。
        if self._reconnecting or not self._positions_snapshot_ready.is_set():
            self._reject(order, "ACCOUNT_STREAMS_NOT_READY: Lighter account recovery is incomplete")
            return

        try:
            tx_hash = await self._client.submit_order(
                instrument_id=nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                client_order_index=client_order_index,
                order_side=order_side_to_pyo3(order.side),
                order_type=order_type_to_pyo3(order.order_type),
                quantity=nautilus_pyo3.Quantity.from_str(str(order.quantity)),
                time_in_force=time_in_force_to_pyo3(order.time_in_force),
                price=nautilus_pyo3.Price.from_str(str(price)) if price is not None else None,
                trigger_price=(
                    nautilus_pyo3.Price.from_str(str(trigger_price))
                    if trigger_price is not None
                    else None
                ),
                reduce_only=order.is_reduce_only,
                post_only=order.is_post_only,
                expire_time_ns=expire_time_ns,
                slippage_bps=self._slippage_bps(command.params),
            )
        except ValueError as e:
            self._reject(order, str(e))
            return
        except Exception as e:
            # Unknown outcome: keep SUBMITTED and let streams/reconciliation resolve it
            self._log.warning(
                f"Lighter submit outcome unknown for {order.client_order_id!r}: {e}; "
                "awaiting account stream / reconciliation",
            )
            self.create_task(self._probe_submission(order.client_order_id, None))
            return

        self._log.debug(f"Lighter CreateOrder accepted for {order.client_order_id!r}: {tx_hash}")
        self.create_task(self._probe_submission(order.client_order_id, tx_hash))

    async def _probe_submission(self, client_order_id: ClientOrderId, tx_hash: str | None) -> None:
        """
        Resolve an acknowledged create the account stream has not reported yet.
        """
        for _ in range(self._config.submit_probe_attempts):
            await asyncio.sleep(self._config.submit_probe_delay_secs)
            order = self._cache.order(client_order_id)
            if order is None or order.status != OrderStatus.SUBMITTED:
                return

            if tx_hash is not None:
                try:
                    status = await self._client.request_tx_status(tx_hash)
                except Exception as e:
                    self._log.debug(f"Lighter tx lookup failed for {client_order_id!r}: {e}")
                    status = None
                if status is not None:
                    app_error = lighter_app_error(status.get("event_info"))
                    if status.get("status") == "FAILED" or app_error:
                        order = self._cache.order(client_order_id)
                        if order is not None and order.status == OrderStatus.SUBMITTED:
                            detail = app_error or "transaction failed"
                            self._reject(
                                order,
                                f"Lighter sequencer rejected create tx {tx_hash}: {detail}",
                            )
                        return

            report = await self._lookup_order(order, None)
            if report is not None:
                self._handle_order_status_report(report)
                return

        self._log.warning(
            f"Lighter create outcome unresolved for {client_order_id!r}; "
            "retaining SUBMITTED for reconciliation",
        )

    async def _lookup_order(
        self,
        order: Order,
        venue_order_id: VenueOrderId | None,
        *,
        raise_on_error: bool = False,
    ) -> OrderStatusReport | None:
        voi = venue_order_id or order.venue_order_id
        try:
            pyo3_report = await self._client.request_order_status_report(
                nautilus_pyo3.AccountId(self.account_id.value),
                nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                nautilus_pyo3.VenueOrderId(voi.value) if voi is not None else None,
                None if voi is not None else self._client_order_index(order.client_order_id),
            )
        except Exception as e:
            if raise_on_error:
                raise
            self._log.debug(f"Lighter order lookup failed for {order.client_order_id!r}: {e}")
            return None
        if pyo3_report is None:
            return None
        report = OrderStatusReport.from_pyo3(pyo3_report)
        report.client_order_id = order.client_order_id
        return report

    def _client_order_index(self, client_order_id: ClientOrderId) -> int:
        index = self._cloid_map.index(client_order_id)
        return index if index is not None else derive_client_order_index(client_order_id)

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        # 没有实现原子 OCO/OTO, 不把括号单降级成独立交易。
        for order in command.order_list.orders:
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason="ORDER_LIST_NOT_SUPPORTED: Lighter grouped orders are unavailable",
                ts_event=self._clock.timestamp_ns(),
            )

    async def _modify_order(self, command: ModifyOrder) -> None:
        self.generate_order_modify_rejected(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=command.venue_order_id,
            reason="MODIFY_NOT_SUPPORTED: cancel and resubmit on Lighter",
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Cannot cancel: order {command.client_order_id!r} not found")
            return
        if order.strategy_id != command.strategy_id:
            self._log.error(f"Cannot cancel another strategy's order {command.client_order_id!r}")
            return
        await self._cancel(order, command.venue_order_id)

    async def _cancel(self, order: Order, venue_order_id: VenueOrderId | None) -> None:
        # 已发送撤单只有明确拒绝后才能再发; 未知结果只对账, 不重复产生交易。
        if order.client_order_id in self._pending_cancels:
            report = await self._lookup_order(order, venue_order_id)
            if report is not None:
                self._handle_order_status_report(report)
            return
        if order.is_closed:
            self._log.warning(f"Order {order.client_order_id!r} already closed, not canceling")
            return
        voi = venue_order_id or order.venue_order_id
        if voi is None:
            report = await self._lookup_order(order, None)
            voi = report.venue_order_id if report is not None else None
        if voi is None:
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=None,
                reason="Lighter venue order_index not yet known (await OrderAccepted)",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        # 查 venue ID 的 await 期间可能已有另一条撤单完成发送。
        if order.is_closed or order.client_order_id in self._pending_cancels:
            return
        self._pending_cancels.add(order.client_order_id)
        try:
            tx_hash = await self._client.cancel_order(
                nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                nautilus_pyo3.VenueOrderId(voi.value),
            )
        except ValueError as e:
            self._pending_cancels.discard(order.client_order_id)
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=voi,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
        except Exception as e:
            self._log.warning(
                f"Lighter cancel outcome unknown for {order.client_order_id!r}: {e}; "
                "awaiting account stream",
            )
            self.create_task(self._probe_cancel(order.client_order_id, None))
        else:
            self.create_task(self._probe_cancel(order.client_order_id, tx_hash))

    async def _probe_cancel(self, client_order_id: ClientOrderId, tx_hash: str | None) -> None:
        """只读确认撤单结果; 明确 sequencer 拒绝可解除未决, 未知结果不能重发。"""
        for _ in range(self._config.submit_probe_attempts):
            await asyncio.sleep(self._config.submit_probe_delay_secs)
            order = self._cache.order(client_order_id)
            if order is None or order.is_closed:
                self._pending_cancels.discard(client_order_id)
                return
            if client_order_id not in self._pending_cancels:
                return
            if tx_hash is not None:
                try:
                    status = await self._client.request_tx_status(tx_hash)
                except Exception as error:
                    self._log.debug(
                        f"Lighter cancel tx lookup failed for {client_order_id!r}: {error}"
                    )
                    status = None
                if status is not None:
                    app_error = lighter_app_error(status.get("event_info"))
                    if status.get("status") == "FAILED" or app_error:
                        self._pending_cancels.discard(client_order_id)
                        if not order.is_closed:
                            self.generate_order_cancel_rejected(
                                strategy_id=order.strategy_id,
                                instrument_id=order.instrument_id,
                                client_order_id=client_order_id,
                                venue_order_id=order.venue_order_id,
                                reason=f"Lighter sequencer rejected cancel: {app_error or 'transaction failed'}",
                                ts_event=self._clock.timestamp_ns(),
                            )
                        return
            report = await self._lookup_order(order, None)
            if report is not None:
                self._handle_order_status_report(report)
        self._log.warning(
            f"Lighter cancel outcome unresolved for {client_order_id!r}; retaining pending"
        )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        side = command.order_side if command.order_side != OrderSide.NO_ORDER_SIDE else None
        orders = self._cache.orders_open(
            venue=self.venue,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=side,
        )
        for order in orders:
            await self._cancel(order, None)

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _query_account(self, command: QueryAccount) -> None:
        if self._last_account_state is None:
            self._log.warning("No Lighter AccountState received yet")
            return
        state = self._last_account_state
        self.generate_account_state(
            balances=state.balances,
            margins=state.margins,
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )

    # -- RECONCILIATION ---------------------------------------------------------------------------

    def _reconciliation_instrument_ids(self) -> list[InstrumentId]:
        ids: set[InstrumentId] = {o.instrument_id for o in self._cache.orders(venue=self.venue)}
        ids.update(self._positions)
        load_ids = self._instrument_provider._load_ids_on_start or []
        for value in load_ids:
            ids.add(value if isinstance(value, InstrumentId) else InstrumentId.from_str(value))
        return sorted(
            (i for i in ids if self._instrument_provider.market_index(i) is not None),
            key=lambda i: i.value,
        )

    def _translate_report(self, report: OrderStatusReport) -> OrderStatusReport:
        report.client_order_id = self._resolve_client_order_id(
            report.venue_order_id,
            report.client_order_id,
        )
        return report

    async def _reconcile_open_orders(self) -> None:
        # 断线期间订单可能已成交或撤销, 单看当前挂单列表会漏掉终态。
        orders = [
            order
            for order in self._cache.orders(venue=self.venue)
            if not order.is_closed and order.status != OrderStatus.INITIALIZED
        ]
        for order in orders:
            report = await self._lookup_order(order, None, raise_on_error=True)
            if report is None:
                continue  # 未查到不等于已撤销, 继续保留缓存状态。
            if report.filled_qty > order.filled_qty:
                await self._apply_missing_fills(order)
            self._handle_order_status_report(report)
            # 快照已到不代表成交已补齐, 防止在仓位账本仍不完整时开放新单。
            if report.filled_qty > order.filled_qty:
                raise RuntimeError(f"Unresolved fills after reconnect for {order.client_order_id}")

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        if command.instrument_id is None:
            self._log.warning("Lighter order lookup requires instrument_id")
            return None
        if command.client_order_id is None and command.venue_order_id is None:
            self._log.warning("Lighter order lookup requires client_order_id or venue_order_id")
            return None
        try:
            voi = command.venue_order_id
            pyo3_report = await self._client.request_order_status_report(
                nautilus_pyo3.AccountId(self.account_id.value),
                nautilus_pyo3.InstrumentId.from_str(command.instrument_id.value),
                nautilus_pyo3.VenueOrderId(voi.value) if voi is not None else None,
                (
                    self._client_order_index(command.client_order_id)
                    if voi is None and command.client_order_id is not None
                    else None
                ),
            )
            if pyo3_report is None:
                return None
            report = self._translate_report(OrderStatusReport.from_pyo3(pyo3_report))
            if report.client_order_id is None and command.client_order_id is not None:
                report.client_order_id = command.client_order_id
            return report
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "OrderStatusReport")
            return None

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        instrument_ids = (
            [command.instrument_id]
            if command.instrument_id is not None
            else self._reconciliation_instrument_ids()
        )
        if not instrument_ids:
            return []
        try:
            pyo3_reports = await self._client.request_order_status_reports(
                nautilus_pyo3.AccountId(self.account_id.value),
                [nautilus_pyo3.InstrumentId.from_str(i.value) for i in instrument_ids],
                command.open_only,
                dt_to_unix_nanos(command.start) if command.start is not None else None,
                dt_to_unix_nanos(command.end) if command.end is not None else None,
            )
            reports = [self._translate_report(OrderStatusReport.from_pyo3(r)) for r in pyo3_reports]
            # 引擎按订单插入序重放；ts_init 是本次请求时刻，不能代表历史时间。
            reports.sort(key=lambda r: (r.ts_accepted, r.venue_order_id.value))
            self._log_report_receipt(
                len(reports),
                "OrderStatusReport",
                getattr(command, "log_receipt_level", LogLevel.INFO),
                "Generated",
            )
            return reports
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "OrderStatusReports")
            return []

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        try:
            pyo3_reports = await self._client.request_fill_reports(
                nautilus_pyo3.AccountId(self.account_id.value),
                (
                    nautilus_pyo3.InstrumentId.from_str(command.instrument_id.value)
                    if command.instrument_id is not None
                    else None
                ),
                dt_to_unix_nanos(command.start) if command.start is not None else None,
                dt_to_unix_nanos(command.end) if command.end is not None else None,
            )
            reports: list[FillReport] = []
            for pyo3_report in pyo3_reports:
                report = FillReport.from_pyo3(pyo3_report)
                if (
                    command.venue_order_id is not None
                    and report.venue_order_id != command.venue_order_id
                ):
                    continue
                report.client_order_id = self._resolve_client_order_id(
                    report.venue_order_id,
                    report.client_order_id,
                )
                reports.append(report)
            # 不依赖 REST 分页或返回方向，同一时间用成交 ID 保持确定性。
            reports.sort(key=lambda r: (r.ts_event, r.trade_id.value))
            self._log_report_receipt(
                len(reports),
                "FillReport",
                getattr(command, "log_receipt_level", LogLevel.INFO),
            )
            return reports
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "FillReports")
            return []

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        if not self._positions_snapshot_ready.is_set():
            raise RuntimeError("Lighter complete position snapshot is not available")
        instrument_ids = (
            [command.instrument_id]
            if command.instrument_id is not None
            else sorted(
                set(self._instrument_provider.get_all()) | set(self._positions),
                key=lambda i: i.value,
            )
        )
        reports = []
        for instrument_id in instrument_ids:
            report = self._positions.get(instrument_id)
            if report is None:
                instrument = self._instrument_provider.find(instrument_id)
                if (
                    instrument is None
                    or self._instrument_provider.market_index(instrument_id) is None
                ):
                    raise RuntimeError(
                        f"Lighter position instrument is not loaded: {instrument_id}"
                    )
                # 空列表是“未报告”，不能让启动对账跳过交易所已确认的空仓。
                report = PositionStatusReport(
                    account_id=self.account_id,
                    instrument_id=instrument_id,
                    position_side=PositionSide.FLAT,
                    quantity=instrument.make_qty(0),
                    report_id=UUID4(),
                    ts_last=self._positions_snapshot_ts,
                    ts_init=self._clock.timestamp_ns(),
                )
            reports.append(report)
        self._log_report_receipt(
            len(reports),
            "PositionStatusReport",
            getattr(command, "log_receipt_level", LogLevel.INFO),
        )
        return reports
