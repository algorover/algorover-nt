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

import asyncio
from collections import OrderedDict
from typing import Any

from nautilus_trader.adapters.deribit.config import DeribitExecClientConfig
from nautilus_trader.adapters.deribit.constants import DERIBIT_EXECUTION_SESSION_NAME
from nautilus_trader.adapters.deribit.constants import DERIBIT_VENUE
from nautilus_trader.adapters.deribit.providers import DeribitInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.common.enums import LogLevel
from nautilus_trader.common.secure import mask_api_key
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.nautilus_pyo3 import DeribitEnvironment
from nautilus_trader.execution.messages import BatchCancelOrders
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import QueryAccount
from nautilus_trader.execution.messages import QueryOrder
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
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
from nautilus_trader.model.events import OrderCancelRejected
from nautilus_trader.model.events import OrderExpired
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.events import OrderModifyRejected
from nautilus_trader.model.events import OrderRejected
from nautilus_trader.model.events import OrderUpdated
from nautilus_trader.model.functions import order_side_to_pyo3
from nautilus_trader.model.functions import order_type_to_pyo3
from nautilus_trader.model.functions import time_in_force_to_pyo3
from nautilus_trader.model.functions import trigger_type_to_pyo3
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId


# AlgoRover: (venue order id, trade id) pairs already turned into fills, oldest dropped first.
# Same bound as upstream ``emitted_trades`` (805927808b74, Fix Deribit duplicate fill emission).
_EMITTED_TRADES_LIMIT = 10_000

# AlgoRover: Deribit applies time in force to limit-style orders only and rejects the parameter on
# market-style orders (the native execution client omits it the same way, ``crates/adapters/deribit/src/execution.rs``).
_NO_TIME_IN_FORCE = frozenset({OrderType.MARKET, OrderType.STOP_MARKET, OrderType.MARKET_IF_TOUCHED})


def _venue_time_in_force(order: Any) -> Any:
    if order.order_type in _NO_TIME_IN_FORCE or not order.time_in_force:
        return None
    return time_in_force_to_pyo3(order.time_in_force)


class DeribitExecutionClient(LiveExecutionClient):
    """
    Provides an execution client for the Deribit cryptocurrency exchange.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    http_client : nautilus_pyo3.DeribitHttpClient
        The Deribit HTTP client for REST API operations.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : DeribitInstrumentProvider
        The instrument provider.
    config : DeribitExecClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        http_client: nautilus_pyo3.DeribitHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: DeribitInstrumentProvider,
        config: DeribitExecClientConfig,
        name: str | None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or DERIBIT_VENUE.value),
            venue=DERIBIT_VENUE,
            oms_type=OmsType.NETTING,
            instrument_provider=instrument_provider,
            account_type=AccountType.MARGIN,
            base_currency=None,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        self._instrument_provider: DeribitInstrumentProvider = instrument_provider
        self._emitted_trades: OrderedDict[tuple[str, str], None] = OrderedDict()

        # Configuration
        self._config = config
        product_types = (
            [i.name.upper() for i in config.product_types] if config.product_types else None
        )
        environment = config.environment or DeribitEnvironment.MAINNET
        self._log.info(f"config.product_types={product_types}", LogColor.BLUE)
        self._log.info(f"config.environment={environment}", LogColor.BLUE)
        self._log.info(f"{config.http_timeout_secs=}", LogColor.BLUE)
        self._log.info(f"{config.max_retries=}", LogColor.BLUE)
        self._log.info(f"{config.retry_delay_initial_ms=}", LogColor.BLUE)
        self._log.info(f"{config.retry_delay_max_ms=}", LogColor.BLUE)

        # Set account ID
        account_id = AccountId(f"{name or DERIBIT_VENUE.value}-master")
        self._set_account_id(account_id)

        self.pyo3_account_id = nautilus_pyo3.AccountId(account_id.value)
        self._http_client = http_client
        self._ws_client = nautilus_pyo3.DeribitWebSocketClient.with_credentials(
            environment=environment,
            api_key=config.api_key,
            api_secret=config.api_secret,
            account_id=self.pyo3_account_id,
            proxy_url=config.proxy_url,
        )

        if config.api_key:
            masked_key = mask_api_key(config.api_key)
            self._log.info(f"REST API key {masked_key}", LogColor.BLUE)

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()

        # Get PyO3 instruments for WebSocket cache (needed for order routing)
        # Must use instruments_pyo3() as the WebSocket client expects PyO3 types with type_str
        instruments = self._instrument_provider.instruments_pyo3()
        # HTTP 对账独立于行情客户端的连接顺序;该列表保留全部已加载产品定义。
        self._http_client.cache_instruments(instruments)
        self._log.info(f"Caching {len(instruments)} instruments for WebSocket")

        # Connect WebSocket with instruments and callback dispatch
        self._log.info("Connecting WebSocket for execution...")
        await self._ws_client.connect(
            loop_=self._loop,
            instruments=instruments,
            callback=self._handle_ws_message,
        )

        # Authenticate for private operations (buy/sell/edit/cancel)
        self._log.info("Authenticating WebSocket session...")
        await self._ws_client.authenticate_session(DERIBIT_EXECUTION_SESSION_NAME)

        # Wait for authentication to complete (30 second timeout)
        await self._ws_client.wait_until_active(timeout_secs=30.0)
        self._log.info("WebSocket authenticated", LogColor.BLUE)

        await self._ws_client.subscribe_user_orders()
        await self._ws_client.subscribe_user_trades()
        await self._ws_client.subscribe_user_portfolio()
        self._log.info("Subscribed to user order, trade, and portfolio updates", LogColor.BLUE)

        # Fetch initial account state
        try:
            account_state = await self._http_client.request_account_state(
                self.pyo3_account_id,
            )
            self._handle_account_state(account_state)
            self._log.info("Received initial account state", LogColor.BLUE)
        except Exception as e:
            self._log.error(f"Failed to fetch initial account state: {e}")

    async def _disconnect(self) -> None:
        if self._ws_client:
            await self._ws_client.close()

    @staticmethod
    def _matches_order_report(report, client_order_id, venue_order_id) -> bool:
        # 交易所单号优先;label 缺失允许按单号恢复,非空冲突必须保留未知。
        if venue_order_id is not None:
            if str(report.venue_order_id) != str(venue_order_id):
                return False
            if (client_order_id is not None and report.client_order_id is not None
                    and str(report.client_order_id) != str(client_order_id)):
                raise RuntimeError("Deribit order identity conflict")
            return True
        return (client_order_id is not None and report.client_order_id is not None
                and str(report.client_order_id) == str(client_order_id))

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        # AlgoRover: the engine settles an unresolved order through this lookup, after a restart by
        # client order id only (Deribit ``label``). Open orders are read first, then the instrument's
        # 近期单笔查询优先;归档只保留有成交的订单,因此任何窗口查无都保持未知。
        client_order_id = command.client_order_id
        venue_order_id = command.venue_order_id
        if venue_order_id is None and client_order_id is not None:
            venue_order_id = self._cache.venue_order_id(client_order_id)
        instrument_id = command.instrument_id
        if instrument_id is None and client_order_id is not None:
            order = self._cache.order(client_order_id)
            instrument_id = order.instrument_id if order is not None else None
        if instrument_id is None or (client_order_id is None and venue_order_id is None):
            self._log.warning(
                f"Cannot query order without an instrument and an order id: "
                f"client_order_id={client_order_id}, venue_order_id={venue_order_id}",
            )
            return None

        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(instrument_id.value)
        if venue_order_id is not None:
            recent = await self._http_client.request_order_status_report(
                account_id=self.pyo3_account_id, instrument_id=pyo3_instrument_id,
                venue_order_id=venue_order_id.value,
            )
            if recent is not None:
                report = OrderStatusReport.from_pyo3(recent)
                if not self._matches_order_report(report, client_order_id, venue_order_id):
                    raise RuntimeError("Deribit order identity mismatch")
                return report
        for open_only in (True, False):
            pyo3_reports = await self._http_client.request_order_status_reports(
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
                start=None,
                end=None,
                open_only=open_only,
            )
            for pyo3_report in pyo3_reports:
                report = OrderStatusReport.from_pyo3(pyo3_report)
                if self._matches_order_report(report, client_order_id, venue_order_id):
                    return report
        # 归档不保留较早的完全未成交撤单;查无不能证明订单不存在。
        raise RuntimeError("Deribit order state unknown: no record in available history")

    async def _orders_needing_history(self, scope, open_ids, start):
        # 当前挂单已核对; 未发送订单和已完全归账终态无需重查, 撤单等终态仍可能漏成交。
        candidates = [order for order in self._cache.orders(venue=DERIBIT_VENUE)
                      if str(order.instrument_id) in scope
                      and (order.venue_order_id is not None or order.status not in {
                          OrderStatus.INITIALIZED, OrderStatus.DENIED, OrderStatus.REJECTED})
                      and not (order.is_closed and order.filled_qty == order.quantity)
                      and (not order.is_closed or start is None or order.ts_last >= start)
                      and (order.venue_order_id is None or str(order.venue_order_id) not in open_ids)]
        recent_reports, history_ids, pending_orders = [], set(), []
        for order in candidates:
            recent = None
            if order.venue_order_id is not None:
                recent = await self._http_client.request_order_status_report(
                    account_id=self.pyo3_account_id,
                    instrument_id=nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value),
                    venue_order_id=order.venue_order_id.value)
            if recent is not None:
                if not self._matches_order_report(recent, order.client_order_id, order.venue_order_id):
                    raise RuntimeError("Deribit order identity mismatch")
                recent_reports.append(recent)
            else:
                history_ids.add(str(order.instrument_id))
                pending_orders.append((order.client_order_id, order.venue_order_id))
        return recent_reports, history_ids, pending_orders

    async def _scoped_order_reports(self, command, scope, start, end):
        # 当前全账户挂单与历史恢复分工明确, 每轮同标的归档合并查询一次。
        reports = list(await self._http_client.request_order_status_reports(
            account_id=self.pyo3_account_id, instrument_id=None, start=None, end=None, open_only=True))
        if command.open_only:
            return reports
        if self.reconciliation_active:
            history_ids, pending_orders = set(scope), []
        else:
            recent, history_ids, pending_orders = await self._orders_needing_history(
                scope, {str(r.venue_order_id) for r in reports}, start)
            reports.extend(recent)
        for value in sorted(history_ids):
            reports.extend(await self._http_client.request_order_status_reports(
                account_id=self.pyo3_account_id, instrument_id=nautilus_pyo3.InstrumentId.from_str(value),
                start=start, end=end, open_only=False))
        for client_id, venue_id in pending_orders:
            if not any(self._matches_order_report(r, client_id, venue_id) for r in reports):
                raise RuntimeError("Deribit order state unknown: incomplete periodic history")
        return reports

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        reports: list[OrderStatusReport] = []
        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            # command.start/end are pandas Timestamps, convert to nanoseconds
            start = command.start.value if command.start else None
            end = command.end.value if command.end else None

            scope = self._config.report_instrument_ids
            if command.instrument_id is None and scope is not None:
                pyo3_reports = await self._scoped_order_reports(command, scope, start, end)
            else:
                pyo3_reports = await self._http_client.request_order_status_reports(
                    account_id=self.pyo3_account_id, instrument_id=pyo3_instrument_id,
                    start=start, end=end, open_only=command.open_only)

            latest = {}
            for pyo3_report in pyo3_reports:
                report = OrderStatusReport.from_pyo3(pyo3_report)
                previous = latest.get(report.venue_order_id)
                # 两次读取间可能成交;按更新时间及累计成交量选新报告,同值保留当前挂单。
                if previous is None or (report.ts_last, report.filled_qty) > (previous.ts_last, previous.filled_qty):
                    latest[report.venue_order_id] = report
            reports = list(latest.values())
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "OrderStatusReports")
            # 让 Runtime 将本轮标为不健康,保留此前可信的仓位和订单。
            raise

        self._log_report_receipt(
            len(reports),
            "OrderStatusReport",
            command.log_receipt_level,
        )

        return reports

    async def generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        reports: list[FillReport] = []
        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            # command.start/end are pandas Timestamps, convert to nanoseconds
            start = command.start.value if command.start else None
            end = command.end.value if command.end else None

            scope = self._config.report_instrument_ids
            ids = ([nautilus_pyo3.InstrumentId.from_str(value) for value in scope]
                   if command.instrument_id is None and scope is not None else [pyo3_instrument_id])
            pyo3_reports = []
            for value in ids:
                pyo3_reports.extend(await self._http_client.request_fill_reports(
                    account_id=self.pyo3_account_id, instrument_id=value, start=start, end=end))

            for pyo3_report in pyo3_reports:
                report = FillReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.MAGENTA)
                reports.append(report)
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "FillReports")
            # 让 Runtime 将本轮标为不健康,保留此前可信的仓位和订单。
            raise

        self._log_report_receipt(len(reports), "FillReport", LogLevel.INFO)

        return reports

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        reports: list[PositionStatusReport] = []
        try:
            pyo3_instrument_id = None

            if command.instrument_id:
                pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                    command.instrument_id.value,
                )

            pyo3_reports = await self._http_client.request_position_status_reports(
                account_id=self.pyo3_account_id,
                instrument_id=pyo3_instrument_id,
            )

            for pyo3_report in pyo3_reports:
                report = PositionStatusReport.from_pyo3(pyo3_report)
                self._log.debug(f"Received {report}", LogColor.MAGENTA)
                reports.append(report)
        except (asyncio.CancelledError, Exception) as e:
            self._log_report_error(e, "PositionStatusReports")
            # 让 Runtime 将本轮标为不健康,保留此前可信的仓位和订单。
            raise

        self._log_report_receipt(
            len(reports),
            "PositionStatusReport",
            command.log_receipt_level,
        )

        return reports

    async def _query_account(self, command: QueryAccount) -> None:
        self._log.debug(f"Querying account state: {command}")
        try:
            account_state = await self._http_client.request_account_state(
                self.pyo3_account_id,
            )
            self._handle_account_state(account_state)
        except Exception as e:
            self._log.error(f"Failed to query account state: {e}")

    async def _query_order(self, command: QueryOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Order not found: {command.client_order_id}")
            return

        if order.venue_order_id is None:
            self._log.error(f"Cannot query order without venue_order_id: {command.client_order_id}")
            return

        pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
        pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
        pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)

        try:
            self._log.info(
                f"Querying order {order.client_order_id} (venue: {order.venue_order_id})",
            )

            await self._ws_client.query_order(
                order_id=order.venue_order_id.value,
                client_order_id=pyo3_client_order_id,
                trader_id=pyo3_trader_id,
                strategy_id=pyo3_strategy_id,
                instrument_id=pyo3_instrument_id,
            )
        except Exception as e:
            self._log.error(f"Failed to query order: {e}")

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order

        if order.is_closed:
            self._log.warning(f"Cannot submit already closed order: {order}")
            return

        pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
        pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
        pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)
        pyo3_order_type = order_type_to_pyo3(order.order_type)
        pyo3_quantity = nautilus_pyo3.Quantity.from_str(str(order.quantity))
        pyo3_price = nautilus_pyo3.Price.from_str(str(order.price)) if order.has_price else None
        pyo3_time_in_force = _venue_time_in_force(order)

        try:
            self.generate_order_submitted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                ts_event=self._clock.timestamp_ns(),
            )

            pyo3_order_side = order_side_to_pyo3(order.side)
            pyo3_trigger_price = (
                nautilus_pyo3.Price.from_str(str(order.trigger_price))
                if order.has_trigger_price
                else None
            )
            pyo3_trigger_type = (
                trigger_type_to_pyo3(order.trigger_type) if order.has_trigger_price else None
            )
            await self._ws_client.submit_order(
                order_side=pyo3_order_side,
                quantity=pyo3_quantity,
                order_type=pyo3_order_type,
                client_order_id=pyo3_client_order_id,
                trader_id=pyo3_trader_id,
                strategy_id=pyo3_strategy_id,
                instrument_id=pyo3_instrument_id,
                price=pyo3_price,
                time_in_force=pyo3_time_in_force,
                post_only=order.is_post_only,
                reduce_only=order.is_reduce_only,
                trigger_price=pyo3_trigger_price,
                trigger_type=pyo3_trigger_type,
            )
        except Exception as e:
            self._log.error(f"Failed to submit order: {e}")
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        order_list = command.order_list

        if not order_list.orders:
            self._log.debug("submit_order_list called with empty order list")
            return

        self._log.info(
            f"Submitting order list {order_list.id} with {len(order_list.orders)} orders "
            f"for instrument={command.instrument_id}",
        )

        # Deribit doesn't have native batch order submission
        # Loop through and submit each order individually
        for order in order_list.orders:
            if order.is_closed:
                self._log.warning(f"Skipping closed order: {order.client_order_id}")
                continue

            pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
            pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
            pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
            pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)
            pyo3_order_type = order_type_to_pyo3(order.order_type)
            pyo3_quantity = nautilus_pyo3.Quantity.from_str(str(order.quantity))
            pyo3_price = nautilus_pyo3.Price.from_str(str(order.price)) if order.has_price else None

            pyo3_time_in_force = _venue_time_in_force(order)

            try:
                # Generate OrderSubmitted event first
                self.generate_order_submitted(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

                pyo3_order_side = order_side_to_pyo3(order.side)
                pyo3_trigger_price = (
                    nautilus_pyo3.Price.from_str(str(order.trigger_price))
                    if order.has_trigger_price
                    else None
                )
                pyo3_trigger_type = (
                    trigger_type_to_pyo3(order.trigger_type) if order.has_trigger_price else None
                )
                self._log.info(
                    f"Submitting order from list: {order.client_order_id} "
                    f"({order.side.name} {order.quantity}, "
                    f"price={pyo3_price}, trigger_price={pyo3_trigger_price})",
                )
                await self._ws_client.submit_order(
                    order_side=pyo3_order_side,
                    quantity=pyo3_quantity,
                    order_type=pyo3_order_type,
                    client_order_id=pyo3_client_order_id,
                    trader_id=pyo3_trader_id,
                    strategy_id=pyo3_strategy_id,
                    instrument_id=pyo3_instrument_id,
                    price=pyo3_price,
                    time_in_force=pyo3_time_in_force,
                    post_only=order.is_post_only,
                    reduce_only=order.is_reduce_only,
                    trigger_price=pyo3_trigger_price,
                    trigger_type=pyo3_trigger_type,
                )
            except Exception as e:
                self._log.error(f"Failed to submit order from list: {e}")
                self.generate_order_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason=str(e),
                    ts_event=self._clock.timestamp_ns(),
                )

    async def _modify_order(self, command: ModifyOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Order not found: {command.client_order_id}")
            self.generate_order_modify_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=f"Order not found: {command.client_order_id}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if order.venue_order_id is None:
            self._log.error(
                f"Cannot modify order without venue_order_id: {command.client_order_id}",
            )
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=None,
                reason=f"Cannot modify order without venue_order_id: {command.client_order_id}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
        pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
        pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)

        try:
            # 止损市价没有限价;数量和触发价分别保留原值,转换失败也生成明确拒绝事件。
            price = command.price if command.price is not None else (order.price if order.has_price else None)
            quantity = command.quantity if command.quantity is not None else order.quantity
            trigger_price = (command.trigger_price if command.trigger_price is not None
                             else (order.trigger_price if order.has_trigger_price else None))
            pyo3_quantity = nautilus_pyo3.Quantity.from_str(str(quantity))
            pyo3_price = nautilus_pyo3.Price.from_str(str(price)) if price is not None else None
            pyo3_trigger = nautilus_pyo3.Price.from_str(str(trigger_price)) if trigger_price is not None else None
            self._log.info(
                f"Modifying order {order.client_order_id} (venue: {order.venue_order_id}) "
                f"to price={price} qty={quantity}",
            )

            await self._ws_client.modify_order(
                order_id=order.venue_order_id.value,
                quantity=pyo3_quantity,
                price=pyo3_price,
                trigger_price=pyo3_trigger,
                client_order_id=pyo3_client_order_id,
                trader_id=pyo3_trader_id,
                strategy_id=pyo3_strategy_id,
                instrument_id=pyo3_instrument_id,
            )
        except Exception as e:
            self._log.error(f"Failed to modify order: {e}")
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _cancel_order(self, command: CancelOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is None:
            self._log.error(f"Order not found: {command.client_order_id}")
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=command.venue_order_id,
                reason=f"Order not found: {command.client_order_id}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if order.venue_order_id is None:
            self._log.error(
                f"Cannot cancel order without venue_order_id: {command.client_order_id}",
            )
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=None,
                reason=f"Cannot cancel order without venue_order_id: {command.client_order_id}",
                ts_event=self._clock.timestamp_ns(),
            )
            return

        pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
        pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
        pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)

        try:
            self._log.info(
                f"Canceling order {order.client_order_id} (venue: {order.venue_order_id})",
            )

            await self._ws_client.cancel_order(
                order_id=order.venue_order_id.value,
                client_order_id=pyo3_client_order_id,
                trader_id=pyo3_trader_id,
                strategy_id=pyo3_strategy_id,
                instrument_id=pyo3_instrument_id,
            )
        except Exception as e:
            self._log.error(f"Failed to cancel order: {e}")
            self.generate_order_cancel_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        # If specific side requested, cancel orders individually (Deribit API doesn't support side filtering)
        if command.order_side != OrderSide.NO_ORDER_SIDE:
            open_orders = self._cache.orders_open(
                instrument_id=command.instrument_id,
                side=command.order_side,
            )

            if not open_orders:
                self._log.debug(
                    f"No open {command.order_side.name} orders to cancel for {command.instrument_id}",
                )
                return

            self._log.info(
                f"Cancelling {len(open_orders)} {command.order_side.name} orders "
                f"for {command.instrument_id} (side-filtered)",
            )

            for order in open_orders:
                if order.venue_order_id is None:
                    self._log.warning(
                        f"Cannot cancel order {order.client_order_id} - no venue_order_id",
                    )
                    continue

                try:
                    pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
                    pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
                    pyo3_order_instrument_id = nautilus_pyo3.InstrumentId.from_str(
                        order.instrument_id.value,
                    )
                    pyo3_client_order_id = nautilus_pyo3.ClientOrderId.from_str(
                        order.client_order_id.value,
                    )

                    await self._ws_client.cancel_order(
                        order_id=order.venue_order_id.value,
                        client_order_id=pyo3_client_order_id,
                        trader_id=pyo3_trader_id,
                        strategy_id=pyo3_strategy_id,
                        instrument_id=pyo3_order_instrument_id,
                    )
                except Exception as e:
                    self._log.error(
                        f"Failed to cancel order {order.client_order_id}: {e}",
                    )
                    self.generate_order_cancel_rejected(
                        strategy_id=order.strategy_id,
                        instrument_id=order.instrument_id,
                        client_order_id=order.client_order_id,
                        venue_order_id=order.venue_order_id,
                        reason=str(e),
                        ts_event=self._clock.timestamp_ns(),
                    )
            return

        # No side filtering - use bulk cancel API
        pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(command.instrument_id.value)
        try:
            self._log.info(
                f"Cancelling all orders for instrument {command.instrument_id}",
            )

            await self._ws_client.cancel_all_orders(
                instrument_id=pyo3_instrument_id,
                order_type=None,  # Cancel all order types
            )
        except Exception as e:
            self._log.error(f"Failed to cancel all orders: {e}")

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        if not command.cancels:
            self._log.debug("batch_cancel_orders called with empty cancels list")
            return

        self._log.info(
            f"Batch cancelling {len(command.cancels)} orders for instrument={command.instrument_id}",
        )

        # Deribit doesn't have native batch cancel by order ID
        # Loop through and cancel each order individually
        for cancel in command.cancels:
            order = self._cache.order(cancel.client_order_id)
            if order is None:
                self._log.warning(f"Skipping cancel - order not found: {cancel.client_order_id}")
                self.generate_order_cancel_rejected(
                    strategy_id=cancel.strategy_id,
                    instrument_id=cancel.instrument_id,
                    client_order_id=cancel.client_order_id,
                    venue_order_id=cancel.venue_order_id,
                    reason=f"Order not found: {cancel.client_order_id}",
                    ts_event=self._clock.timestamp_ns(),
                )
                continue

            if order.venue_order_id is None:
                self._log.warning(
                    f"Skipping cancel for {cancel.client_order_id} - no venue_order_id",
                )
                self.generate_order_cancel_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=None,
                    reason=f"Cannot cancel order without venue_order_id: {cancel.client_order_id}",
                    ts_event=self._clock.timestamp_ns(),
                )
                continue

            pyo3_trader_id = nautilus_pyo3.TraderId.from_str(order.trader_id.value)
            pyo3_strategy_id = nautilus_pyo3.StrategyId.from_str(order.strategy_id.value)
            pyo3_instrument_id = nautilus_pyo3.InstrumentId.from_str(order.instrument_id.value)
            pyo3_client_order_id = nautilus_pyo3.ClientOrderId(order.client_order_id.value)

            try:
                self._log.info(
                    f"Batch cancel: {order.client_order_id} (venue: {order.venue_order_id})",
                )

                await self._ws_client.cancel_order(
                    order_id=order.venue_order_id.value,
                    client_order_id=pyo3_client_order_id,
                    trader_id=pyo3_trader_id,
                    strategy_id=pyo3_strategy_id,
                    instrument_id=pyo3_instrument_id,
                )
            except Exception as e:
                self._log.error(
                    f"Batch cancel failed: order_id={order.venue_order_id}, "
                    f"client_order_id={order.client_order_id}, error={e}",
                )
                self.generate_order_cancel_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=order.venue_order_id,
                    reason=str(e),
                    ts_event=self._clock.timestamp_ns(),
                )

    def _handle_ws_message(self, msg: Any) -> None:  # noqa: C901 (too complex)
        try:
            if isinstance(msg, nautilus_pyo3.AccountState):
                self._handle_account_state(msg)
            elif isinstance(msg, nautilus_pyo3.OrderRejected):
                self._handle_order_rejected(msg)
            elif isinstance(msg, nautilus_pyo3.OrderAccepted):
                self._handle_order_accepted(msg)
            elif isinstance(msg, nautilus_pyo3.OrderCanceled):
                self._handle_order_canceled(msg)
            elif isinstance(msg, nautilus_pyo3.OrderExpired):
                self._handle_order_expired(msg)
            elif isinstance(msg, nautilus_pyo3.OrderUpdated):
                self._handle_order_updated(msg)
            elif isinstance(msg, nautilus_pyo3.OrderCancelRejected):
                self._handle_order_cancel_rejected(msg)
            elif isinstance(msg, nautilus_pyo3.OrderModifyRejected):
                self._handle_order_modify_rejected(msg)
            elif isinstance(msg, nautilus_pyo3.OrderFilled):
                self._handle_order_filled(msg)
            elif isinstance(msg, nautilus_pyo3.OrderStatusReport):
                self._handle_order_status_report(msg)
            elif isinstance(msg, nautilus_pyo3.FillReport):
                self._handle_fill_report(msg)
            else:
                self._log.warning(f"Received unhandled message type: {type(msg)}")
        except Exception as e:
            self._log.exception("Error handling WebSocket message", e)

    def _handle_account_state(self, msg: nautilus_pyo3.AccountState) -> None:
        account_state = AccountState.from_dict(msg.to_dict())
        self.generate_account_state(
            balances=account_state.balances,
            margins=account_state.margins,
            reported=account_state.is_reported,
            ts_event=account_state.ts_event,
        )

    def _handle_order_status_report(self, msg: Any) -> None:
        report = OrderStatusReport.from_pyo3(msg)
        self._send_order_status_report(report)

    def _first_fill(self, venue_order_id: VenueOrderId | None, trade_id: TradeId) -> bool:
        """
        Return whether this trade has not been turned into a fill yet.

        AlgoRover: the handler reports a trade from the order response and again from the
        ``user.trades`` channel, and a reconnect replays recent trades. Pairs are scoped to the
        venue order, as upstream does, so distinct late fills of the same order still pass.
        """
        key = (str(venue_order_id), str(trade_id))
        if key in self._emitted_trades:
            self._log.debug(f"Skipping duplicate fill {trade_id} for venue order {venue_order_id}")
            return False
        self._emitted_trades[key] = None
        if len(self._emitted_trades) > _EMITTED_TRADES_LIMIT:
            self._emitted_trades.popitem(last=False)
        return True

    def _handle_order_filled(self, msg: nautilus_pyo3.OrderFilled) -> None:
        # AlgoRover: the handler reports fills of orders this client placed as ``OrderFilled``;
        # without this branch they were logged as unhandled and the local order never filled.
        client_order_id = ClientOrderId(msg.client_order_id.value)
        order = self._cache.order(client_order_id)
        if order is None:
            self._log.error(f"Cannot process OrderFilled - order for {client_order_id!r} not found")
            return

        instrument = self._cache.instrument(order.instrument_id)
        if instrument is None:
            self._log.error(
                f"Cannot process OrderFilled - instrument {order.instrument_id} not found",
            )
            return

        event_dict = msg.to_dict()
        if event_dict.get("commission") is None:
            event_dict["commission"] = f"0 {instrument.quote_currency.code}"
        event = OrderFilled.from_dict(event_dict)
        if event.trade_id in order.trade_ids or not self._first_fill(event.venue_order_id, event.trade_id):
            return

        self.generate_order_filled(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=event.venue_order_id,
            venue_position_id=event.position_id,
            trade_id=event.trade_id,
            order_side=order.side,
            order_type=order.order_type,
            last_qty=event.last_qty,
            last_px=event.last_px,
            quote_currency=instrument.quote_currency,
            commission=event.commission,
            liquidity_side=event.liquidity_side,
            ts_event=event.ts_event,
        )

    def _handle_fill_report(self, msg: Any) -> None:
        report = FillReport.from_pyo3(msg)

        # External orders go to reconciliation
        if self._is_external_order(report.client_order_id):
            if self._first_fill(report.venue_order_id, report.trade_id):
                self._send_fill_report(report)
            return

        order = self._cache.order(report.client_order_id)
        if order is None:
            self._log.error(
                f"Cannot process fill report - order for {report.client_order_id!r} not found",
            )
            return
        if report.trade_id in order.trade_ids:
            return

        instrument = self._cache.instrument(order.instrument_id)
        if instrument is None:
            self._log.error(
                f"Cannot process fill report - instrument {order.instrument_id} not found",
            )
            return

        # 缓存尚未恢复时不能提前记为已交付,否则重连重放同一成交时会永久丢失。
        if not self._first_fill(report.venue_order_id, report.trade_id):
            return

        self.generate_order_filled(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=report.venue_order_id,
            venue_position_id=report.venue_position_id,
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

    def _handle_order_rejected(self, pyo3_event: nautilus_pyo3.OrderRejected) -> None:
        event = OrderRejected.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_accepted(self, pyo3_event: nautilus_pyo3.OrderAccepted) -> None:
        client_order_id = ClientOrderId(pyo3_event.client_order_id.value)
        order = self._cache.order(client_order_id)

        # Skip if order already in terminal state (race condition with fills/cancels)
        if order is not None and order.is_closed:
            return

        event = OrderAccepted.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_canceled(self, pyo3_event: nautilus_pyo3.OrderCanceled) -> None:
        event = OrderCanceled.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_expired(self, pyo3_event: nautilus_pyo3.OrderExpired) -> None:
        event = OrderExpired.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_updated(self, pyo3_event: nautilus_pyo3.OrderUpdated) -> None:
        event = OrderUpdated.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_cancel_rejected(self, pyo3_event: nautilus_pyo3.OrderCancelRejected) -> None:
        event = OrderCancelRejected.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _handle_order_modify_rejected(self, pyo3_event: nautilus_pyo3.OrderModifyRejected) -> None:
        event = OrderModifyRejected.from_dict(pyo3_event.to_dict())
        self._send_order_event(event)

    def _is_external_order(self, client_order_id: ClientOrderId) -> bool:
        return not client_order_id or not self._cache.strategy_id_for_order(client_order_id)
