"""Gate.io live execution client; place/cancel primary path is the futures WebSocket API."""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.gateio.config import GateioExecClientConfig
from nautilus_trader.adapters.gateio.constants import GATEIO_VENUE
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.http import create_gateio_ws_trade_client
from nautilus_trader.adapters.gateio.providers import GateioInstrumentProvider
from nautilus_trader.adapters.gateio.symbol import gateio_instrument_id
from nautilus_trader.adapters.gateio.conditional import TRIGGER_ORDER_TYPES
from nautilus_trader.adapters.gateio.conditional import format_size
from nautilus_trader.adapters.gateio.conditional import price_order_body
from nautilus_trader.adapters.gateio.conditional import request as conditional_request
from nautilus_trader.adapters.gateio.conditional import trigger_rule
from nautilus_trader.adapters.gateio.symbol import parse_gateio_instrument_id
from nautilus_trader.adapters.oms import oms_from_config
from nautilus_trader.adapters.trade_channel import TradeChannelGuard
from nautilus_trader.adapters.trade_channel import TradeResultUnconfirmed
from nautilus_trader.adapters.trade_channel import is_uncertain_trade_result
from nautilus_trader.adapters.trade_channel import trade_socket_ready
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TriggerType
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import AccountBalance
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import MarginBalance
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


# USDT perpetuals are the only hard-accepted product; Gate.io spot is not implemented
_SUPPORTED_PRODUCT_TYPES: frozenset[GateioProductType] = frozenset({GateioProductType.PERP})

# Gate requires a `t-` prefix and restricts the remainder to [0-9A-Za-z_.-], max 28 bytes
_TEXT_ALLOWED = re.compile(r"[^0-9A-Za-z_.-]")
_TEXT_MAX_LEN = 28

_ORDER_TYPES: frozenset[OrderType] = frozenset({
    OrderType.MARKET,
    OrderType.LIMIT,
    OrderType.STOP_MARKET,
    OrderType.STOP_LIMIT,
    OrderType.MARKET_IF_TOUCHED,
    OrderType.LIMIT_IF_TOUCHED,
})

_TIME_IN_FORCE: dict[TimeInForce, str] = {
    TimeInForce.GTC: "gtc",
    TimeInForce.IOC: "ioc",
    TimeInForce.FOK: "fok",
}

# `finish_as` values that terminate an order, see
# https://www.gate.com/docs/developers/apiv4/en/#futures-order-list
_FINISH_AS_STATUS: dict[str, OrderStatus] = {
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELED,
    "liquidated": OrderStatus.CANCELED,
    "ioc": OrderStatus.CANCELED,
    "auto_deleveraged": OrderStatus.CANCELED,
    "reduce_only": OrderStatus.CANCELED,
    "position_close": OrderStatus.CANCELED,
    "stp": OrderStatus.CANCELED,
    "reduce_out": OrderStatus.CANCELED,
}

_LIQUIDITY_SIDES: dict[str, LiquiditySide] = {
    "maker": LiquiditySide.MAKER,
    "taker": LiquiditySide.TAKER,
}

_PRICE_ORDER_FINISH_STATUS = {
    "cancelled": OrderStatus.CANCELED,
    "expired": OrderStatus.EXPIRED,
    "failed": OrderStatus.REJECTED,
    # 条件触发只表示生成了子委托, 成交须由子委托回报确认。
    "succeeded": OrderStatus.TRIGGERED,
}

_TERMINAL_ORDER_STATUSES = {OrderStatus.CANCELED, OrderStatus.EXPIRED, OrderStatus.FILLED, OrderStatus.REJECTED}


@dataclass(frozen=True)
class GateioOpenPriceOrder:
    """供账户对账使用的挂单事实。全平单的 quantity=0 表示触发时按仓位定量。"""

    instrument_id: InstrumentId
    venue_order_id: VenueOrderId
    client_order_id: ClientOrderId | None
    order_side: OrderSide
    quantity: Decimal
    reduce_only: bool
    filled_qty: Decimal = Decimal(0)
    order_status: OrderStatus = OrderStatus.ACCEPTED


class GateioExecutionClient(LiveExecutionClient):
    """
    Provides an execution client for the Gate.io centralized crypto exchange.

    Order placement and cancellation go through the futures WebSocket API, while order,
    fill, position and account queries use signed REST.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.gateio.GateioHttpClient
        The Gate.io HTTP client.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : GateioInstrumentProvider
        The instrument provider.
    config : GateioExecClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.

    """

    # `generate_order_status_report` 返回 None 只表示 Gate 明确查无（普通单与条件单都查过），
    # 读取失败一律抛出。Runtime 据此判断查无结果能否作为缺席证据（EP-601）。
    order_absence_authoritative = True

    # 本客户端没有成交推送：成交量只随订单报告的 `filled_qty` 到达引擎。报告把订单报成
    # 已取消或已过期时，引擎先补上报告里多出的成交量，再关闭订单。
    fills_from_order_reports = True

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: GateioInstrumentProvider,
        config: GateioExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or GATEIO_VENUE.value),
            venue=GATEIO_VENUE,
            oms_type=oms_from_config(config.oms_type, OmsType.NETTING),
            account_type=AccountType.MARGIN,
            base_currency=None,  # Classic single-currency margin, reported per settle currency
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        self._instrument_provider: GateioInstrumentProvider = instrument_provider
        self._config = config
        self._environment = config.resolved_environment()
        self._http_client = client
        self._ws_client: Any | None = None
        self._trade_channel = TradeChannelGuard(self)

        self._log.info(f"environment={self._environment.value}", LogColor.BLUE)
        self._log.info(
            f"product_types={[p.value for p in config.product_types]}",
            LogColor.BLUE,
        )

        self._set_account_id(AccountId(f"{name or GATEIO_VENUE.value}-master"))

    @property
    def instrument_provider(self) -> GateioInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        await self._update_account_state()
        await self._connect_ws_trade_client()
        if self._ws_client is not None:
            self._trade_channel.note(True)
            self._trade_channel.start()

    async def _disconnect(self) -> None:
        await self._trade_channel.stop()
        if self._ws_client is None:
            return

        try:
            await self._ws_client.close()
            self._log.info("Disconnected futures WebSocket API", LogColor.BLUE)
        except Exception as e:
            self._log.warning(f"Failed to close futures WebSocket API: {e}")
        finally:
            self._ws_client = None

    async def _connect_ws_trade_client(self) -> None:
        if not (self._config.api_key and self._config.api_secret):
            self._log.warning(
                "Cannot connect futures WebSocket API: "
                "both `api_key` and `api_secret` are required",
            )
            return

        self._ws_client = create_gateio_ws_trade_client(
            api_key=self._config.api_key,
            api_secret=self._config.api_secret,
            demo=self._environment.is_demo,
            url=self._config.base_url_ws,
            channel_id=self._config.broker_id,
        )
        await self._ws_client.connect()
        self._log.info("Connected futures WebSocket API", LogColor.GREEN)

    async def _update_account_state(self) -> None:
        for settle in self._traded_settle_currencies():
            try:
                account = await self._http_client.get_futures_account(settle)
            except Exception as e:
                self._log.error(f"Failed to request {settle} futures account: {e}")
                continue

            currency = Currency.from_str(str(account.get("currency") or settle.upper()))
            total = _to_decimal(account.get("total")) or Decimal(0)
            unrealised_pnl = _to_decimal(account.get("unrealised_pnl")) or Decimal(0)
            # Gate reports isolated and cross margin separately; both lock equity
            locked = sum(
                (
                    _to_decimal(account.get(field)) or Decimal(0)
                    for field in (
                        "position_margin",
                        "order_margin",
                        "cross_initial_margin",
                        "cross_order_margin",
                    )
                ),
                Decimal(0),
            )
            balance = _futures_account_balance(
                currency,
                total,
                unrealised_pnl,
                locked,
            )
            maintenance = _to_decimal(account.get("cross_maintenance_margin")) or Decimal(0)
            margins = [
                MarginBalance(
                    initial=balance.locked,
                    maintenance=Money(maintenance, currency),
                ),
            ]

            self.generate_account_state(
                balances=[balance],
                margins=margins,
                reported=True,
                ts_event=self._clock.timestamp_ns(),
            )

    # -- EXECUTION REPORTS ------------------------------------------------------------------------

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        venue_order_id = command.venue_order_id
        client_order_id = command.client_order_id
        cached = self._cache.order(client_order_id) if client_order_id is not None else None
        if venue_order_id is None and cached is not None:
            venue_order_id = cached.venue_order_id

        # Gate accepts `t-<text>` in place of an exchange id
        order_id = (
            venue_order_id.value
            if venue_order_id is not None
            else (self._text_or_none(client_order_id) if client_order_id is not None else None)
        )

        if order_id is None:
            self._log.warning(
                "Cannot generate OrderStatusReport: "
                "a `venue_order_id` or `client_order_id` is required",
            )
            return None

        settle = self._settle_for(command.instrument_id)
        if settle is None:
            return None

        if venue_order_id is not None and self._is_price_order(cached, venue_order_id):
            return await self._get_price_order_report(settle, venue_order_id, command.instrument_id)
        if venue_order_id is None and cached is not None and cached.order_type in TRIGGER_ORDER_TYPES:
            return await self._price_order_report_by_text(settle, command.instrument_id, client_order_id)
        try:
            order = await self._http_client.get_order(settle, order_id)
        except Exception as e:
            if not _is_order_not_found(e):
                # 网络失败或其他错误不能证明订单不存在：抛给调用方保留未知（EP-601）。
                self._log.error(f"Failed to request order {order_id}: {e}")
                raise
            # 重启后已结束的旧条件单不会出现在挂单列表里。账本仍有交易所单号时补查条件单。
            if cached is None and venue_order_id is not None:
                return await self._get_price_order_report(settle, venue_order_id, command.instrument_id)
            # 没有交易所单号也没有缓存时，这张单也可能是条件单：普通单查无还不够，再按 text 找一次。
            if cached is None and client_order_id is not None:
                return await self._price_order_report_by_text(settle, command.instrument_id, client_order_id)
            self._log.warning(f"Gate.io has no order {order_id}")
            return None

        return self._parse_order_status_report(order)

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        reports, _ = await self._order_reports(command)
        return reports

    async def generate_account_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport | GateioOpenPriceOrder]:
        """账户对账同时保留无法导入 Nautilus 缓存的挂单事实。"""
        reports, uncached = await self._order_reports(command)
        return [*reports, *uncached]

    async def _order_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> tuple[list[OrderStatusReport], list[GateioOpenPriceOrder]]:
        contract: str | None = None

        if command.instrument_id is not None:
            try:
                contract, _ = parse_gateio_instrument_id(command.instrument_id)
            except ValueError as e:
                self._log.error(f"Cannot generate OrderStatusReports: {e}")
                return [], []

        reports: list[OrderStatusReport] = []
        uncached: list[GateioOpenPriceOrder] = []

        for settle in self._traded_settle_currencies():
            try:
                orders = await self._http_client.get_orders(settle, contract, "open", None)
            except Exception as e:
                self._log.error(f"Failed to request {settle} open orders: {e}")
                raise

            for row in orders:
                report = self._parse_order_status_report(row)
                if report is not None:
                    reports.append(report)

            for row in await self._open_price_order_rows(settle, contract):
                report = self._parse_price_order_report(row)
                if report is not None:
                    reports.append(report)
                else:
                    uncached.append(self._uncached_price_order(row))

        self._log.info(f"Received {len(reports)} OrderStatusReport(s)")
        return reports, uncached

    async def _get_price_order_report(
        self, settle: str, venue_order_id: VenueOrderId, instrument_id: InstrumentId,
    ) -> OrderStatusReport | None:
        """None 只表示 Gate 明确查无这张条件单（或该单号属于另一合约）；读取或解析失败向上抛出（EP-601）。"""
        try:
            row = await conditional_request(
                self, "GET", f"/futures/{settle}/price_orders/{venue_order_id.value}",
            )
        except Exception as error:
            if _is_order_not_found(error):
                self._log.warning(f"Gate.io has no price order {venue_order_id}")
                return None
            self._log.warning(f"Failed to query Gate.io price order {venue_order_id}: {error}")
            raise
        report = self._parse_price_order_report(row)
        if report is None:
            raise RuntimeError(f"Gate.io price order {venue_order_id} could not be parsed")
        if report.venue_order_id != venue_order_id or report.instrument_id != instrument_id:
            return None
        if report.order_status == OrderStatus.TRIGGERED:
            child = await self._terminal_price_order_child(settle, row)
            if child is not None:
                status, filled, avg_px = child
                # 保留父单标识, 让 Runtime 收口原意图。成交量只取已确认的子单回报。
                instrument = self._instrument_for_contract(row["initial"]["contract"])
                if instrument is not None:
                    report.order_status = status
                    report.filled_qty = instrument.make_qty(filled)
                    report.leaves_qty = report.quantity.saturating_sub(report.filled_qty)
                    report.avg_px = avg_px
        return report

    async def _price_order_report_by_text(
        self, settle: str, instrument_id: InstrumentId, client_order_id: ClientOrderId,
    ) -> OrderStatusReport | None:
        text = self._text_or_none(client_order_id)
        if text is None:
            return None  # an ID that does not fit `text` was never placed
        contract, _ = parse_gateio_instrument_id(instrument_id)
        found = await self._lookup_price_order(settle, contract, text)
        if found is None:
            self._log.warning(f"Gate.io has no price order {text}")
            return None
        return await self._get_price_order_report(settle, VenueOrderId(found), instrument_id)

    async def _lookup_price_order(self, settle: str, contract: str, text: str) -> str | None:
        """按下单 text 找回条件单号：先查挂单，再查最近结束的一页（建单后可能立即触发或被撤）。

        None 表示两处都没有；读取失败向上抛出。
        """
        rows = await self._open_price_order_rows(settle, contract)
        finished = await conditional_request(
            self, "GET", f"/futures/{settle}/price_orders",
            query={"status": "finished", "contract": contract, "limit": 100},
        )
        if not isinstance(finished, list):
            raise RuntimeError("Gate.io finished price order response is not a list")
        for row in [*rows, *finished]:
            initial = row.get("initial") if isinstance(row, dict) else None
            order_id = (row.get("id_string") or row.get("id")) if isinstance(row, dict) else None
            if isinstance(initial, dict) and initial.get("text") == text and order_id:
                return str(order_id)
        return None

    async def _terminal_price_order_child(
        self, settle: str, parent: dict[str, Any],
    ) -> tuple[OrderStatus, Decimal, Decimal | None] | None:
        child_id = str(parent.get("trade_id") or "")
        if not child_id.isascii() or not child_id.isdecimal() or int(child_id) == 0:
            return None
        child = await self._http_client.get_order(settle, child_id)
        if (not isinstance(child, dict) or str(child.get("id")) != child_id
                or child.get("contract") != parent["initial"]["contract"] or child.get("status") != "finished"):
            return None
        # 子单必须已结束：用明确的 finished 和 finish_as 判定终态，成交量取 size - left。
        status = _FINISH_AS_STATUS.get(child.get("finish_as"))
        size = _to_decimal(child.get("size"))
        left = _to_decimal(child.get("left"))
        if status not in _TERMINAL_ORDER_STATUSES or size is None or left is None:
            return None
        filled = abs(size) - abs(left)
        if filled < 0:
            return None
        return status, filled, _to_decimal(child.get("fill_price")) or None

    async def _open_price_order_rows(
        self, settle: str, contract: str | None,
    ) -> list[dict[str, Any]]:
        # 完整读取各页。读取失败应让上层对账失败, 避免将查询失败误判成已撤清。
        orders: dict[str, dict[str, Any]] = {}
        limit = 100
        offset = 0
        query: dict[str, str | int] = {"status": "open", "limit": limit}
        if contract is not None:
            query["contract"] = contract
        while True:
            rows = await conditional_request(
                self, "GET", f"/futures/{settle}/price_orders", query={**query, "offset": offset},
            )
            if not isinstance(rows, list):
                raise RuntimeError("Gate.io open price order response is not a list")
            previous_count = len(orders)
            for row in rows:
                order_id = (row.get("id_string") or row.get("id")) if isinstance(row, dict) else None
                if not order_id or row.get("status") != "open":
                    raise RuntimeError("Invalid Gate.io open price order identity or status")
                orders[str(order_id)] = row
            if len(rows) < limit:
                break
            if len(orders) == previous_count:
                raise RuntimeError("Gate.io open price order pagination did not advance")
            offset += len(rows)
        self._price_order_ids().update(orders)
        return list(orders.values())

    def _uncached_price_order(self, row: dict[str, Any]) -> GateioOpenPriceOrder:
        initial = row.get("initial")
        if not isinstance(initial, dict) or not isinstance(contract := initial.get("contract"), str) or not contract:
            raise RuntimeError("Gate.io open price order has no contract")
        size = _price_order_size(initial)
        if size is None:
            raise RuntimeError("Gate.io open price order has no valid size")
        order_id = VenueOrderId(str(row.get("id_string") or row["id"]))
        side = OrderSide.NO_ORDER_SIDE
        if size != 0:
            side = OrderSide.SELL if size < 0 else OrderSide.BUY
        return GateioOpenPriceOrder(
            gateio_instrument_id(contract, GateioProductType.PERP),
            order_id,
            self._resolve_client_order_id(initial, order_id),
            side,
            abs(size),
            size == 0 or bool(initial.get("reduce_only") or initial.get("is_reduce_only")),
        )

    async def cancel_uncached_price_orders(
        self, instruments: list[InstrumentId], keep: frozenset[str],
    ) -> bool:
        """在指定标的上撤销本地缓存里没有对应订单的条件单。"""
        targets = set(instruments)
        if not targets:
            return True
        pending = []
        for settle in self._traded_settle_currencies():
            for row in await self._open_price_order_rows(settle, None):
                order = self._uncached_price_order(row)
                if order.instrument_id not in targets or (
                    order.client_order_id is not None and order.client_order_id.value in keep
                ):
                    continue
                cached_id = self._cache.client_order_id(order.venue_order_id)
                cached = self._cache.order(cached_id) if cached_id is not None else None
                if cached is None or cached.is_closed:
                    pending.append((settle, order))
        return all(await asyncio.gather(*(
            self._cancel_uncached_price_order(settle, order) for settle, order in pending
        )))

    async def _cancel_uncached_price_order(self, settle: str, order: GateioOpenPriceOrder) -> bool:
        try:
            await self._delete_price_order(settle, order.venue_order_id)
            return True
        except Exception as error:
            self._log.warning(f"Gate.io price order {order.venue_order_id} cancel unconfirmed: {error}")
        try:
            row = await conditional_request(
                self, "GET", f"/futures/{settle}/price_orders/{order.venue_order_id.value}",
            )
            if not isinstance(row, dict) or row.get("status") != "finished":
                return False
            observed = self._uncached_price_order(row)
            if (observed.venue_order_id, observed.instrument_id) != (order.venue_order_id, order.instrument_id):
                return False
            outcome = _PRICE_ORDER_FINISH_STATUS.get(row.get("finish_as"))
            if outcome == OrderStatus.TRIGGERED:
                return await self._terminal_price_order_child(settle, row) is not None
            return outcome in _TERMINAL_ORDER_STATUSES
        except Exception as error:
            self._log.warning(f"Gate.io price order {order.venue_order_id} verification failed: {error}")
            return False

    async def generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        contract: str | None = None

        if command.instrument_id is not None:
            try:
                contract, _ = parse_gateio_instrument_id(command.instrument_id)
            except ValueError as e:
                self._log.error(f"Cannot generate FillReports: {e}")
                return []

        order_id = command.venue_order_id.value if command.venue_order_id is not None else None
        reports: list[FillReport] = []

        for settle in self._traded_settle_currencies():
            try:
                trades = await self._http_client.get_my_trades(settle, contract, order_id, None)
            except Exception as e:
                self._log.error(f"Failed to request {settle} trades: {e}")
                continue

            for row in trades:
                report = self._parse_fill_report(row, settle)
                if report is not None:
                    reports.append(report)

        self._log.info(f"Received {len(reports)} FillReport(s)")
        return reports

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        reports: list[PositionStatusReport] = []

        if command.instrument_id is not None:
            settle = self._settle_for(command.instrument_id)
            if settle is None:
                return []

            contract, _ = parse_gateio_instrument_id(command.instrument_id)
            try:
                # `dual_comp` returns both legs in dual mode and the single leg otherwise
                positions = await self._http_client.get_dual_comp_positions(settle, contract)
            except Exception as e:
                self._log.error(f"Failed to request position for {contract}: {e}")
                # A failed query is not an empty account (the position check reads an empty list as flat).
                raise

            for row in positions:
                report = self._parse_position_status_report(row)
                if report is not None:
                    reports.append(report)
        else:
            for settle in self._traded_settle_currencies():
                try:
                    positions = await self._http_client.get_positions(settle)
                except Exception as e:
                    self._log.error(f"Failed to request {settle} positions: {e}")
                    # A failed query is not an empty account (the position check reads an empty list as flat).
                    raise

                for row in positions:
                    report = self._parse_position_status_report(row)
                    if report is not None:
                        reports.append(report)

        self._log.info(f"Received {len(reports)} PositionStatusReport(s)")
        return reports

    # -- COMMAND HANDLERS -------------------------------------------------------------------------

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order

        if order.is_closed:
            self._log.warning(f"Cannot submit already closed order: {order}")
            return

        reason = self._validate_order(order)
        if reason is not None:
            self._log.error(f"Cannot submit order {order.client_order_id}: {reason}")
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        contract, _ = parse_gateio_instrument_id(order.instrument_id)

        if order.order_type in TRIGGER_ORDER_TYPES:
            await self._submit_price_order(order, contract)
            return

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        try:
            # Signed size plus reduce_only is Gate's order body for both one-way and dual mode:
            # opening buy is positive, opening sell is negative, reduce_only closes that leg.
            result = await self._ws_client.place_order(
                contract=contract,
                size=format_size(_signed_size(order)),
                price=str(order.price) if order.order_type == OrderType.LIMIT else "0",
                tif=_time_in_force(order),
                text=_order_text(order.client_order_id),
                reduce_only=order.is_reduce_only,
                close=False,
            )
        except Exception as e:
            if is_uncertain_trade_result(e):
                try:
                    found = await self._trade_channel.recover(
                        e,
                        lambda: self._lookup_order(order.instrument_id, order.client_order_id, None),
                    )
                except TradeResultUnconfirmed as unconfirmed:
                    self._log.error(
                        f"Place order {order.client_order_id} is unconfirmed after the trade channel failed: {unconfirmed}",
                    )
                    return
                if found:
                    self.generate_order_accepted(
                        strategy_id=order.strategy_id,
                        instrument_id=order.instrument_id,
                        client_order_id=order.client_order_id,
                        venue_order_id=VenueOrderId(found),
                        ts_event=self._clock.timestamp_ns(),
                    )
                    return
            self._log.error(f"Failed to place order {order.client_order_id}: {e}")
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        venue_order_id = str(result.get("id") or "") if isinstance(result, dict) else ""

        if not venue_order_id:
            self._log.warning(
                f"Place order {order.client_order_id} returned no order ID, "
                "awaiting reconciliation",
            )
            return

        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId(venue_order_id),
            ts_event=self._clock.timestamp_ns(),
        )

    def _price_order_ids(self) -> set[str]:
        ids = getattr(self, "_gate_price_order_ids", None)
        if ids is None:
            ids = set()
            self._gate_price_order_ids = ids
        return ids

    def _is_price_order(self, order: Order | None, venue_order_id: VenueOrderId | None) -> bool:
        # 恢复生成的订单保留条件单类型。内存单号可用于尚未写入订单缓存的回报。
        if order is not None:
            return order.order_type in TRIGGER_ORDER_TYPES
        return venue_order_id is not None and venue_order_id.value in self._price_order_ids()

    async def _submit_price_order(self, order: Order, contract: str) -> None:
        settle = self._settle_for(order.instrument_id)
        if settle is None:
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason="SETTLE_CURRENCY_UNRESOLVED",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        market = order.order_type in {OrderType.STOP_MARKET, OrderType.MARKET_IF_TOUCHED}
        body = price_order_body(
            contract=contract,
            size=_signed_size(order),
            price="0" if market else str(order.price),
            trigger_price=str(order.trigger_price),
            rule=trigger_rule(order.order_type, order.side),
            reduce_only=order.is_reduce_only,
            text=_order_text(order.client_order_id),
            tif="ioc" if market else _time_in_force(order),
        )
        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        try:
            result = await conditional_request(self, "POST", f"/futures/{settle}/price_orders", body)
        except Exception as exc:
            if not _price_order_submit_refused(exc):
                # 超时、断线或 5xx 时 Gate 可能已经建单。直接拒单会让随后的 Accepted 回报
                # 触发 REJECTED -> ACCEPTED，交易所上还留着本地以为不存在的单（EP-601）。
                try:
                    found = await self._lookup_price_order(settle, contract, body["initial"]["text"])
                except Exception as lookup_error:
                    self._log.error(
                        f"Place price order {order.client_order_id} is unconfirmed after {exc!r}: {lookup_error}",
                    )
                    return
                if found is not None:
                    self._price_order_ids().add(found)
                    self.generate_order_accepted(
                        strategy_id=order.strategy_id,
                        instrument_id=order.instrument_id,
                        client_order_id=order.client_order_id,
                        venue_order_id=VenueOrderId(found),
                        ts_event=self._clock.timestamp_ns(),
                    )
                    return
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        venue_order_id = str(result.get("id")) if isinstance(result, dict) and result.get("id") is not None else ""
        if not venue_order_id:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=f"Gate.io price order returned no id: {result}",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        self._price_order_ids().add(venue_order_id)
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId(venue_order_id),
            ts_event=self._clock.timestamp_ns(),
        )

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        for order in command.order_list.orders:
            await self._submit_order(SubmitOrder(
                trader_id=command.trader_id,
                strategy_id=command.strategy_id,
                order=order,
                command_id=command.id,
                ts_init=command.ts_init,
                params=command.params,
            ))

    async def _modify_order(self, command: ModifyOrder) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or (order.venue_order_id if order is not None else None)
        if order is None or venue_order_id is None:
            self._log.error(f"Cannot modify {command.client_order_id}: order is not in the cache")
            return
        settle = self._settle_for(order.instrument_id)
        if settle is None:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                reason="SETTLE_CURRENCY_UNRESOLVED",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        try:
            if venue_order_id.value in self._price_order_ids():
                body: dict[str, Any] = {"order_id": int(venue_order_id.value)}
                if command.trigger_price is not None:
                    body["trigger_price"] = str(command.trigger_price)
                if command.price is not None:
                    body["price"] = str(command.price)
                await conditional_request(self, "PUT", f"/futures/{settle}/price_orders/amend", body)
            else:
                body = {}
                if command.price is not None:
                    body["price"] = str(command.price)
                quantity = command.quantity or order.quantity
                if command.quantity is not None:
                    reason = _quantity_reason(
                        self._find_instrument(order.instrument_id),
                        quantity.as_decimal(),
                    )
                    if reason is not None:
                        raise RuntimeError(reason)
                    size = quantity.as_decimal()
                    body["size"] = format_size(-size if order.side == OrderSide.SELL else size)
                if not body:
                    raise RuntimeError("Gate.io amend requires a price or a size")
                await conditional_request(
                    self, "PUT", f"/futures/{settle}/orders/{venue_order_id.value}", body,
                )
        except Exception as exc:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        self.generate_order_updated(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            quantity=command.quantity or order.quantity,
            price=command.price if command.price is not None else (order.price if order.has_price else None),
            trigger_price=(
                command.trigger_price
                if command.trigger_price is not None
                else (order.trigger_price if order.has_trigger_price else None)
            ),
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_price_order(
        self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId | None,
        strategy_id: StrategyId,
    ) -> None:
        if venue_order_id is None:
            # 条件单只能按交易所单号撤销。
            self._reject_cancel(
                instrument_id, client_order_id, None, strategy_id, "PRICE_ORDER_ID_UNRESOLVED",
            )
            return
        settle = self._settle_for(instrument_id)
        if settle is None:
            self._reject_cancel(
                instrument_id, client_order_id, venue_order_id, strategy_id, "SETTLE_CURRENCY_UNRESOLVED",
            )
            return
        try:
            await self._delete_price_order(settle, venue_order_id)
        except Exception as exc:
            self._reject_cancel(instrument_id, client_order_id, venue_order_id, strategy_id, str(exc))
            return
        self._price_order_ids().discard(venue_order_id.value)
        self.generate_order_canceled(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    async def _delete_price_order(self, settle: str, venue_order_id: VenueOrderId) -> None:
        result = await conditional_request(
            self, "DELETE", f"/futures/{settle}/price_orders/{venue_order_id.value}",
        )
        if (
            not isinstance(result, dict)
            or str(result.get("id_string") or result.get("id")) != venue_order_id.value
            or result.get("status") != "finished"
            or result.get("finish_as") != "cancelled"
        ):
            raise RuntimeError("Gate.io did not confirm price order cancellation")

    async def _cancel_order(self, command: CancelOrder) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or (
            order.venue_order_id if order is not None else None
        )

        await self._cancel(
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=venue_order_id,
            strategy_id=command.strategy_id,
        )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        open_orders = self._cache.orders_open(
            venue=self.venue,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=command.order_side,
        )

        if not open_orders:
            self._log.info("No open orders to cancel")
            return

        for order in open_orders:
            await self._cancel(
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id,
                strategy_id=order.strategy_id,
            )

    async def _cancel(
        self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId | None,
        strategy_id: StrategyId,
    ) -> None:
        order = self._cache.order(client_order_id)
        if self._is_price_order(order, venue_order_id):
            await self._cancel_price_order(
                instrument_id, client_order_id, venue_order_id, strategy_id,
            )
            return
        if self._ws_client is None:
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                "WEBSOCKET_API_NOT_CONNECTED",
            )
            return

        # Gate resolves `t-<text>` when the exchange id is not known locally
        order_id = (
            venue_order_id.value if venue_order_id is not None else self._text_or_none(client_order_id)
        )
        if order_id is None:
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                _text_too_long(client_order_id) or "CLIENT_ORDER_ID_TOO_LONG",
            )
            return

        try:
            await self._ws_client.cancel_order(order_id=order_id)
        except Exception as e:
            if is_uncertain_trade_result(e):
                try:
                    found = await self._trade_channel.recover(
                        e,
                        lambda: self._lookup_order(instrument_id, client_order_id, venue_order_id),
                    )
                except TradeResultUnconfirmed as unconfirmed:
                    self._log.error(f"Cancel of {client_order_id} is unconfirmed: {unconfirmed}")
                    return
                if not found:
                    self._log.error(
                        f"Cancel of {client_order_id} is unconfirmed: the order was not found after the channel failed",
                    )
                    return
                try:
                    await self._ws_client.cancel_order(order_id=order_id)
                except Exception as retry_error:
                    if is_uncertain_trade_result(retry_error):
                        self._log.error(f"Cancel of {client_order_id} is unconfirmed: {retry_error}")
                        return
                    self._log.error(f"Failed to cancel order {order_id}: {retry_error}")
                    self._reject_cancel(
                        instrument_id,
                        client_order_id,
                        venue_order_id,
                        strategy_id,
                        str(retry_error),
                    )
                    return
                self.generate_order_canceled(
                    strategy_id=strategy_id,
                    instrument_id=instrument_id,
                    client_order_id=client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )
                return
            self._log.error(f"Failed to cancel order {order_id}: {e}")
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                str(e),
            )
            return

        self.generate_order_canceled(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    def _reject_cancel(
        self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId | None,
        strategy_id: StrategyId,
        reason: str,
    ) -> None:
        self._log.error(f"Cannot cancel order {client_order_id}: {reason}")
        self.generate_order_cancel_rejected(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    # -- PARSING ----------------------------------------------------------------------------------

    def _traded_settle_currencies(self) -> list[str]:
        settles: list[str] = []

        for product_type in self._config.product_types:
            if product_type not in _SUPPORTED_PRODUCT_TYPES:
                continue

            settle = product_type.settle
            if settle is not None and settle not in settles:
                settles.append(settle)

        return settles

    def _settle_for(self, instrument_id: InstrumentId | None) -> str | None:
        if instrument_id is None:
            settles = self._traded_settle_currencies()
            return settles[0] if settles else None

        try:
            _, product_type = parse_gateio_instrument_id(instrument_id)
        except ValueError as e:
            self._log.error(f"Cannot resolve settle currency for {instrument_id}: {e}")
            return None

        if product_type not in _SUPPORTED_PRODUCT_TYPES:
            self._log.error(
                f"Cannot resolve settle currency for {instrument_id}: "
                f"unsupported product type {product_type.value}",
            )
            return None

        return product_type.settle

    async def _lookup_order(
        self,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId | None,
    ) -> str | None:
        """Return the venue order id, None when the venue has no such order."""
        order_id = (
            venue_order_id.value
            if venue_order_id is not None
            else self._text_or_none(client_order_id)
        )
        if order_id is None:
            return None  # an ID that does not fit `text` was never placed
        settle = self._settle_for(instrument_id)
        if settle is None:
            raise RuntimeError("SETTLE_CURRENCY_UNRESOLVED")
        try:
            order = await self._http_client.get_order(settle, order_id)
        except Exception as error:
            text = str(error).lower()
            if "order_not_found" in text or "not found" in text:
                return None
            raise
        if not isinstance(order, dict) or not order.get("id"):
            return None
        return str(order["id"])

    def _validate_order(self, order: Order) -> str | None:
        try:
            _, product_type = parse_gateio_instrument_id(order.instrument_id)
        except ValueError as e:
            return str(e)

        if product_type not in _SUPPORTED_PRODUCT_TYPES:
            return f"UNSUPPORTED_PRODUCT_TYPE: {product_type.value}"
        if order.order_type not in _ORDER_TYPES:
            return f"UNSUPPORTED_ORDER_TYPE: {order.type_string()}"
        if order.order_type in TRIGGER_ORDER_TYPES:
            if order.trigger_price is None:
                return "TRIGGER_PRICE_REQUIRED"
            if order.order_type in {OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED} and not order.has_price:
                return "LIMIT_PRICE_REQUIRED"
            if order.is_post_only or order.time_in_force == TimeInForce.FOK:
                return "PRICE_ORDER_TIF_MUST_BE_GTC_OR_IOC"
        if order.is_quote_quantity:
            return "UNSUPPORTED_QUOTE_QUANTITY"
        reason = _quantity_reason(
            self._find_instrument(order.instrument_id),
            order.quantity.as_decimal(),
        )
        if reason is not None:
            return reason
        reason = _text_too_long(order.client_order_id)
        if reason is not None:
            return reason
        if order.order_type == OrderType.MARKET and order.is_post_only:
            return "UNSUPPORTED_POST_ONLY_MARKET_ORDER"
        if (
            order.order_type == OrderType.LIMIT
            and not order.is_post_only
            and order.time_in_force not in _TIME_IN_FORCE
        ):
            return f"UNSUPPORTED_TIME_IN_FORCE: {order.tif_string()}"
        if order.order_type not in TRIGGER_ORDER_TYPES and not trade_socket_ready(self):
            return "WEBSOCKET_API_NOT_CONNECTED"

        return None

    def _find_instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        instrument = self._cache.instrument(instrument_id)
        if instrument is None:
            instrument = self._instrument_provider.find(instrument_id)

        return instrument

    def _instrument_for_contract(self, contract: str) -> Instrument | None:
        instrument_id = gateio_instrument_id(contract, GateioProductType.PERP)
        instrument = self._find_instrument(instrument_id)

        if instrument is None:
            self._log.warning(f"Cannot parse Gate.io report: instrument {instrument_id} not found")

        return instrument

    def _parse_order_status_report(self, data: Any) -> OrderStatusReport | None:
        if not isinstance(data, dict) or not data:
            return None

        contract = data.get("contract")
        order_id = data.get("id")

        if not contract or not order_id:
            self._log.warning(f"Skipping order row without `contract` or `id`: {data}")
            return None

        instrument = self._instrument_for_contract(str(contract))
        if instrument is None:
            return None

        size = _to_decimal(data.get("size")) or Decimal(0)
        left = _to_decimal(data.get("left")) or Decimal(0)
        price = _to_decimal(data.get("price")) or Decimal(0)
        tif = str(data.get("tif") or "gtc").lower()
        # Gate encodes market orders as `price=0` with `tif=ioc`
        is_market = price == 0 and tif == "ioc"

        ts_accepted = _to_unix_nanos(data.get("create_time"))
        ts_last = _to_unix_nanos(data.get("update_time")) or ts_accepted

        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId(str(order_id)),
            order_side=OrderSide.SELL if size < 0 else OrderSide.BUY,
            order_type=OrderType.MARKET if is_market else OrderType.LIMIT,
            time_in_force=_time_in_force_from_str(tif),
            order_status=_order_status(data),
            quantity=instrument.make_qty(abs(size)),
            filled_qty=instrument.make_qty(abs(size) - abs(left)),
            report_id=UUID4(),
            ts_accepted=ts_accepted,
            ts_last=ts_last,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=self._resolve_client_order_id(data, VenueOrderId(str(order_id))),
            price=instrument.make_price(price) if not is_market and price != 0 else None,
            avg_px=_to_decimal(data.get("fill_price")) or None,
            post_only=tif == "poc",
            reduce_only=bool(data.get("is_reduce_only")),
        )

    def _parse_price_order_report(self, row: Any) -> OrderStatusReport | None:
        """从 initial 的订单参数和 trigger 的触发参数还原订单报告。"""
        if not isinstance(row, dict):
            return None
        initial, trigger = row.get("initial"), row.get("trigger")
        order_id = row.get("id_string") or row.get("id")
        if not isinstance(initial, dict) or not isinstance(trigger, dict) or not order_id:
            return None
        contract = initial.get("contract")
        instrument = self._instrument_for_contract(contract) if contract else None
        size = _price_order_size(initial)
        price = _to_decimal(initial.get("price"))
        trigger_price = _to_decimal(trigger.get("price"))
        rule = trigger.get("rule")
        status = {
            "open": OrderStatus.ACCEPTED,
            "finished": _PRICE_ORDER_FINISH_STATUS.get(row.get("finish_as")),
        }.get(row.get("status"))
        if not instrument or not size or price is None or not trigger_price or rule not in (1, 2) or status is None:
            return None

        side = OrderSide.SELL if size < 0 else OrderSide.BUY
        is_stop = (rule == 1) == (side == OrderSide.BUY)
        if is_stop:
            order_type = OrderType.STOP_LIMIT if price else OrderType.STOP_MARKET
        else:
            order_type = OrderType.LIMIT_IF_TOUCHED if price else OrderType.MARKET_IF_TOUCHED
        venue_order_id = VenueOrderId(str(order_id))
        ts_accepted = _to_unix_nanos(row.get("create_time"))
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=venue_order_id,
            client_order_id=self._resolve_client_order_id(initial, venue_order_id),
            order_side=side,
            order_type=order_type,
            time_in_force=_time_in_force_from_str(str(initial.get("tif") or "gtc")),
            order_status=status,
            quantity=instrument.make_qty(abs(size)),
            filled_qty=instrument.make_qty(0),
            price=instrument.make_price(price) if price else None,
            trigger_price=instrument.make_price(trigger_price),
            trigger_type={1: TriggerType.MARK_PRICE, 2: TriggerType.INDEX_PRICE}.get(
                trigger.get("price_type"), TriggerType.LAST_PRICE,
            ),
            reduce_only=bool(initial.get("reduce_only") or initial.get("is_reduce_only")),
            report_id=UUID4(),
            ts_accepted=ts_accepted,
            ts_last=_to_unix_nanos(row.get("finish_time")) or ts_accepted,
            ts_init=self._clock.timestamp_ns(),
        )

    def _parse_fill_report(self, data: Any, settle: str) -> FillReport | None:
        if not isinstance(data, dict) or not data:
            return None

        contract = data.get("contract")
        trade_id = data.get("id")
        order_id = data.get("order_id")

        if not contract or not trade_id or not order_id:
            self._log.warning(f"Skipping trade row without `contract`, `id` or `order_id`: {data}")
            return None

        instrument = self._instrument_for_contract(str(contract))
        if instrument is None:
            return None

        size = _to_decimal(data.get("size")) or Decimal(0)
        price = _to_decimal(data.get("price")) or Decimal(0)
        fee = _to_decimal(data.get("fee")) or Decimal(0)

        return FillReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId(str(order_id)),
            trade_id=TradeId(str(trade_id)),
            order_side=OrderSide.SELL if size < 0 else OrderSide.BUY,
            last_qty=instrument.make_qty(abs(size)),
            last_px=instrument.make_price(price),
            commission=Money(fee, Currency.from_str(settle.upper())),
            liquidity_side=_LIQUIDITY_SIDES.get(
                str(data.get("role") or "").lower(),
                LiquiditySide.NO_LIQUIDITY_SIDE,
            ),
            report_id=UUID4(),
            ts_event=_to_unix_nanos(data.get("create_time")),
            ts_init=self._clock.timestamp_ns(),
            client_order_id=self._resolve_client_order_id(data, VenueOrderId(str(order_id))),
        )

    def _resolve_client_order_id(
        self,
        data: dict[str, Any],
        venue_order_id: VenueOrderId,
    ) -> ClientOrderId | None:
        """The client order ID a Gate order or trade row belongs to.

        The cache is authoritative once it knows the exchange ID: an order placed by this
        client is reported under the ID it was placed with, not under the venue's echo of the
        `text`. The `text` is only decoded for orders the cache does not know.
        """
        known = self._cache.client_order_id(venue_order_id)

        if known is not None:
            return known

        return _client_order_id(data)

    def _text_or_none(self, client_order_id: ClientOrderId) -> str | None:
        reason = _text_too_long(client_order_id)

        if reason is not None:
            self._log.warning(f"Cannot reference {client_order_id!r} by text: {reason}")
            return None

        return _order_text(client_order_id)

    def _parse_position_status_report(self, data: Any) -> PositionStatusReport | None:
        if not isinstance(data, dict) or not data:
            return None

        contract = data.get("contract")
        if not contract:
            self._log.warning(f"Skipping position row without `contract`: {data}")
            return None

        instrument = self._instrument_for_contract(str(contract))
        if instrument is None:
            return None

        size = _to_decimal(data.get("size")) or Decimal(0)

        if size > 0:
            position_side = PositionSide.LONG
        elif size < 0:
            position_side = PositionSide.SHORT
        else:
            position_side = PositionSide.FLAT

        entry_price = _to_decimal(data.get("entry_price"))
        update_time = data.get("update_time")

        return PositionStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            position_side=position_side,
            quantity=instrument.make_qty(abs(size)),
            report_id=UUID4(),
            ts_last=_to_unix_nanos(update_time) or self._clock.timestamp_ns(),
            ts_init=self._clock.timestamp_ns(),
            avg_px_open=entry_price or None,
        )


def _signed_size(order: Order) -> Decimal:
    """Return the Gate contract size, fractional contracts included; negative for sells."""
    size = order.quantity.as_decimal()

    return -size if order.side == OrderSide.SELL else size


def _quantity_reason(instrument: Instrument | None, quantity: Decimal) -> str | None:
    """Why `quantity` is not a size Gate accepts, or None. Checked before submit, never rounded."""
    if quantity <= 0:
        return f"INVALID_ORDER_QUANTITY: {quantity} must be positive"
    if instrument is None:
        return None

    minimum = instrument.min_quantity
    if minimum is not None and quantity < minimum.as_decimal():
        return f"ORDER_SIZE_BELOW_MIN: {quantity} < {minimum}"

    maximum = instrument.max_quantity
    if maximum is not None and quantity > maximum.as_decimal():
        return f"ORDER_SIZE_ABOVE_MAX: {quantity} > {maximum}"

    increment = instrument.size_increment.as_decimal()
    if increment > 0 and quantity % increment != 0:
        return f"ORDER_SIZE_NOT_ON_STEP: {quantity} is not a multiple of {increment}"

    return None


def _time_in_force(order: Order) -> str:
    if order.order_type == OrderType.MARKET:
        return "ioc"  # Gate market orders are `price=0` immediate-or-cancel
    if order.is_post_only:
        return "poc"

    return _TIME_IN_FORCE.get(order.time_in_force, "gtc")


def _time_in_force_from_str(value: str) -> TimeInForce:
    if value == "poc":
        return TimeInForce.GTC

    for time_in_force, name in _TIME_IN_FORCE.items():
        if name == value:
            return time_in_force

    return TimeInForce.GTC


def _price_order_size(initial: dict[str, Any]) -> Decimal | None:
    """小数张字段 amount 优先。保留 Gate 用来表示全平的零值。"""
    amount = initial.get("amount")
    size = _to_decimal(amount if amount is not None and amount != "" else initial.get("size"))
    return size if size is not None and size.is_finite() else None


def _order_status(data: dict[str, Any]) -> OrderStatus:
    size = abs(_to_decimal(data.get("size")) or Decimal(0))
    left = abs(_to_decimal(data.get("left")) or Decimal(0))
    is_partially_filled = 0 < left < size
    status = _FINISH_AS_STATUS.get(str(data.get("finish_as") or "").lower())

    if status is None:
        return OrderStatus.PARTIALLY_FILLED if is_partially_filled else OrderStatus.ACCEPTED

    # The order has ended and can no longer trade. What it traded before it was cancelled
    # (an IOC remainder, a manual cancel, a reduce-only cut) stays in the report's filled
    # quantity. Reported as PARTIALLY_FILLED it would stay open locally forever.
    return status


def _text_value(client_order_id: ClientOrderId) -> str:
    """The Nautilus client order ID as Gate's `text` carries it (illegal characters replaced)."""
    return _TEXT_ALLOWED.sub("-", client_order_id.value)


def _text_too_long(client_order_id: ClientOrderId) -> str | None:
    """A rejection reason when the client order ID does not fit Gate's `text`, else None.

    Gate keeps 28 bytes after `t-`. A longer ID cannot be truncated: the venue would echo the
    first 28 bytes on every report and fill, an ID no cached order has, so the order's fills
    would land on a new external order instead of the order that placed them.
    """
    length = len(_text_value(client_order_id).encode())

    if length > _TEXT_MAX_LEN:
        return f"CLIENT_ORDER_ID_TOO_LONG: {length} > {_TEXT_MAX_LEN} bytes"

    return None


def _order_text(client_order_id: ClientOrderId) -> str:
    """Return the Gate order text encoding the Nautilus client order ID.

    Raises
    ------
    ValueError
        If the ID does not fit Gate's 28-byte `text`.
    """
    reason = _text_too_long(client_order_id)

    if reason is not None:
        raise ValueError(reason)

    return f"t-{_text_value(client_order_id)}"


def _client_order_id(data: dict[str, Any]) -> ClientOrderId | None:
    text = data.get("text")

    if not text or not str(text).startswith("t-"):
        return None

    return ClientOrderId(str(text)[2:])


def _futures_account_balance(
    currency: Currency,
    total: Decimal,
    unrealised_pnl: Decimal,
    locked: Decimal,
) -> AccountBalance:
    """Round equity and locked to currency precision, then derive free.

    ``Money`` rounds each amount independently. ``free = equity - locked``
    computed before that rounding can miss ``total - locked`` by one unit.
    """
    quantum = Decimal(1).scaleb(-currency.precision)
    equity = (total + unrealised_pnl).quantize(quantum)
    locked = min(locked, equity) if equity > 0 else Decimal(0)
    locked = locked.quantize(quantum)
    total_money = Money(equity, currency)
    locked_money = Money(locked, currency)

    return AccountBalance(
        total=total_money,
        locked=locked_money,
        free=total_money - locked_money,
    )


def _is_order_not_found(error: BaseException) -> bool:
    """Gate 明确回答查无订单。

    Rust HTTP 客户端报 ``Gate.io API error (HTTP 404) ORDER_NOT_FOUND: ...``，条件单接口报
    ``GET ... failed: 404 {"label":"ORDER_NOT_FOUND",...}``；传输失败的报错里没有这个标签。
    """
    return "ORDER_NOT_FOUND" in str(error).upper()


_HTTP_FAILURE_STATUS = re.compile(r" failed: (\d{3}) ")


def _price_order_submit_refused(error: BaseException) -> bool:
    """条件单 POST 没有建单：Gate 以 4xx 拒绝，或请求根本没发出（缺凭据）。

    超时、断线和 5xx 时请求可能已被受理，结果未知。
    """
    match = _HTTP_FAILURE_STATUS.search(str(error))
    if match is not None:
        return 400 <= int(match.group(1)) < 500
    return isinstance(error, RuntimeError) and "requires credentials" in str(error)


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None

    try:
        return Decimal(str(value))
    except (ArithmeticError, ValueError):
        return None


def _to_unix_nanos(value: Any) -> int:
    """Convert Gate.io Unix seconds (optionally fractional) to Unix nanoseconds."""
    if value is None or value == "":
        return 0

    try:
        # Gate resolves to milliseconds at best
        return int(round(float(value) * 1_000)) * 1_000_000
    except (TypeError, ValueError):
        return 0
