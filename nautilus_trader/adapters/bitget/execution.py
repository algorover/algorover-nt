"""Bitget live execution client.

Placement and cancellation use the private WebSocket Trade channel. A 25002
response means that channel refused the operation, so the same order is sent
again over signed REST. Account reads, order queries and fills stay on REST.

Stops, touched orders and trailing stops are strategy orders with their own id and
endpoints; ``strategy_orders.py`` reads them.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import inspect
import json
import re
from typing import Any

from nautilus_trader.adapters.bitget.config import BitgetExecClientConfig
from nautilus_trader.adapters.bitget.constants import BITGET_VENUE
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.http import create_bitget_ws_trade_client
from nautilus_trader.adapters.bitget.http import response_rows
from nautilus_trader.adapters.bitget.http import unwrap_response_data
from nautilus_trader.adapters.bitget.providers import BitgetInstrumentProvider
from nautilus_trader.adapters.bitget.strategy_orders import STRATEGY_TYPES
from nautilus_trader.adapters.bitget.strategy_orders import BitgetStrategyReports
from nautilus_trader.adapters.bitget.symbol import bitget_instrument_id
from nautilus_trader.adapters.bitget.symbol import has_positions
from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id
from nautilus_trader.adapters.trade_channel import TradeChannelGuard
from nautilus_trader.adapters.trade_channel import TradeResultUnconfirmed
from nautilus_trader.adapters.trade_channel import is_uncertain_trade_result
from nautilus_trader.adapters.trade_channel import trade_socket_ready
from nautilus_trader.adapters.bitget.trade_http import BitgetOfficialTrade
from nautilus_trader.adapters.bitget.trade_http import _ORDER_TYPES
from nautilus_trader.adapters.bitget.trade_http import is_official_strategy
from nautilus_trader.adapters.bitget.trade_http import strategy_rejection
from nautilus_trader.adapters.oms import hedge_leg
from nautilus_trader.adapters.oms import oms_from_config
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
from nautilus_trader.execution.messages import SubmitOrder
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
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


# Basic Mode scope, see docs/superpowers/plans/2026-08-12-bitget-uta-basic-adapter.md
_SUPPORTED_PRODUCT_TYPES: frozenset[BitgetProductType] = frozenset(
    {
        BitgetProductType.SPOT,
        BitgetProductType.USDT_FUTURES,
        BitgetProductType.USDC_FUTURES,
    },
)

_ORDER_SIDES: dict[OrderSide, str] = {
    OrderSide.BUY: "buy",
    OrderSide.SELL: "sell",
}

_TIME_IN_FORCE: dict[TimeInForce, str] = {
    TimeInForce.GTC: "gtc",
    TimeInForce.IOC: "ioc",
    TimeInForce.FOK: "fok",
}

_ORDER_STATUS: dict[str, OrderStatus] = {
    "live": OrderStatus.ACCEPTED,
    "new": OrderStatus.ACCEPTED,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "cancelled": OrderStatus.CANCELED,
    "canceled": OrderStatus.CANCELED,
}

_POSITION_SIDES: dict[str, PositionSide] = {
    "long": PositionSide.LONG,
    "short": PositionSide.SHORT,
}

_LIQUIDITY_SIDES: dict[str, LiquiditySide] = {
    "maker": LiquiditySide.MAKER,
    "taker": LiquiditySide.TAKER,
}

# Bitget: clientOid is 1..32 of `.A-Z:/a-z0-9_-`.
_CLIENT_OID_RE = re.compile(r"^[\.A-Z:/a-z0-9_-]{1,32}$")
# WebSocket and REST both format this as "... error 25002: ...".
_ERROR_CODE_RE = re.compile(r"\berror (\d+):")
# These settings reads are mid-migration. Placing into them is refused up front.
_SWITCHING_ACCOUNT_MODES = frozenset({"upgrading", "switching"})

# UTA fill and order history each reject a single query wider than 30 days.
_FILL_WINDOW_MS = 30 * 24 * 60 * 60 * 1000
_FILL_PAGE_LIMIT = 100
_FILL_MAX_PAGES = 10
_HISTORY_PAGE_LIMIT = _FILL_PAGE_LIMIT
_HISTORY_MAX_PAGES = _FILL_MAX_PAGES


class BitgetExecutionClient(BitgetOfficialTrade, BitgetStrategyReports, LiveExecutionClient):
    """
    Provides an execution client for the Bitget centralized crypto exchange.

    Order placement and cancellation go through the private WebSocket Trade channel,
    while order, fill, position and account queries use REST. Strategy orders (stops,
    touched orders, trailing stops) are placed, read and cancelled on their own REST
    endpoints.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.bitget.BitgetHttpClient
        The Bitget HTTP client.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : BitgetInstrumentProvider
        The instrument provider.
    config : BitgetExecClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: BitgetInstrumentProvider,
        config: BitgetExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or BITGET_VENUE.value),
            venue=BITGET_VENUE,
            oms_type=oms_from_config(config.oms_type, OmsType.NETTING),
            account_type=AccountType.MARGIN,
            base_currency=None,  # Multi-currency unified trading account
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        self._instrument_provider: BitgetInstrumentProvider = instrument_provider
        self._config = config
        self._environment = config.resolved_environment()
        self._http_client = client
        self._ws_client: Any | None = None
        self._trade_channel = TradeChannelGuard(self)
        self._account_settings: dict[str, Any] | None = None
        # Set after the trade channel returns 25002. Later orders skip that channel.
        self._ws_place_unsupported = False
        # Set when REST also returns 25002, so the next order is denied before it is sent.
        self._place_blocked_reason: str | None = None

        self._log.info(f"environment={self._environment.value}", LogColor.BLUE)
        self._log.info(
            f"product_types={[p.value for p in config.product_types]}",
            LogColor.BLUE,
        )

        self._set_account_id(AccountId(f"{name or BITGET_VENUE.value}-master"))

    @property
    def instrument_provider(self) -> BitgetInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        await self._update_account_state()
        await self._load_account_settings()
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
            self._log.info("Disconnected private WebSocket Trade channel", LogColor.BLUE)
        except Exception as e:
            self._log.warning(f"Failed to close private WebSocket Trade channel: {e}")
        finally:
            self._ws_client = None

    async def _connect_ws_trade_client(self) -> None:
        if not (self._config.api_key and self._config.api_secret and self._config.api_passphrase):
            self._log.warning(
                "Cannot connect private WebSocket Trade channel: "
                "`api_key`, `api_secret` and `api_passphrase` are all required",
            )
            return

        self._ws_client = create_bitget_ws_trade_client(
            api_key=self._config.api_key,
            api_secret=self._config.api_secret,
            api_passphrase=self._config.api_passphrase,
            demo=self._environment.is_demo,
            api_code=self._config.broker_id,
        )
        await self._ws_client.connect()
        self._log.info("Connected private WebSocket Trade channel", LogColor.GREEN)

    async def _load_account_settings(self) -> None:
        try:
            payload = await self._http_client.get_account_settings()
        except Exception as e:
            self._log.warning(f"Failed to read Bitget account settings: {e}")
            return

        if isinstance(payload, (str, bytes)):
            payload = json.loads(payload)
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict):
            self._log.warning(f"Bitget account settings had no data object: {payload}")
            return

        self._account_settings = data
        self._log.info(
            "Bitget account "
            f"mode={data.get('accountMode')} "
            f"level={data.get('accountLevel')} "
            f"hold={data.get('holdMode')}",
            LogColor.BLUE,
        )

    async def _update_account_state(self) -> None:
        try:
            payload = await self._http_client.get_account_assets()
        except Exception as e:
            self._log.error(f"Failed to request account assets: {e}")
            return

        data = unwrap_response_data(payload)
        assets = data.get("assets") if isinstance(data, dict) else None
        balances: list[AccountBalance] = []

        for asset in assets or []:
            balance = _parse_account_balance(asset)
            if balance is not None:
                balances.append(balance)

        if not balances:
            self._log.warning("Account assets response contained no non-zero balances")

        self.generate_account_state(
            balances=balances,
            margins=[],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )

    # -- EXECUTION REPORTS ------------------------------------------------------------------------

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        instrument_id = command.instrument_id
        venue_order_id = command.venue_order_id

        if venue_order_id is None and command.client_order_id is not None:
            order = self._cache.order(command.client_order_id)
            if order is not None:
                venue_order_id = order.venue_order_id
                instrument_id = instrument_id or order.instrument_id

        client_order_id = command.client_order_id
        if instrument_id is None or (venue_order_id is None and client_order_id is None):
            self._log.warning(
                "Cannot generate OrderStatusReport: "
                "an `instrument_id` and either `venue_order_id` or `client_order_id` are required",
            )
            return None

        try:
            raw_symbol, product_type = parse_bitget_instrument_id(instrument_id)
        except ValueError as e:
            self._log.error(f"Cannot generate OrderStatusReport: {e}")
            return None

        order_label = venue_order_id or client_order_id
        strategy_kind = self._strategy_kind(venue_order_id, client_order_id)
        if strategy_kind is not None:
            # order-info answers 25204 for a strategy order id.
            return await self._strategy_order_report_or_raise(
                product_type, venue_order_id, client_order_id, strategy_kind,
            )

        try:
            payload = await self._http_client.get_order(
                product_type.value,
                raw_symbol,
                "" if venue_order_id is None else venue_order_id.value,
                None if client_order_id is None else client_order_id.value,
            )
        except Exception as e:
            if bitget_error_code(e) == "25204" and self._may_be_strategy_order(venue_order_id, client_order_id):
                # After a restart nothing local says what kind of order this is.
                report = await self._strategy_order_report_or_raise(
                    product_type, venue_order_id, client_order_id, None,
                )
                if report is not None:
                    return report
            # A failed read is not "the order does not exist". Callers must not reject it.
            self._log.error(f"Failed to request order {order_label}: {e}")
            raise

        data = unwrap_response_data(payload)
        if not isinstance(data, dict) or not data:
            self._log.warning(f"Order {order_label} not found on Bitget")
            return None

        return self._parse_order_status_report(data, product_type)

    async def _strategy_order_report_or_raise(
        self,
        product_type: BitgetProductType,
        venue_order_id: VenueOrderId | None,
        client_order_id: ClientOrderId | None,
        kind: str | None,
    ) -> OrderStatusReport | None:
        try:
            return await self._strategy_order_report(product_type, venue_order_id, client_order_id, kind)
        except Exception as e:
            # A failed read is not "the order does not exist". Callers must not reject it.
            self._log.error(f"Failed to request strategy order {venue_order_id or client_order_id}: {e}")
            raise

    def _may_be_strategy_order(
        self,
        venue_order_id: VenueOrderId | None,
        client_order_id: ClientOrderId | None,
    ) -> bool:
        """Whether an id ``order-info`` does not know could be a strategy order: nothing local says it is not."""
        order_id = venue_order_id.value if venue_order_id is not None else ""
        if ":" in order_id or order_id in self._official_orders():
            return False
        return self._local_order(order_id, client_order_id.value if client_order_id is not None else "") is None

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        queries: list[tuple[BitgetProductType, str | None]]

        if command.instrument_id is not None:
            try:
                raw_symbol, product_type = parse_bitget_instrument_id(command.instrument_id)
            except ValueError as e:
                self._log.error(f"Cannot generate OrderStatusReports: {e}")
                return []
            queries = [(product_type, raw_symbol)]
        else:
            queries = [(product_type, None) for product_type in self._traded_product_types()]

        # A filled market order leaves the unfilled list immediately. open_only false
        # must also read history, or reconciliation treats the fill as a missing order.
        open_only = bool(getattr(command, "open_only", True))
        history_start_ms: int | None = None
        history_end_ms: int | None = None
        if not open_only:
            history_start_ms, history_end_ms, clamped = _fill_time_window(
                getattr(command, "start", None),
                getattr(command, "end", None),
            )
            if clamped:
                self._log.warning(
                    "Bitget order history accepts at most 30 days per query; "
                    "the requested window was narrowed to the latest 30 days",
                )

        reports: list[OrderStatusReport] = []
        seen_order_ids: set[str] = set()

        for product_type, raw_symbol in queries:
            # Strategy orders first: a triggered one names its sub-orders here, and the regular
            # lists below then leave those out.
            try:
                strategy_reports = await self._strategy_order_reports(
                    product_type,
                    raw_symbol,
                    open_only,
                    history_start_ms,
                    history_end_ms,
                )
            except Exception as e:
                self._log.error(
                    f"Failed to request strategy orders for {product_type.value}: {e}",
                )
            else:
                for strategy_report in strategy_reports:
                    seen_order_ids.add(strategy_report.venue_order_id.value)
                    reports.append(strategy_report)

            try:
                payload = await self._http_client.get_open_orders(product_type.value, raw_symbol)
            except Exception as e:
                self._log.error(
                    f"Failed to request open orders for {product_type.value}: {e}",
                )
            else:
                await self._append_order_reports(
                    reports,
                    seen_order_ids,
                    response_rows(payload),
                    product_type,
                )

            if open_only:
                continue

            try:
                rows = await self._request_history_order_rows(
                    product_type,
                    raw_symbol,
                    history_start_ms,
                    history_end_ms,
                )
            except Exception as e:
                self._log.error(
                    f"Failed to request order history for {product_type.value}: {e}",
                )
                continue

            await self._append_order_reports(reports, seen_order_ids, rows, product_type)

        self._log.info(f"Received {len(reports)} OrderStatusReport(s)")
        return reports

    async def _append_order_reports(
        self,
        reports: list[OrderStatusReport],
        seen_order_ids: set[str],
        rows: list[Any],
        product_type: BitgetProductType,
    ) -> None:
        # The regular order a triggered strategy order placed is told by that strategy order's report.
        undecided = await self._undecided_strategy_children(product_type, rows)
        children = self._strategy_children()
        for row in rows:
            if not isinstance(row, dict):
                continue
            order_id = str(row.get("orderId") or "")
            if order_id and (order_id in seen_order_ids or order_id in children or order_id in undecided):
                continue
            report = self._parse_order_status_report(row, product_type)
            if report is None:
                continue
            if order_id:
                seen_order_ids.add(order_id)
            reports.append(report)

    async def _request_history_order_rows(
        self,
        product_type: BitgetProductType,
        raw_symbol: str | None,
        start_ms: int | None,
        end_ms: int | None,
    ) -> list[Any]:
        rows: list[Any] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()

        for _ in range(_HISTORY_MAX_PAGES):
            payload = await self._http_client.get_history_orders(
                product_type.value,
                raw_symbol,
                start_ms,
                end_ms,
                _HISTORY_PAGE_LIMIT,
                cursor,
            )
            page = response_rows(payload)
            if raw_symbol is None:
                rows.extend(page)
            else:
                rows.extend(
                    row
                    for row in page
                    if isinstance(row, dict) and str(row.get("symbol", "")).upper() == raw_symbol
                )
            data = unwrap_response_data(payload)
            next_cursor = data.get("cursor") if isinstance(data, dict) else None
            next_cursor = str(next_cursor) if next_cursor else None
            if not page or not next_cursor or next_cursor in seen_cursors:
                break
            seen_cursors.add(next_cursor)
            cursor = next_cursor

        return rows

    async def generate_fill_reports(
        self,
        command: GenerateFillReports,
    ) -> list[FillReport]:
        queries: list[tuple[BitgetProductType, str | None]]

        if command.instrument_id is not None:
            try:
                raw_symbol, product_type = parse_bitget_instrument_id(command.instrument_id)
            except ValueError as e:
                self._log.error(f"Cannot generate FillReports: {e}")
                return []
            queries = [(product_type, raw_symbol)]
        else:
            queries = [(product_type, None) for product_type in self._traded_product_types()]

        order_id = command.venue_order_id.value if command.venue_order_id is not None else None
        start_ms, end_ms, clamped = _fill_time_window(command.start, command.end)
        if clamped:
            self._log.warning(
                "Bitget fill history accepts at most 30 days per query; "
                "the requested window was narrowed to the latest 30 days",
            )
        reports: list[FillReport] = []

        for product_type, raw_symbol in queries:
            try:
                rows = await self._request_order_fill_rows(product_type, order_id, start_ms, end_ms)
                undecided = await self._undecided_strategy_children(product_type, rows)
            except Exception as e:
                self._log.error(f"Failed to request fills for {product_type.value}: {e}")
                continue

            for row in rows:
                if not isinstance(row, dict):
                    continue
                if raw_symbol is not None and str(row.get("symbol", "")).upper() != raw_symbol:
                    continue
                if str(row.get("orderId") or "") in undecided:
                    continue
                report = self._parse_fill_report(row, product_type)
                if report is not None:
                    reports.append(report)

        self._log.info(f"Received {len(reports)} FillReport(s)")
        return reports

    async def _request_order_fill_rows(
        self,
        product_type: BitgetProductType,
        order_id: str | None,
        start_ms: int | None,
        end_ms: int | None,
    ) -> list[Any]:
        """Fill rows of the window, or of one order. A strategy order's fills are those of its sub-orders."""
        if order_id is None or self._official_orders().get(order_id) not in STRATEGY_TYPES:
            return await self._request_fill_rows(product_type, order_id, start_ms, end_ms)

        rows: list[Any] = []
        for child in (await self._strategy_sub_orders(order_id)).ids:
            rows.extend(await self._request_fill_rows(product_type, child, start_ms, end_ms))
        return rows

    async def _request_fill_rows(
        self,
        product_type: BitgetProductType,
        order_id: str | None,
        start_ms: int | None,
        end_ms: int | None,
    ) -> list[Any]:
        rows: list[Any] = []
        cursor: str | None = None
        seen: set[str] = set()

        for _ in range(_FILL_MAX_PAGES):
            payload = await self._http_client.get_order_fills(
                product_type.value,
                order_id,
                start_ms,
                end_ms,
                _FILL_PAGE_LIMIT,
                cursor,
            )
            page = response_rows(payload)
            rows.extend(page)
            data = unwrap_response_data(payload)
            next_cursor = data.get("cursor") if isinstance(data, dict) else None
            next_cursor = str(next_cursor) if next_cursor else None
            if not page or not next_cursor or next_cursor in seen:
                break
            seen.add(next_cursor)
            cursor = next_cursor

        return rows

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        queries: list[tuple[BitgetProductType, str | None]]

        if command.instrument_id is not None:
            try:
                raw_symbol, product_type = parse_bitget_instrument_id(command.instrument_id)
            except ValueError as e:
                self._log.error(f"Cannot generate PositionStatusReports: {e}")
                return []

            if not has_positions(product_type):
                return []

            queries = [(product_type, raw_symbol)]
        else:
            queries = [
                (product_type, None)
                for product_type in self._traded_product_types()
                if has_positions(product_type)
            ]

        reports: list[PositionStatusReport] = []

        for product_type, raw_symbol in queries:
            try:
                payload = await self._http_client.get_positions(product_type.value, raw_symbol)
            except Exception as e:
                self._log.error(f"Failed to request positions for {product_type.value}: {e}")
                # A failed query is not an empty account (the position check reads an empty list as flat).
                raise

            for row in response_rows(payload):
                report = self._parse_position_status_report(row, product_type)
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

        raw_symbol, product_type = parse_bitget_instrument_id(order.instrument_id)

        pos_side = None
        reduce_only = order.is_reduce_only
        if self.oms_type == OmsType.HEDGING and has_positions(product_type):
            pos_side = hedge_leg(
                None if order.position_id is None else str(order.position_id),
                _ORDER_SIDES.get(order.side, ""),
                order.is_reduce_only,
            )
            if pos_side is None:
                self.generate_order_denied(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason="hedge order has no long or short leg",
                    ts_event=self._clock.timestamp_ns(),
                )
                return
            reduce_only = False
            if not _accepts_keyword(self._ws_client.place_order, "pos_side"):
                self.generate_order_denied(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason="this Bitget client build cannot send hedge posSide",
                    ts_event=self._clock.timestamp_ns(),
                )
                return

        if self._account_settings is None:
            await self._load_account_settings()

        restriction = place_restriction(
            self._account_settings,
            client_order_id=order.client_order_id.value,
            futures=has_positions(product_type),
            pos_side=pos_side,
        )
        if restriction is None:
            restriction = self._place_blocked_reason
        if restriction is not None:
            self._log.error(f"Cannot submit order {order.client_order_id}: {restriction}")
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=restriction,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if is_official_strategy(order.order_type):
            await self._submit_strategy_order(order, product_type, raw_symbol, pos_side, reduce_only)
            return

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

        submit = {
            "category": product_type.ws_inst_type,
            "symbol": raw_symbol,
            "side": _ORDER_SIDES[order.side],
            "order_type": _ORDER_TYPES[order.order_type],
            "qty": str(order.quantity),
            "price": str(order.price) if order.has_price else None,
            "time_in_force": _time_in_force(order),
            "client_oid": order.client_order_id.value,
            "reduce_only": reduce_only,
        }
        if pos_side is not None:
            submit["pos_side"] = pos_side

        try:
            venue_order_id = await self._place(product_type, raw_symbol, submit)
        except TradeResultUnconfirmed as e:
            self._log.error(
                f"Place order {order.client_order_id} is unconfirmed after the trade channel failed: {e}",
            )
            return
        except Exception as e:
            self._log.error(f"Failed to place order {order.client_order_id}: {e}")
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(e),
                ts_event=self._clock.timestamp_ns(),
            )
            return

        if venue_order_id is None:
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
        if await self._cancel_official_order(
            instrument_id, client_order_id, venue_order_id, strategy_id,
        ):
            return
        if self._ws_client is None:
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                "WEBSOCKET_TRADE_CHANNEL_NOT_CONNECTED",
            )
            return

        if venue_order_id is None:
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                "VENUE_ORDER_ID_NONE",
            )
            return

        try:
            raw_symbol, product_type = parse_bitget_instrument_id(instrument_id)
        except ValueError as e:
            self._reject_cancel(
                instrument_id,
                client_order_id,
                venue_order_id,
                strategy_id,
                str(e),
            )
            return

        try:
            await self._cancel_on_venue(product_type, raw_symbol, venue_order_id.value)
        except TradeResultUnconfirmed as e:
            self._log.error(f"Cancel of {client_order_id} is unconfirmed: {e}")
            return
        except Exception as e:
            self._log.error(f"Failed to cancel order {venue_order_id}: {e}")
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

    async def _place(self, product_type: BitgetProductType, raw_symbol: str, submit: dict[str, Any]) -> str | None:
        if not self._ws_place_unsupported:
            try:
                result = await self._ws_client.place_order(**submit)
            except Exception as error:
                if bitget_error_code(error) == "25002":
                    self._ws_place_unsupported = True
                    self._log.warning(
                        "Bitget WebSocket place-order returned 25002; placing the same order over REST",
                    )
                elif is_uncertain_trade_result(error):
                    found = await self._trade_channel.recover(
                        error,
                        lambda: self._order_id_for_client(
                            product_type,
                            raw_symbol,
                            str(submit["client_oid"]),
                        ),
                    )
                    if found:
                        return found
                    raise
                else:
                    raise
            else:
                return _extract_order_id(result)

        try:
            return await self._place_order_rest(product_type, raw_symbol, submit)
        except Exception as error:
            if bitget_error_code(error) != "25002" and "REST place-order is unavailable" not in str(error):
                raise
            await self._load_account_settings()
            self._place_blocked_reason = unsupported_place_reason(
                self._account_settings,
                rest_unavailable="REST place-order is unavailable" in str(error),
            )
            raise RuntimeError(self._place_blocked_reason) from error

    async def _place_order_rest(
        self,
        product_type: BitgetProductType,
        raw_symbol: str,
        submit: dict[str, Any],
    ) -> str:
        method = getattr(self._http_client, "place_order", None)
        if method is None:
            raise RuntimeError("REST place-order is unavailable in this Bitget build")

        body = rest_place_body(product_type.value, raw_symbol, submit, self._account_settings)
        try:
            payload = await method(json.dumps(body))
        except Exception as error:
            if bitget_error_code(error) != "25212":
                raise
            found = await self._order_id_for_client(product_type, raw_symbol, str(submit["client_oid"]))
            if found:
                return found
            raise

        order_id = _extract_order_id(payload)
        if not order_id:
            raise RuntimeError(f"Bitget REST place-order returned no order id: {payload}")
        return order_id

    async def _order_id_for_client(
        self,
        product_type: BitgetProductType,
        raw_symbol: str,
        client_oid: str,
        *,
        order_id: str = "",
    ) -> str | None:
        payload = await self._http_client.get_order(
            product_type.value,
            raw_symbol,
            order_id,
            client_oid or None,
        )
        return _extract_order_id(payload)

    async def _cancel_on_venue(
        self,
        product_type: BitgetProductType,
        raw_symbol: str,
        order_id: str,
    ) -> None:
        if not self._ws_place_unsupported:
            try:
                await self._ws_client.cancel_order(
                    category=product_type.ws_inst_type,
                    order_id=order_id,
                )
            except Exception as error:
                if bitget_error_code(error) == "25002":
                    self._ws_place_unsupported = True
                    self._log.warning(
                        f"Bitget WebSocket cancel-order returned 25002; cancelling {order_id} over REST",
                    )
                elif is_uncertain_trade_result(error):
                    found = await self._trade_channel.recover(
                        error,
                        lambda: self._order_id_for_client(
                            product_type,
                            raw_symbol,
                            "",
                            order_id=order_id,
                        ),
                    )
                    if not found:
                        raise TradeResultUnconfirmed(str(error))
                    try:
                        await self._ws_client.cancel_order(
                            category=product_type.ws_inst_type,
                            order_id=order_id,
                        )
                    except Exception as retry_error:
                        if is_uncertain_trade_result(retry_error):
                            raise TradeResultUnconfirmed(str(retry_error)) from retry_error
                        raise
                    return
                else:
                    raise
            else:
                return

        await self._cancel_order_rest(product_type, raw_symbol, order_id)

    async def _cancel_order_rest(
        self,
        product_type: BitgetProductType,
        raw_symbol: str,
        order_id: str,
    ) -> None:
        method = getattr(self._http_client, "cancel_order", None)
        if method is None:
            raise RuntimeError("REST cancel-order is unavailable in this Bitget build")
        await method(product_type.value, raw_symbol, order_id)

    # -- PARSING ----------------------------------------------------------------------------------

    def _traded_product_types(self) -> list[BitgetProductType]:
        return [
            product_type
            for product_type in self._config.product_types
            if product_type in _SUPPORTED_PRODUCT_TYPES
        ]

    def _validate_order(self, order: Order) -> str | None:
        try:
            _, product_type = parse_bitget_instrument_id(order.instrument_id)
        except ValueError as e:
            return str(e)

        if product_type not in _SUPPORTED_PRODUCT_TYPES:
            return f"UNSUPPORTED_PRODUCT_TYPE: {product_type.value}"
        if order.order_type not in _ORDER_TYPES:
            return f"UNSUPPORTED_ORDER_TYPE: {order.type_string()}"
        rejection = strategy_rejection(order, product_type.value)
        if rejection is not None:
            return rejection
        if order.is_quote_quantity:
            return "UNSUPPORTED_QUOTE_QUANTITY"
        if order.is_reduce_only and not has_positions(product_type):
            return "UNSUPPORTED_REDUCE_ONLY: Bitget reduce-only applies to futures"
        if _ORDER_TYPES[order.order_type] in {"market", "limit"} and not trade_socket_ready(self):
            return "WEBSOCKET_TRADE_CHANNEL_NOT_CONNECTED"

        return None

    def _find_instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        instrument = self._cache.instrument(instrument_id)
        if instrument is None:
            instrument = self._instrument_provider.find(instrument_id)

        return instrument

    def _parse_order_status_report(
        self,
        data: dict[str, Any],
        product_type: BitgetProductType,
    ) -> OrderStatusReport | None:
        raw_symbol = data.get("symbol")
        order_id = data.get("orderId")

        if not raw_symbol or not order_id:
            self._log.warning(f"Skipping order row without `symbol` or `orderId`: {data}")
            return None

        instrument_id = bitget_instrument_id(raw_symbol, product_type)
        instrument = self._find_instrument(instrument_id)

        if instrument is None:
            self._log.warning(f"Cannot parse order report: instrument {instrument_id} not found")
            return None

        order_status = _ORDER_STATUS.get(str(data.get("orderStatus", "")).lower())
        order_side = _order_side_from_str(str(data.get("side", "")).lower())
        order_type = _order_type_from_str(str(data.get("orderType", "")).lower())

        if order_status is None or order_side is None or order_type is None:
            self._log.warning(f"Skipping order row with unrecognized enums: {data}")
            return None

        ts_created = _to_unix_nanos(data.get("createdTime"))
        ts_updated = _to_unix_nanos(data.get("updatedTime")) or ts_created
        raw_time_in_force = str(data.get("timeInForce", "")).lower()
        price = _to_decimal(data.get("price"))

        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument_id,
            venue_order_id=VenueOrderId(str(order_id)),
            order_side=order_side,
            order_type=order_type,
            time_in_force=_time_in_force_from_str(raw_time_in_force),
            order_status=order_status,
            quantity=instrument.make_qty(_to_decimal(data.get("qty")) or Decimal(0)),
            filled_qty=instrument.make_qty(_to_decimal(data.get("cumExecQty")) or Decimal(0)),
            report_id=UUID4(),
            ts_accepted=ts_created,
            ts_last=ts_updated,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=_client_order_id(data),
            price=instrument.make_price(price) if price else None,
            avg_px=_to_decimal(data.get("avgPrice")),
            post_only=raw_time_in_force == "post_only",
            reduce_only=str(data.get("reduceOnly", "")).lower() == "yes",
        )

    def _parse_fill_report(
        self,
        data: dict[str, Any],
        product_type: BitgetProductType,
    ) -> FillReport | None:
        raw_symbol = data.get("symbol")
        order_id = data.get("orderId")
        trade_id = data.get("execId")

        if not raw_symbol or not order_id or not trade_id:
            self._log.warning(
                f"Skipping fill row without `symbol`, `orderId` or `execId`: {data}",
            )
            return None

        instrument_id = bitget_instrument_id(raw_symbol, product_type)
        instrument = self._find_instrument(instrument_id)
        if instrument is None:
            self._log.warning(f"Cannot parse fill report: instrument {instrument_id} not found")
            return None

        order_side = _order_side_from_str(str(data.get("side", "")).lower())
        if order_side is None:
            self._log.warning(f"Skipping fill row with unrecognized side: {data}")
            return None

        ts_event = (
            _to_unix_nanos(data.get("updatedTime"))
            or _to_unix_nanos(data.get("createdTime"))
            or self._clock.timestamp_ns()
        )

        client_order_id = _client_order_id(data)
        strategy_order_id = self._strategy_children().get(str(order_id))
        if strategy_order_id is not None:
            # The fill of a sub-order belongs to the strategy order that placed it.
            order_id = strategy_order_id
            client_order_id = self._cache.client_order_id(VenueOrderId(strategy_order_id))

        return FillReport(
            account_id=self.account_id,
            instrument_id=instrument_id,
            venue_order_id=VenueOrderId(str(order_id)),
            trade_id=TradeId(str(trade_id)),
            order_side=order_side,
            last_qty=instrument.make_qty(_to_decimal(data.get("execQty")) or Decimal(0)),
            last_px=instrument.make_price(_to_decimal(data.get("execPrice")) or Decimal(0)),
            commission=_fill_commission(data, instrument),
            liquidity_side=_LIQUIDITY_SIDES.get(
                str(data.get("tradeScope", "")).lower(),
                LiquiditySide.NO_LIQUIDITY_SIDE,
            ),
            report_id=UUID4(),
            ts_event=ts_event,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=client_order_id,
        )

    def _parse_position_status_report(
        self,
        data: dict[str, Any],
        product_type: BitgetProductType,
    ) -> PositionStatusReport | None:
        raw_symbol = data.get("symbol")

        if not raw_symbol:
            self._log.warning(f"Skipping position row without `symbol`: {data}")
            return None

        instrument_id = bitget_instrument_id(raw_symbol, product_type)
        instrument = self._find_instrument(instrument_id)

        if instrument is None:
            self._log.warning(
                f"Cannot parse position report: instrument {instrument_id} not found",
            )
            return None

        quantity = _to_decimal(data.get("total")) or Decimal(0)
        position_side = _POSITION_SIDES.get(str(data.get("posSide", "")).lower())

        if quantity == 0 or position_side is None:
            position_side = PositionSide.FLAT
            quantity = Decimal(0)

        return PositionStatusReport(
            account_id=self.account_id,
            instrument_id=instrument_id,
            position_side=position_side,
            quantity=instrument.make_qty(quantity),
            report_id=UUID4(),
            ts_last=_to_unix_nanos(data.get("updatedTime")) or self._clock.timestamp_ns(),
            ts_init=self._clock.timestamp_ns(),
            avg_px_open=_to_decimal(data.get("avgPrice")),
        )


def bitget_error_code(error: BaseException | str) -> str | None:
    """The numeric Bitget code in a client error string, if one is present."""
    match = _ERROR_CODE_RE.search(str(error))
    return match.group(1) if match else None


def _settings_text(settings: dict[str, Any] | None, *names: str) -> str:
    if not settings:
        return ""
    for name in names:
        value = settings.get(name)
        if value:
            return str(value)
    return ""


def place_restriction(
    settings: dict[str, Any] | None,
    *,
    client_order_id: str,
    futures: bool,
    pos_side: str | None,
) -> str | None:
    """A reason to deny the order before it is sent, or None when it may be sent.

    One-way opens (no ``posSide``) are allowed through. Bitget documents that shape,
    and a 25002 on it is handled by the REST fallback rather than guessed here.
    """
    if _CLIENT_OID_RE.fullmatch(client_order_id) is None:
        return (
            "Bitget clientOid must match ^[\\.A-Z:/a-z0-9_-]{1,32}$; "
            f"got {client_order_id!r} (length {len(client_order_id)})"
        )

    mode = _settings_text(settings, "accountMode", "account_mode")
    hold = _settings_text(settings, "holdMode", "hold_mode")
    if mode in _SWITCHING_ACCOUNT_MODES:
        return (
            f"Bitget accountMode={mode} is still switching; "
            "orders are refused until the account finishes moving to a stable mode"
        )
    if futures and hold == "hedge_mode" and not pos_side:
        return (
            "Bitget holdMode=hedge_mode requires posSide (long or short). "
            "This order would be sent as a one-way order and Bitget rejects it with 40774. "
            "Switch the account to one_way_mode, or set oms_type to HEDGING."
        )
    if futures and hold == "one_way_mode" and pos_side:
        return (
            "Bitget holdMode=one_way_mode rejects posSide. "
            "This order would be sent as a hedge order and Bitget rejects it with 40774. "
            "Use one-way (NETTING) orders on this account."
        )
    return None


def unsupported_place_reason(
    settings: dict[str, Any] | None,
    *,
    rest_unavailable: bool = False,
) -> str:
    """Rejection text after the trade channel returns 25002 and REST cannot place either."""
    parts = [
        f"{label}={value}"
        for label, value in (
            ("accountMode", _settings_text(settings, "accountMode", "account_mode")),
            ("accountLevel", _settings_text(settings, "accountLevel", "account_level")),
            ("holdMode", _settings_text(settings, "holdMode", "hold_mode")),
        )
        if value
    ]
    account = f" ({', '.join(parts)})" if parts else ""
    if rest_unavailable:
        detail = "This build has no REST place-order fallback"
    else:
        detail = (
            "The private WebSocket trade channel and REST place-order both refused it, "
            "so this account cannot place the order"
        )
    return f"Bitget refused this order with 25002 Unsupported operation{account}. {detail}."


def symbol_margin_mode(settings: dict[str, Any] | None, category: str, symbol: str) -> str | None:
    """The symbol's configured margin mode, when account settings list one."""
    rows = (settings or {}).get("symbolConfigList") or []
    if not isinstance(rows, list):
        return None
    for row in rows:
        if not isinstance(row, dict):
            continue
        if str(row.get("category", "")).upper() != category.upper():
            continue
        if str(row.get("symbol", "")).upper() != symbol.upper():
            continue
        mode = row.get("marginMode")
        if mode in {"crossed", "isolated"}:
            return str(mode)
    return None


def rest_place_body(
    category: str,
    symbol: str,
    submit: dict[str, Any],
    settings: dict[str, Any] | None,
) -> dict[str, Any]:
    """REST place-order body. ``reduceOnly`` is lowercase; hedge orders omit it."""
    body: dict[str, Any] = {
        "category": category,
        "symbol": symbol.upper(),
        "side": submit["side"],
        "orderType": submit["order_type"],
        "qty": submit["qty"],
        "timeInForce": submit["time_in_force"],
        "clientOid": submit["client_oid"],
    }
    if submit.get("price"):
        body["price"] = submit["price"]
    pos_side = submit.get("pos_side")
    if pos_side:
        body["posSide"] = pos_side
    elif submit.get("reduce_only"):
        body["reduceOnly"] = "yes"
    # Crossed is Bitget's default. Only an isolated symbol needs the field named.
    if symbol_margin_mode(settings, category, symbol) == "isolated":
        body["marginMode"] = "isolated"
    return body


def _time_in_force(order: Order) -> str:
    if order.is_post_only:
        return "post_only"

    return _TIME_IN_FORCE.get(order.time_in_force, "gtc")


def _time_in_force_from_str(value: str) -> TimeInForce:
    if value == "post_only":
        return TimeInForce.GTC

    for time_in_force, name in _TIME_IN_FORCE.items():
        if name == value:
            return time_in_force

    return TimeInForce.GTC


def _accepts_keyword(method: Any, name: str) -> bool:
    try:
        return name in inspect.signature(method).parameters
    except (TypeError, ValueError):
        return False


def _order_side_from_str(value: str) -> OrderSide | None:
    for order_side, name in _ORDER_SIDES.items():
        if name == value:
            return order_side

    return None


def _order_type_from_str(value: str) -> OrderType | None:
    for order_type, name in _ORDER_TYPES.items():
        if name == value:
            return order_type

    return None


def _client_order_id(data: dict[str, Any]) -> ClientOrderId | None:
    client_oid = data.get("clientOid")

    return ClientOrderId(str(client_oid)) if client_oid else None


def _extract_order_id(result: Any) -> str | None:
    order_id = getattr(result, "order_id", None)
    if order_id:
        return str(order_id)

    if not isinstance(result, dict):
        return None

    candidates: list[Any] = [result]
    data = result.get("data")
    if isinstance(data, dict):
        candidates.append(data)

    args = result.get("args")
    if isinstance(args, list) and args and isinstance(args[0], dict):
        candidates.append(args[0])

    for candidate in candidates:
        value = candidate.get("orderId")
        if value:
            return str(value)

    return None


def _parse_account_balance(asset: Any) -> AccountBalance | None:
    if not isinstance(asset, dict):
        return None

    coin = asset.get("coin")
    if not coin:
        return None

    currency = Currency.from_str(str(coin))
    free = Money(_to_decimal(asset.get("available")) or Decimal(0), currency)
    locked = Money(_to_decimal(asset.get("locked")) or Decimal(0), currency)

    return AccountBalance(total=free + locked, locked=locked, free=free)


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None

    try:
        return Decimal(str(value))
    except (ArithmeticError, ValueError):
        return None


def _fill_time_window(start: Any, end: Any) -> tuple[int | None, int | None, bool]:
    start_ms = _to_millis(start)
    end_ms = _to_millis(end)
    clamped = (
        start_ms is not None and end_ms is not None and end_ms - start_ms > _FILL_WINDOW_MS
    )
    if clamped and end_ms is not None:
        start_ms = end_ms - _FILL_WINDOW_MS

    return start_ms, end_ms, clamped


def _to_millis(value: Any) -> int | None:
    timestamp = getattr(value, "timestamp", None)
    if not callable(timestamp):
        return None

    return int(timestamp() * 1000)


def _fill_commission(data: dict[str, Any], instrument: Instrument) -> Money:
    details = data.get("feeDetail") or []
    if isinstance(details, dict):
        details = [details]

    for detail in details:
        if not isinstance(detail, dict):
            continue
        coin = detail.get("feeCoin")
        fee = _to_decimal(detail.get("fee"))
        if coin and fee is not None:
            return Money(fee, Currency.from_str(str(coin)))

    return Money(Decimal(0), instrument.quote_currency)


def _to_unix_nanos(value: Any) -> int:
    if value is None or value == "":
        return 0

    try:
        return int(value) * 1_000_000
    except (TypeError, ValueError):
        return 0
