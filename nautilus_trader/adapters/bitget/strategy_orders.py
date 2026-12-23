"""Bitget strategy orders (stops, touched orders, trailing stops): reading their state.

``place-strategy-order`` returns a strategy order id. ``order-info``, ``unfilled-orders``
and ``history-orders`` only know regular orders and answer 25204 for that id, so a
strategy order is read from its own endpoints:

- ``GET /api/v3/trade/unfilled-strategy-orders``: ``data`` is a bare list.
- ``GET /api/v3/trade/history-strategy-orders``: ``data.list``; rows carry no ``side``;
  ``type`` defaults to ``tpsl``, so it is always named.
- ``GET /api/v3/trade/strategy-sub-orders``: the regular orders a triggered strategy
  order placed, readable for 7 days after the strategy order was created.

Strategy order ``status`` is ``pending``, ``submitting``, ``success`` (executed),
``failed`` (execution failed) or ``cancelled``. No endpoint gives a reason for ``failed``.

A triggered strategy order trades through a regular order with its own id (a sub-order).
That order and its fills also show up in the regular order and fill lists. They are
reported under the strategy order, never as a second order, or the fill would be
counted twice.

Official reference, read 2026-12-03:
https://www.bitget.com/docs/catalog/trading/strategy-trading
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.http import response_rows
from nautilus_trader.adapters.bitget.http import unwrap_response_data
from nautilus_trader.adapters.bitget.symbol import bitget_instrument_id
from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id
from nautilus_trader.adapters.bitget.trade_http import _TRAILING_CATEGORIES
from nautilus_trader.adapters.bitget.trade_http import _TRAILING_ORDER_TYPES
from nautilus_trader.adapters.bitget.trade_http import is_official_strategy
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TriggerType
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.orders import Order


UNFILLED_PATH = "/api/v3/trade/unfilled-strategy-orders"
HISTORY_PATH = "/api/v3/trade/history-strategy-orders"
SUB_ORDERS_PATH = "/api/v3/trade/strategy-sub-orders"

# The ``type`` the list endpoints take, by the kind kept for an accepted strategy order.
STRATEGY_TYPES: dict[str, str] = {"trigger": "trigger", "trailing": "trailing_stop"}
_KINDS: dict[str, str] = {strategy_type: kind for kind, strategy_type in STRATEGY_TYPES.items()}

_PAGE_LIMIT = 100
_MAX_PAGES = 10
# How far back a single-order lookup reads the history list.
LOOKUP_WINDOW_MS = 30 * 24 * 60 * 60 * 1000
# A regular order on the market and side of an open strategy order is held back this long
# while the sub-order list does not name it: the list can trail the trade by a moment.
CHILD_GRACE_MS = 30_000
_MEMO_LIMIT = 4096

_WAITING = frozenset({"pending", "submitting"})
_CANCELLED = frozenset({"cancelled", "canceled"})
_ENDED_SUB_ORDER = frozenset({"filled", "cancelled", "canceled", "failed"})
_LIMIT_TYPES = frozenset({
    OrderType.STOP_LIMIT,
    OrderType.LIMIT_IF_TOUCHED,
    OrderType.TRAILING_STOP_LIMIT,
})
_SIDES: dict[str, OrderSide] = {"buy": OrderSide.BUY, "sell": OrderSide.SELL}

# Reject reasons, kept as bare codes: the product translates them.
# Bitget ended the strategy order as failed (execution failed) and reports no reason.
FAILED_REASON = "BITGET_STRATEGY_ORDER_FAILED"
# The strategy order triggered and the order Bitget then placed failed.
SUB_ORDER_FAILED_REASON = "BITGET_STRATEGY_SUB_ORDER_FAILED"


@dataclass(frozen=True)
class SubOrders:
    """The regular orders one strategy order placed, added up."""

    ids: tuple[str, ...] = ()
    filled: Decimal = Decimal(0)
    avg_px: Decimal | None = None
    # At least one sub-order, and none of them can trade any more.
    settled: bool = False
    failed: bool = False
    side: str = ""
    updated_ms: int = 0


def summarize_sub_orders(rows: list[Any]) -> SubOrders:
    ids: list[str] = []
    statuses: list[str] = []
    filled = Decimal(0)
    notional = Decimal(0)
    side = ""
    updated_ms = 0
    for row in rows:
        if not isinstance(row, dict):
            continue
        order_id = str(row.get("subOrderId") or "")
        if not order_id:
            continue
        ids.append(order_id)
        statuses.append(str(row.get("status", "")).lower())
        quantity = _decimal(row.get("cumExecQty")) or Decimal(0)
        price = _decimal(row.get("avgPrice"))
        filled += quantity
        if price is not None:
            notional += quantity * price
        side = side or str(row.get("side", "")).lower()
        updated_ms = max(updated_ms, _millis(row.get("updatedTime")) or _millis(row.get("createdTime")))
    return SubOrders(
        ids=tuple(ids),
        filled=filled,
        avg_px=notional / filled if filled > 0 and notional > 0 else None,
        settled=bool(statuses) and all(status in _ENDED_SUB_ORDER for status in statuses),
        failed="failed" in statuses,
        side=side,
        updated_ms=updated_ms,
    )


def strategy_outcome(
    status: str,
    quantity: Decimal,
    sub: SubOrders,
    *,
    limit: bool,
) -> tuple[OrderStatus, Decimal, str | None] | None:
    """Order status, filled quantity and reject reason one strategy order row stands for.

    None for a status this client does not know. ``limit`` says the order trades through a
    limit order once triggered, which can rest on the book.
    """
    if status in _WAITING:
        return OrderStatus.ACCEPTED, Decimal(0), None
    if status in _CANCELLED:
        return OrderStatus.CANCELED, Decimal(0), None
    if status == "failed":
        return OrderStatus.REJECTED, Decimal(0), FAILED_REASON
    if status != "success":
        return None
    if sub.filled > 0 and (sub.settled or sub.filled >= quantity):
        # FILLED with less than the order's size: the engine applies the fill and closes the rest.
        return OrderStatus.FILLED, min(sub.filled, quantity), None
    if sub.settled:
        if sub.failed:
            return OrderStatus.REJECTED, Decimal(0), SUB_ORDER_FAILED_REASON
        return OrderStatus.CANCELED, Decimal(0), None
    # Triggered. Its order is still working, or the sub-order list does not show it yet.
    return (OrderStatus.TRIGGERED if limit else OrderStatus.ACCEPTED), Decimal(0), None


def strategy_kind_of(order_type: OrderType) -> str:
    return "trailing" if order_type in _TRAILING_ORDER_TYPES else "trigger"


def _external_order_type(kind: str, row: dict[str, Any]) -> OrderType:
    """Order type for a strategy order this node did not place. Bitget does not say stop or touched."""
    if kind == "trailing":
        return OrderType.TRAILING_STOP_MARKET
    if str(row.get("triggerOrderType", "")).lower() == "limit":
        return OrderType.STOP_LIMIT
    return OrderType.STOP_MARKET


class BitgetStrategyReports:
    """Order-status reports for strategy orders, and which regular orders they placed."""

    def _strategy_children(self) -> dict[str, str]:
        """Sub-order id to the strategy order id that placed it."""
        children = getattr(self, "_strategy_child_orders", None)
        if children is None:
            children = {}
            self._strategy_child_orders = children
        return children

    def _strategy_strangers(self) -> dict[str, None]:
        """Regular order ids already checked and found to belong to no strategy order."""
        strangers = getattr(self, "_strategy_stranger_orders", None)
        if strangers is None:
            strangers = {}
            self._strategy_stranger_orders = strangers
        return strangers

    @staticmethod
    def _strategy_types(category: str, kind: str | None = None) -> list[str]:
        if kind is not None:
            return [STRATEGY_TYPES[kind]]
        types = ["trigger"]
        if category in _TRAILING_CATEGORIES:
            types.append("trailing_stop")
        return types

    # -- READS ------------------------------------------------------------------------------------

    async def _unfilled_strategy_rows(self, category: str, kind: str | None = None) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for strategy_type in self._strategy_types(category, kind):
            payload = await self._get_official(UNFILLED_PATH, {"category": category, "type": strategy_type})
            rows.extend(
                {**row, "type": row.get("type") or strategy_type}
                for row in response_rows(payload)
                if isinstance(row, dict)
            )
        return rows

    async def _history_strategy_rows(
        self,
        category: str,
        strategy_type: str,
        start_ms: int | None,
        end_ms: int | None,
        wanted: Any = None,
    ) -> list[dict[str, Any]]:
        """History rows of one strategy type. With ``wanted``, reading stops at the first row it accepts."""
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        seen: set[str] = set()
        for _ in range(_MAX_PAGES):
            payload = await self._get_official(HISTORY_PATH, {
                "category": category,
                "type": strategy_type,
                "startTime": start_ms,
                "endTime": end_ms,
                "limit": _PAGE_LIMIT,
                "cursor": cursor,
            })
            page = [
                {**row, "type": row.get("type") or strategy_type}
                for row in response_rows(payload)
                if isinstance(row, dict)
            ]
            for row in page:
                if wanted is None:
                    rows.append(row)
                elif wanted(row):
                    return [row]
            cursor = _next_cursor(payload)
            if len(page) < _PAGE_LIMIT or cursor is None or cursor in seen:
                break
            seen.add(cursor)
        return rows

    async def _strategy_sub_orders(self, order_id: str) -> SubOrders:
        """Read the regular orders a strategy order placed and remember their ids."""
        rows: list[Any] = []
        cursor: str | None = None
        seen: set[str] = set()
        for _ in range(_MAX_PAGES):
            payload = await self._get_official(
                SUB_ORDERS_PATH,
                {"orderId": order_id, "limit": _PAGE_LIMIT, "cursor": cursor},
            )
            page = response_rows(payload)
            rows.extend(page)
            cursor = _next_cursor(payload)
            if len(page) < _PAGE_LIMIT or cursor is None or cursor in seen:
                break
            seen.add(cursor)
        sub = summarize_sub_orders(rows)
        children = self._strategy_children()
        for child in sub.ids:
            children[child] = order_id
        _trim(children)
        return sub

    # -- WHICH ORDER IS A STRATEGY ORDER -----------------------------------------------------------

    def _local_order(self, order_id: str, client_oid: str) -> Order | None:
        """The cached order a venue row belongs to, by venue order id first."""
        if order_id:
            client_order_id = self._cache.client_order_id(VenueOrderId(order_id))
            if client_order_id is not None:
                order = self._cache.order(client_order_id)
                if order is not None:
                    return order
        if client_oid:
            return self._cache.order(ClientOrderId(client_oid))
        return None

    def _strategy_kind(
        self,
        venue_order_id: VenueOrderId | None,
        client_order_id: ClientOrderId | None,
    ) -> str | None:
        """``trigger`` or ``trailing`` when the order is known to be a strategy order.

        The legs of a preset bracket are not: they ride on a regular order and carry a
        ``<order id>:tp`` or ``<order id>:sl`` id.
        """
        order_id = venue_order_id.value if venue_order_id is not None else ""
        if order_id:
            kind = self._official_orders().get(order_id)
            if kind in STRATEGY_TYPES:
                return kind
            if kind is not None or ":" in order_id:
                return None
        order = self._local_order(order_id, client_order_id.value if client_order_id is not None else "")
        if order is None or not is_official_strategy(order.order_type):
            return None
        local_id = order.venue_order_id.value if order.venue_order_id is not None else ""
        if ":" in local_id or self._official_orders().get(local_id) in {"tp", "sl"}:
            return None
        return strategy_kind_of(order.order_type)

    def _open_strategy_orders(self, product_type: BitgetProductType) -> dict[str, list[Order]]:
        """Cached open strategy orders that Bitget accepted, by raw symbol."""
        by_symbol: dict[str, list[Order]] = {}
        for order in self._cache.orders_open(venue=self.venue):
            if order.venue_order_id is None:
                continue
            if self._strategy_kind(order.venue_order_id, order.client_order_id) is None:
                continue
            try:
                raw_symbol, order_product_type = parse_bitget_instrument_id(order.instrument_id)
            except ValueError:
                continue
            if order_product_type == product_type:
                by_symbol.setdefault(raw_symbol.upper(), []).append(order)
        return by_symbol

    # -- REPORTS ----------------------------------------------------------------------------------

    async def _strategy_order_report(
        self,
        product_type: BitgetProductType,
        venue_order_id: VenueOrderId | None,
        client_order_id: ClientOrderId | None,
        kind: str | None,
    ) -> OrderStatusReport | None:
        """Report for one strategy order. None when neither list holds it; a failed read raises."""
        category = product_type.value
        order_id = venue_order_id.value if venue_order_id is not None else ""
        client_oid = client_order_id.value if client_order_id is not None else ""

        def wanted(row: dict[str, Any]) -> bool:
            if order_id and str(row.get("orderId") or "") == order_id:
                return True
            return bool(client_oid) and str(row.get("clientOid") or "") == client_oid

        for row in await self._unfilled_strategy_rows(category, kind):
            if wanted(row):
                return await self._strategy_report(row, product_type)

        end_ms = self._clock.timestamp_ms()
        start_ms = end_ms - LOOKUP_WINDOW_MS
        order = self._local_order(order_id, client_oid)
        if order is not None:
            start_ms = max(start_ms, order.ts_init // 1_000_000 - 60_000)
        for strategy_type in self._strategy_types(category, kind):
            for row in await self._history_strategy_rows(category, strategy_type, start_ms, end_ms, wanted):
                return await self._strategy_report(row, product_type)

        self._log.warning(
            f"Strategy order {order_id or client_oid} is in neither Bitget strategy order list",
        )
        return None

    async def _strategy_order_reports(
        self,
        product_type: BitgetProductType,
        raw_symbol: str | None,
        open_only: bool,
        start_ms: int | None,
        end_ms: int | None,
    ) -> list[OrderStatusReport]:
        """Reports for the waiting strategy orders and, unless ``open_only``, the ended ones this node holds open."""
        category = product_type.value
        reports: list[OrderStatusReport] = []
        seen: set[str] = set()

        def other_symbol(row: dict[str, Any]) -> bool:
            return raw_symbol is not None and str(row.get("symbol", "")).upper() != raw_symbol.upper()

        for row in await self._unfilled_strategy_rows(category):
            if other_symbol(row):
                continue
            report = await self._strategy_report(row, product_type)
            if report is not None:
                seen.add(report.venue_order_id.value)
                reports.append(report)
        if open_only:
            return reports

        for strategy_type in self._strategy_types(category):
            for row in await self._history_strategy_rows(category, strategy_type, start_ms, end_ms):
                order_id = str(row.get("orderId") or "")
                if not order_id or order_id in seen or other_symbol(row):
                    continue
                # Reading the sub-orders costs a request each. An order that ended before this node
                # held it is already told by its regular orders, and a closed one needs no second report.
                order = self._local_order(order_id, str(row.get("clientOid") or ""))
                if order is None or order.is_closed:
                    continue
                report = await self._strategy_report(row, product_type)
                if report is not None:
                    seen.add(order_id)
                    reports.append(report)
        return reports

    async def _strategy_report(
        self,
        row: dict[str, Any],
        product_type: BitgetProductType,
    ) -> OrderStatusReport | None:
        order_id = str(row.get("orderId") or "")
        raw_symbol = row.get("symbol")
        kind = _KINDS.get(str(row.get("type", "")).lower())
        if not order_id or not raw_symbol or kind is None:
            self._log.warning(f"Skipping strategy order row without `orderId`, `symbol` or a known `type`: {row}")
            return None

        instrument_id = bitget_instrument_id(str(raw_symbol), product_type)
        instrument = self._find_instrument(instrument_id)
        if instrument is None:
            self._log.warning(f"Cannot parse strategy order report: instrument {instrument_id} not found")
            return None

        # Cancel and modify pick the strategy endpoints from this, also after a restart.
        self._official_orders().setdefault(order_id, kind)

        client_oid = str(row.get("clientOid") or "")
        order = self._local_order(order_id, client_oid)
        if order is not None and not is_official_strategy(order.order_type):
            order = None

        status = str(row.get("status", "")).lower()
        sub = await self._strategy_sub_orders(order_id) if status == "success" else SubOrders()

        quantity = _decimal(row.get("qty"))
        if (quantity is None or quantity <= 0) and order is not None:
            quantity = order.quantity.as_decimal()
        order_type = order.order_type if order is not None else _external_order_type(kind, row)
        # The history list returns no side. Without a local order (a query by id after a rebuild)
        # and without a sub-order it stays unknown; the status and the filled quantity are exact.
        order_side = (
            _SIDES.get(str(row.get("side", "")).lower())
            or (order.side if order is not None else None)
            or _SIDES.get(sub.side)
            or OrderSide.NO_ORDER_SIDE
        )
        outcome = (
            strategy_outcome(status, quantity, sub, limit=order_type in _LIMIT_TYPES)
            if quantity is not None and quantity > 0
            else None
        )
        if outcome is None:
            self._log.warning(f"Skipping strategy order row with an unknown status or quantity: {row}")
            return None
        order_status, filled, reason = outcome
        if reason is not None and (order is None or order.is_open):
            self._log.warning(
                f"Bitget ended strategy order {order_id} ({raw_symbol}) as failed to execute "
                f"(status={status}, sub-orders={list(sub.ids)}); Bitget reports no reason. "
                "A position this order protected is no longer protected by it.",
            )

        # A trailing stop moves at the venue; the local order's own prices are echoed so the
        # report does not read as a modification.
        trigger = None if kind == "trailing" else _decimal(row.get("triggerPrice"))
        if trigger:
            trigger_price = instrument.make_price(trigger)
        else:
            trigger_price = order.trigger_price if order is not None and order.has_trigger_price else None
        limit = _decimal(row.get("triggerOrderPrice")) if order_type in _LIMIT_TYPES else None
        if limit:
            price = instrument.make_price(limit)
        else:
            price = order.price if order is not None and order.has_price else None
        if order is not None:
            trigger_type = order.trigger_type
        elif str(row.get("triggerBy", "")).lower() == "mark":
            trigger_type = TriggerType.MARK_PRICE
        else:
            trigger_type = TriggerType.LAST_PRICE

        ts_accepted = _millis(row.get("createdTime")) * 1_000_000
        ts_last = (_millis(row.get("updatedTime")) or sub.updated_ms) * 1_000_000 or ts_accepted
        if order is not None:
            # The venue id is the identity: an order placed before clientOid was sent keeps its own id.
            report_client_order_id = order.client_order_id
        else:
            report_client_order_id = ClientOrderId(client_oid) if client_oid else None
        reduce_only = str(row.get("reduceOnly", "")).lower() == "yes" or (
            order is not None and order.is_reduce_only
        )

        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument_id,
            venue_order_id=VenueOrderId(order_id),
            order_side=order_side,
            order_type=order_type,
            time_in_force=TimeInForce.GTC,
            order_status=order_status,
            quantity=instrument.make_qty(quantity),
            filled_qty=instrument.make_qty(filled),
            report_id=UUID4(),
            ts_accepted=ts_accepted,
            ts_last=ts_last,
            ts_init=self._clock.timestamp_ns(),
            client_order_id=report_client_order_id,
            price=price,
            trigger_price=trigger_price,
            trigger_type=trigger_type,
            avg_px=sub.avg_px if filled > 0 else None,
            reduce_only=reduce_only,
            cancel_reason=reason,
            ts_triggered=ts_last if order_status == OrderStatus.TRIGGERED else None,
        )

    # -- SUB-ORDERS IN THE REGULAR LISTS -----------------------------------------------------------

    async def _undecided_strategy_children(
        self,
        product_type: BitgetProductType,
        rows: list[Any],
    ) -> set[str]:
        """Learn which regular orders in ``rows`` a strategy order placed.

        Rows are order rows or fill rows; both carry ``orderId``, ``clientOid``, ``symbol`` and
        ``side``. Sub-orders found are remembered in ``_strategy_children``. Returned are the
        order ids that cannot be told apart yet and must wait for the next read.
        """
        children = self._strategy_children()
        strangers = self._strategy_strangers()
        unknown: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            order_id = str(row.get("orderId") or "")
            if not order_id or order_id in children or order_id in strangers:
                continue
            if self._local_order(order_id, str(row.get("clientOid") or "")) is not None:
                continue
            unknown.setdefault(str(row.get("symbol", "")).upper(), []).append(row)
        if not unknown:
            return set()

        parents = self._open_strategy_orders(product_type)
        now_ms = self._clock.timestamp_ms()
        undecided: set[str] = set()
        for symbol, symbol_rows in unknown.items():
            symbol_parents = parents.get(symbol, [])
            unread = False
            for parent in symbol_parents:
                try:
                    await self._strategy_sub_orders(parent.venue_order_id.value)
                except Exception as e:
                    unread = True
                    self._log.warning(
                        f"Failed to request sub-orders of strategy order {parent.venue_order_id}: {e}",
                    )
            for row in symbol_rows:
                order_id = str(row.get("orderId"))
                if order_id in children:
                    continue
                if unread or any(_may_be_child(row, parent, now_ms) for parent in symbol_parents):
                    undecided.add(order_id)
                else:
                    strangers[order_id] = None
        _trim(strangers)
        return undecided


def _may_be_child(row: dict[str, Any], parent: Order, now_ms: int) -> bool:
    """A fresh regular order on the side of an open strategy order, not in its sub-order list yet."""
    if _SIDES.get(str(row.get("side", "")).lower()) != parent.side:
        return False
    row_ms = _millis(row.get("updatedTime")) or _millis(row.get("createdTime"))
    return row_ms > 0 and now_ms - row_ms < CHILD_GRACE_MS


def _next_cursor(payload: Any) -> str | None:
    data = unwrap_response_data(payload)
    cursor = data.get("cursor") if isinstance(data, dict) else None
    return str(cursor) if cursor else None


def _trim(memo: dict[str, Any]) -> None:
    """Keep the newest half once the memo is full."""
    if len(memo) <= _MEMO_LIMIT:
        return
    for key in list(memo)[: len(memo) - _MEMO_LIMIT // 2]:
        del memo[key]


def _decimal(value: Any) -> Decimal | None:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except (ArithmeticError, ValueError):
        return None


def _millis(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0
