"""Alpaca order bodies.

Equity orders accept market, limit, stop, stop_limit, and trailing_stop.
Crypto accepts market, limit, and stop_limit. A bracket is ``order_class=bracket``
with a limit take-profit and a stop or stop-limit stop-loss. Replace is
``PATCH /v2/orders/{order_id}``.

https://docs.alpaca.markets/us/docs/orders-at-alpaca
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TrailingOffsetType
from nautilus_trader.model.orders import Order


EQUITY_ORDER_TYPES: dict[OrderType, str] = {
    OrderType.MARKET: "market",
    OrderType.LIMIT: "limit",
    OrderType.STOP_MARKET: "stop",
    OrderType.STOP_LIMIT: "stop_limit",
    OrderType.TRAILING_STOP_MARKET: "trailing_stop",
}
CRYPTO_ORDER_TYPES = frozenset({OrderType.MARKET, OrderType.LIMIT, OrderType.STOP_LIMIT})


def order_rejection(order: Order, *, crypto: bool) -> str | None:
    if order.order_type not in EQUITY_ORDER_TYPES:
        return f"UNSUPPORTED_ORDER_TYPE: {order.type_string()}"
    if crypto and order.order_type not in CRYPTO_ORDER_TYPES:
        return f"CRYPTO_UNSUPPORTED_ORDER_TYPE: {order.type_string()}"
    if order.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and order.trigger_price is None:
        return "STOP_PRICE_REQUIRED"
    if order.order_type == OrderType.STOP_LIMIT and not order.has_price:
        return "LIMIT_PRICE_REQUIRED"
    if order.order_type != OrderType.TRAILING_STOP_MARKET:
        return None
    if order.trailing_offset_type == TrailingOffsetType.NO_TRAILING_OFFSET:
        return "TRAILING_OFFSET_REQUIRED"
    return None


def apply_order_prices(body: dict[str, Any], order: Order, tick_size: Decimal | None) -> None:
    if order.has_price:
        body["limit_price"] = str(order.price)
    if order.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT} and order.trigger_price is not None:
        body["stop_price"] = str(order.trigger_price)
    if order.order_type != OrderType.TRAILING_STOP_MARKET:
        return
    offset = Decimal(str(order.trailing_offset))
    if order.trailing_offset_type == TrailingOffsetType.BASIS_POINTS:
        body["trail_percent"] = format(offset / Decimal(100), "f")
        return
    if order.trailing_offset_type == TrailingOffsetType.TICKS:
        if tick_size is None:
            raise RuntimeError("TRAILING_TICKS_REQUIRE_AN_INSTRUMENT")
        offset = offset * tick_size
    body["trail_price"] = format(offset, "f")


def attach_bracket(body: dict[str, Any], take_profit: Order, stop: Order) -> None:
    """Equity bracket: one entry, a limit take-profit, and a stop or stop-limit."""
    body["order_class"] = "bracket"
    body["take_profit"] = {"limit_price": str(take_profit.price)}
    stop_loss: dict[str, str] = {"stop_price": str(stop.trigger_price)}
    if stop.order_type == OrderType.STOP_LIMIT and stop.has_price:
        stop_loss["limit_price"] = str(stop.price)
    body["stop_loss"] = stop_loss


def bracket_legs(orders: list[Order]) -> tuple[Order, Order, Order] | None:
    if len(orders) != 3:
        return None
    entry, take_profit, stop = orders
    if entry.order_type not in {OrderType.MARKET, OrderType.LIMIT}:
        return None
    if take_profit.order_type != OrderType.LIMIT:
        return None
    if stop.order_type not in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
        return None
    return entry, take_profit, stop


def replace_body(order: Order, command: Any) -> dict[str, str]:
    body: dict[str, str] = {}
    if command.quantity is not None:
        body["qty"] = str(command.quantity)
    if order.order_type == OrderType.TRAILING_STOP_MARKET:
        return body
    if command.price is not None and order.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
        body["limit_price"] = str(command.price)
    if command.trigger_price is not None and order.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
        body["stop_price"] = str(command.trigger_price)
    return body
