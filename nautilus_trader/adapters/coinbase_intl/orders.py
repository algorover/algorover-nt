from decimal import Decimal
from enum import Enum

from nautilus_trader.model.enums import ContingencyType, OrderType, TimeInForce, TrailingOffsetType, TriggerType


ORDER_TYPES = {"market": OrderType.MARKET, "limit": OrderType.LIMIT,
               "stop_market": OrderType.STOP_MARKET, "stop_limit": OrderType.STOP_LIMIT,
               "take_market": OrderType.MARKET_IF_TOUCHED, "take_limit": OrderType.LIMIT_IF_TOUCHED,
               "trailing_stop": OrderType.TRAILING_STOP_MARKET}
TIFS = {"good_til_cancelled": TimeInForce.GTC, "immediate_or_cancel": TimeInForce.IOC,
        "fill_or_kill": TimeInForce.FOK, "good_til_day": TimeInForce.DAY}
TRIGGERS = {"last_price": TriggerType.LAST_PRICE, "mark_price": TriggerType.MARK_PRICE,
            "index_price": TriggerType.INDEX_PRICE}
SEND_TYPES = {kind: name for name, kind in ORDER_TYPES.items()}
SEND_TIFS = {kind: name for name, kind in TIFS.items() if kind != TimeInForce.DAY}
SEND_TRIGGERS = {**{kind: name for name, kind in TRIGGERS.items()}, TriggerType.DEFAULT: "last_price"}
LIMIT_TYPES = {OrderType.LIMIT, OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED}
TRIGGER_TYPES = set(SEND_TYPES) - {OrderType.MARKET, OrderType.LIMIT}
LINK_CONDITIONS = {ContingencyType.OCO: "first_hit", ContingencyType.OUO: "incremental"}


class GroupEdit(Enum):
    CONFIRMED = "confirmed"
    AWAITING_VENUE = "awaiting_venue"


def valid_quantity(item, qty):
    return (qty.is_finite() and qty >= item.min_quantity.as_decimal() and qty % item.size_increment.as_decimal() == 0
            and (item.max_quantity is None or qty <= item.max_quantity.as_decimal()) and Decimal(str(float(qty))) == qty)


def valid_price(item, price):
    value = price.as_decimal()
    tick = item.price_increment.as_decimal()
    for step in sorted(item.info["metadata"].get("tick_size_steps", ()), key=lambda row: Decimal(str(row["above_price"]))):
        if value > Decimal(str(step["above_price"])):
            tick = Decimal(str(step["tick_size"]))
    return tick > 0 and value > 0 and value % tick == 0 and Decimal(str(float(value))) == value


def _parameters(order, item):
    kind = order.order_type
    if kind not in SEND_TYPES or order.time_in_force not in SEND_TIFS:
        return "Coinbase unsupported order type or time in force"
    if order.is_quote_quantity:
        return "Coinbase requires base-quantity orders"
    if order.instrument_id != item.id or order.emulation_trigger != TriggerType.NO_TRIGGER:
        return "Coinbase requires a native order on the selected instrument"
    qty = order.quantity.as_decimal()
    if not valid_quantity(item, qty):
        return "Coinbase order quantity is outside instrument limits"
    label = str(order.client_order_id)
    if len(label) > 64:
        return "Coinbase order label exceeds 64 characters"
    params = {"instrument_name": item.raw_symbol.value, "amount": float(qty), "label": label,
              "type": SEND_TYPES[kind], "time_in_force": SEND_TIFS[order.time_in_force], "reduce_only": order.is_reduce_only}
    if kind in LIMIT_TYPES:
        if not valid_price(item, order.price):
            return "Coinbase order price violates tick size"
        params.update(price=float(order.price.as_decimal()), post_only=order.is_post_only)
        if order.is_post_only:
            params["reject_post_only"] = True
    if kind in TRIGGER_TYPES:
        source = SEND_TRIGGERS.get(order.trigger_type)
        if source is None or order.trigger_instrument_id not in (None, item.id):
            return "Coinbase trigger requires this instrument's last, mark or index price"
        params["trigger"] = source
        if kind == OrderType.TRAILING_STOP_MARKET:
            offset = order.trailing_offset
            if (order.trailing_offset_type != TrailingOffsetType.PRICE or order.activation_price is not None
                    or order.trigger_price is not None or not offset.is_finite() or offset <= 0
                    or offset % item.price_increment.as_decimal() or Decimal(str(float(offset))) != offset):
                return "Coinbase trailing stop requires a positive price offset without a separate activation price"
            params["trigger_offset"] = float(offset)
        else:
            if not valid_price(item, order.trigger_price):
                return "Coinbase trigger price violates tick size"
            params["trigger_price"] = float(order.trigger_price.as_decimal())
    return params


def order_parameters(order, item):
    if order.contingency_type != ContingencyType.NO_CONTINGENCY or order.parent_order_id is not None or order.linked_order_ids:
        return "Coinbase linked orders require their matching leg"
    return _parameters(order, item)


def protection_parameters(first, second, item):
    # 两个独立的本地提交合并为一次交易所请求，防止只挂出一条保护腿。
    kind = first.contingency_type
    if (kind not in LINK_CONDITIONS or kind != second.contingency_type
            or first.client_order_id == second.client_order_id or first.strategy_id != second.strategy_id
            or first.trader_id != second.trader_id or first.instrument_id != second.instrument_id
            or first.side != second.side or first.quantity != second.quantity
            or not first.is_reduce_only or not second.is_reduce_only
            or first.parent_order_id is not None or second.parent_order_id is not None
            or first.order_list_id is None or first.order_list_id != second.order_list_id
            or list(first.linked_order_ids or ()) != [second.client_order_id]
            or list(second.linked_order_ids or ()) != [first.client_order_id]):
        return "Coinbase protection requires two reciprocal reduce-only exits of the same position and size"
    primary, secondary = (second, first) if second.order_type == OrderType.LIMIT else (first, second)
    params = _parameters(primary, item)
    if isinstance(params, str):
        return params
    child = _parameters(secondary, item)
    if isinstance(child, str):
        return child
    del child["instrument_name"]
    child["direction"] = secondary.side.name.lower()
    return primary, secondary, {**params, "linked_order_type": "one_cancels_other",
                                "trigger_fill_condition": LINK_CONDITIONS[kind], "otoco_config": [child]}


def amend_parameters(order, item, venue_id, command, current_amount, *, protected_total=None, current=None):
    kind = order.order_type
    if kind == OrderType.MARKET or kind not in SEND_TYPES:
        return "Coinbase cannot edit a market order"
    if protected_total is not None:
        # 本腿总量 = 最初的保护量 - 对手腿已成交量。已被交易所减量时不重复发送。
        if command.quantity is not None:
            requested = command.quantity.as_decimal()
            if requested != protected_total:
                return "Coinbase linked protection quantity is maintained by the exchange"
            if command.price is None and command.trigger_price is None:
                return GroupEdit.CONFIRMED if current_amount == protected_total else GroupEdit.AWAITING_VENUE
        if current_amount != protected_total:
            return "Coinbase linked protection amounts must reconcile before repricing"
    qty = command.quantity.as_decimal() if command.quantity is not None else current_amount
    if not valid_quantity(item, qty) or qty < order.filled_qty.as_decimal():
        return "Coinbase invalid amend quantity"
    params = {"order_id": str(venue_id), "amount": float(qty), "reduce_only": order.is_reduce_only}
    if kind in LIMIT_TYPES:
        price = item.make_price(current["price"]) if current is not None else order.price
        if command.price is not None:
            price = command.price
        if not valid_price(item, price):
            return "Coinbase invalid amend limit price"
        params.update(price=float(price.as_decimal()), post_only=order.is_post_only)
        if order.is_post_only:
            params["reject_post_only"] = True
    elif command.price is not None:
        return "Coinbase order has no limit price"
    triggered = bool(current and (current.get("trigger_order_id") or current.get("triggered") or current.get("order_state") == "triggered"))
    if command.trigger_price is not None and (kind not in TRIGGER_TYPES or kind == OrderType.TRAILING_STOP_MARKET or triggered):
        return "Coinbase cannot apply this trigger price amendment"
    if kind in TRIGGER_TYPES and not triggered:
        if kind == OrderType.TRAILING_STOP_MARKET:
            offset = Decimal(str(current["trigger_offset"])) if current is not None else order.trailing_offset
            if not offset.is_finite() or offset <= 0 or Decimal(str(float(offset))) != offset:
                return "Coinbase invalid trailing price distance"
            params["trigger_offset"] = float(offset)
        else:
            price = command.trigger_price
            if price is None:
                price = item.make_price(current["trigger_price"]) if current is not None else order.trigger_price
            if price is None or not valid_price(item, price):
                return "Coinbase invalid amend trigger price"
            params["trigger_price"] = float(price.as_decimal())
    return params


def amended_terms_match(row, params):
    for key in ("amount", "price", "trigger_price", "trigger_offset"):
        if key in params and (row.get(key) in (None, "market_price") or Decimal(str(row[key])) != Decimal(str(params[key]))):
            return False
    return True
