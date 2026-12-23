from decimal import Decimal

from nautilus_trader.adapters.htx.providers import order_size
from nautilus_trader.model.enums import ContingencyType, OrderType, TimeInForce, TrailingOffsetType, TriggerType


STOP = {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}
TAKE = {OrderType.MARKET_IF_TOUCHED, OrderType.LIMIT_IF_TOUCHED}
TRAILING = OrderType.TRAILING_STOP_MARKET
CONDITIONAL = STOP | TAKE | {TRAILING}
LIMIT = {OrderType.LIMIT, OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED}
SOURCES = {TriggerType.DEFAULT: "last", TriggerType.LAST_PRICE: "last",
           TriggerType.MARK_PRICE: "mark", TriggerType.INDEX_PRICE: "index"}


def price_valid(price, item):
    return price is not None and price.as_decimal() > 0 and price.as_decimal() % item.price_increment.as_decimal() == 0


def terms_error(order, item):
    kind = order.order_type
    if kind not in CONDITIONAL | {OrderType.MARKET, OrderType.LIMIT} or order.is_quote_quantity:
        return "HTX requires a supported base-quantity order"
    if order.instrument_id != item.id or order.emulation_trigger != TriggerType.NO_TRIGGER:
        return "HTX requires a native order on the selected instrument"
    amount = order.quantity.as_decimal()
    if amount < item.min_quantity.as_decimal() or amount % item.size_increment.as_decimal():
        return f"HTX quantity violates the minimum or increment for {item.id}"
    if kind in LIMIT and not price_valid(order.price, item):
        return f"HTX invalid limit price for {item.id}"
    display = getattr(order, "display_qty", None)
    if display is not None and display != order.quantity:
        return "HTX cannot preserve an iceberg or hidden display quantity"
    if kind == OrderType.MARKET and order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC}:
        return "HTX market orders support GTC or IOC"
    if kind == OrderType.LIMIT and (order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}
                                    or order.is_post_only and order.time_in_force != TimeInForce.GTC):
        return "HTX invalid limit time in force"
    if kind not in CONDITIONAL:
        return None
    if order.time_in_force != TimeInForce.GTC or order.is_post_only or getattr(order, "display_qty", None):
        return "HTX conditional orders require GTC with no post-only or iceberg instruction"
    if order.trigger_type not in SOURCES or order.trigger_instrument_id not in (None, item.id):
        return "HTX trigger must use its own instrument's supported reference price"
    live = item.info["environment"] == "live"
    if kind == TRAILING:
        if live:
            return "HTX V5 trailing orders execute at a bounded price and cannot guarantee a market child"
        if (order.trailing_offset_type not in {TrailingOffsetType.BASIS_POINTS, TrailingOffsetType.PRICE}
                or not order.trailing_offset.is_finite() or order.trailing_offset <= 0
                or SOURCES[order.trigger_type] != "last" or order.trigger_price is not None):
            return "HTX V6 trailing stops require a positive price distance or basis points and last price"
        if order.trailing_offset_type == TrailingOffsetType.PRICE and order.trailing_offset % item.price_increment.as_decimal():
            return "HTX trailing price distance must be a whole price increment"
        if order.activation_price is not None and not price_valid(order.activation_price, item):
            return "HTX trailing activation price violates tick size"
        return None
    if not price_valid(order.trigger_price, item):
        return "HTX trigger price violates tick size"
    if not order.is_reduce_only:
        return "HTX directional stop and touched orders require a reduce-only exit"
    if live and SOURCES[order.trigger_type] == "index":
        return "HTX V5 TP/SL requires last or mark price"
    return None


def leg_terms(order, item):
    kind = order.order_type
    role = "sl" if kind in STOP else "tp" if kind in TAKE | {OrderType.LIMIT} else "trailing"
    return {
        "role": role, "client": str(order.client_order_id), "kind": kind.name,
        "instrument": str(item.id), "side": order.side.name.lower(), "reduce": order.is_reduce_only,
        "size": order_size(item, order.quantity),
        "price": str(order.price) if kind in LIMIT else None,
        "trigger": str(order.trigger_price) if kind in STOP | TAKE else None,
        "source": SOURCES[order.trigger_type] if kind in CONDITIONAL else "last",
        "offset": str(order.trailing_offset) if kind == TRAILING else None,
        "offset_type": order.trailing_offset_type.name if kind == TRAILING else None,
        "activation": str(order.activation_price) if kind == TRAILING and order.activation_price else None,
        "list": str(order.order_list_id) if order.order_list_id else None,
        "linked": [str(peer) for peer in order.linked_order_ids or ()],
    }


def pair_error(first, second, item):
    if item.info["environment"] == "live":
        return "HTX V5 reports separate TP/SL order IDs without a verified OCO cancellation guarantee"
    for leg, peer in ((first, second), (second, first)):
        if (leg.contingency_type != ContingencyType.OCO or leg.parent_order_id is not None or not leg.is_reduce_only
                or not leg.order_list_id or list(leg.linked_order_ids or ()) != [peer.client_order_id]
                or leg.client_order_id == peer.client_order_id or leg.order_list_id != peer.order_list_id
                or leg.strategy_id != peer.strategy_id or leg.trader_id != peer.trader_id
                or leg.instrument_id != item.id or leg.quantity != peer.quantity
                or leg.side != peer.side or leg.is_post_only or leg.time_in_force != TimeInForce.GTC):
            return "HTX native OCO requires two reciprocal, same-size reduce-only exits"
        error = terms_error(leg, item)
        if error:
            return error
    kinds = {first.order_type, second.order_type}
    take_kinds = TAKE | {OrderType.LIMIT}
    if not (kinds & STOP and kinds & take_kinds):
        return "HTX native OCO requires one stop-loss and one supported take-profit leg"
    return None


def v6_algo_body(name, key, legs):
    first = legs[0]
    body = {"instId": name, "tdMode": "cross", "posSide": "net", "side": first["side"],
            "sz": first["size"], "reduceOnly": first["reduce"], "algoClOrdId": key}
    if first["role"] == "trailing":
        body["algoOrdType"] = "trailing_stop"
        if first["offset_type"] == "BASIS_POINTS":
            body["callbackRatio"] = format(Decimal(first["offset"]) / 10_000, "f")
        else:
            body["callbackSpread"] = first["offset"]
        if first["activation"]:
            body["activePx"] = first["activation"]
        return body
    body["algoOrdType"] = "oco" if len(legs) == 2 else "conditional"
    for leg in legs:
        role = leg["role"]
        body[role + "OrdPx"] = leg["price"] or "-1"
        if leg["kind"] == "LIMIT":
            body["tpOrdKind"] = "limit"
        else:
            body[role + "TrigPx"] = leg["trigger"]
            body[role + "TrigPxType"] = leg["source"]
    return body


def v5_algo_body(name, key, legs):
    if len(legs) != 1 or legs[0]["role"] not in {"sl", "tp"}:
        raise ValueError("HTX V5 requires a standalone reduce-only take-profit or stop-loss order")
    first = legs[0]
    body = {"contract_code": name, "margin_mode": "cross", "position_side": "both", "side": first["side"],
            "volume": first["size"], "algo_client_order_id": key, "type": first["role"]}
    for leg in legs:
        role = leg["role"]
        body[role + "_trigger_price"] = leg["trigger"]
        body[role + "_trigger_price_type"] = leg["source"]
        body[role + "_type"] = "limit" if leg["price"] else "market"
        if leg["price"] is not None:
            body[role + "_order_price"] = leg["price"]
    return body
