import json
from uuid import NAMESPACE_URL, uuid5

from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import FillReport, OrderStatusReport, PositionStatusReport
from nautilus_trader.model.enums import LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TrailingOffsetType, TriggerType
from nautilus_trader.model.identifiers import TradeId, VenueOrderId
from nautilus_trader.model.objects import Currency, Money

from nautilus_trader.adapters.coinbase_intl.parsing import decimal_value
from nautilus_trader.adapters.coinbase_intl.orders import LIMIT_TYPES, ORDER_TYPES, TIFS, TRIGGERS

SIDES = {"buy": OrderSide.BUY, "sell": OrderSide.SELL}
STATES = {"open": OrderStatus.ACCEPTED, "filled": OrderStatus.FILLED, "rejected": OrderStatus.REJECTED,
          "cancelled": OrderStatus.CANCELED, "expired": OrderStatus.EXPIRED,
          "untriggered": OrderStatus.ACCEPTED, "triggered": OrderStatus.TRIGGERED}


def required_id(row, key):
    value = row[key]
    if isinstance(value, bool) or not isinstance(value, (int, str)) or not str(value).strip():
        raise ValueError(f"Coinbase invalid {key}")
    return str(value)


def exact_qty(item, value):
    size = decimal_value(value, "amount")
    if size < 0 or size % item.size_increment.as_decimal():
        raise ValueError("Coinbase amount violates instrument size increment")
    qty = item.make_qty(size)
    if qty.as_decimal() != size:
        raise ValueError("Coinbase amount exceeds instrument precision")
    return qty


def account_amounts(summary):
    if summary["currency"] != "USDC":
        raise ValueError("Coinbase account summary must be denominated in USDC")
    return tuple(decimal_value(summary[key], key) for key in
                 ("margin_balance", "available_funds", "initial_margin", "maintenance_margin"))


def filled_amount(row):
    if row["order_state"] == "untriggered" and "filled_amount" not in row:
        return 0
    return decimal_value(row["filled_amount"], "filled_amount")


def order_report(row, item, account_id, client_id, now, **linkage):
    if row["instrument_name"] != item.raw_symbol.value:
        raise ValueError("Coinbase order instrument mismatch")
    qty = exact_qty(item, row["amount"])
    filled = exact_qty(item, filled_amount(row))
    state = STATES[row["order_state"]]
    if qty.as_decimal() <= 0 or filled > qty or (state == OrderStatus.FILLED and filled != qty):
        raise ValueError("Coinbase inconsistent order quantities")
    if state == OrderStatus.ACCEPTED and filled.as_decimal() > 0:
        state = OrderStatus.PARTIALLY_FILLED
    # Starbase 可用内部限价单执行市价请求，报告须保留原始委托类型。
    kind = ORDER_TYPES[row.get("original_order_type") or row["order_type"]]
    tp = row.get("trigger_price")
    trail = decimal_value(row["trigger_offset"], "trigger_offset", positive=True) if kind == OrderType.TRAILING_STOP_MARKET else None
    average = decimal_value(row["average_price"], "average_price") if filled.as_decimal() > 0 else None
    return OrderStatusReport(
        account_id=account_id, instrument_id=item.id, venue_order_id=VenueOrderId(required_id(row, "order_id")),
        client_order_id=client_id, order_side=SIDES[row["direction"]], order_type=kind,
        time_in_force=TIFS[row["time_in_force"]], order_status=state, quantity=qty, filled_qty=filled,
        report_id=UUID4(), ts_accepted=int(row["creation_timestamp"]) * 1_000_000,
        ts_last=int(row["last_update_timestamp"]) * 1_000_000, ts_init=now,
        price=item.make_price(row["price"]) if kind in LIMIT_TYPES else None,
        trigger_price=item.make_price(tp) if tp else None,
        trigger_type=TRIGGERS[row["trigger"]] if tp or trail else TriggerType.NO_TRIGGER,
        trailing_offset=trail, trailing_offset_type=TrailingOffsetType.PRICE if trail is not None else None,
        avg_px=average, post_only=row.get("post_only") is True, reduce_only=row.get("reduce_only") is True,
        cancel_reason=row.get("cancel_reason"), **linkage,
    )


def fill_report(row, item, account_id, client_id, now):
    if row["instrument_name"] != item.raw_symbol.value:
        raise ValueError("Coinbase fill instrument mismatch")
    venue_id = required_id(row, "order_id")
    raw_id = required_id(row, "trade_id")
    # 产品按场所和成交号去重，Nautilus 的 TradeId 最长 36 字符。
    identity = json.dumps([str(item.id), venue_id, raw_id], separators=(",", ":"))
    return FillReport(account_id=account_id, instrument_id=item.id, venue_order_id=VenueOrderId(venue_id),
        client_order_id=client_id, trade_id=TradeId(str(uuid5(NAMESPACE_URL, identity))),
        order_side=SIDES[row["direction"]], last_qty=exact_qty(item, row["amount"]),
        last_px=item.make_price(decimal_value(row["price"], "price", positive=True)),
        commission=Money(decimal_value(row["fee"], "fee"), Currency.from_str(required_id(row, "fee_currency"))),
        liquidity_side={"M": LiquiditySide.MAKER, "T": LiquiditySide.TAKER}[row["liquidity"]],
        report_id=UUID4(), ts_event=int(row["timestamp"]) * 1_000_000, ts_init=now)


def position_report(row, item, account_id, now):
    if row["instrument_name"] != item.raw_symbol.value:
        raise ValueError("Coinbase position instrument mismatch")
    size = abs(decimal_value(row["size_currency"], "size_currency"))
    if not size and decimal_value(row["size"], "size") != 0:
        raise ValueError("Coinbase non-zero position has no base-currency size")
    direction = row["direction"]
    if size == 0 and direction not in ("zero", "buy", "sell"):
        raise ValueError("Coinbase invalid flat position direction")
    side = {"buy": PositionSide.LONG, "sell": PositionSide.SHORT}[direction] if size else PositionSide.FLAT
    return PositionStatusReport(account_id=account_id, instrument_id=item.id, position_side=side,
        quantity=exact_qty(item, size), report_id=UUID4(), ts_last=now, ts_init=now,
        avg_px_open=decimal_value(row["average_price"], "average_price", positive=True) if size else None)
