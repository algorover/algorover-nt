import json
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid5

from nautilus_trader.adapters.htx.providers import base_quantity, number
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import FillReport, OrderStatusReport, PositionStatusReport
from nautilus_trader.model.enums import LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce
from nautilus_trader.model.identifiers import TradeId, VenueOrderId
from nautilus_trader.model.objects import Currency, Money


SIDES = {"buy": OrderSide.BUY, "sell": OrderSide.SELL}
STATES = {"live": OrderStatus.ACCEPTED, "new": OrderStatus.ACCEPTED, "partially_filled": OrderStatus.PARTIALLY_FILLED,
          "filled": OrderStatus.FILLED, "partially_canceled": OrderStatus.CANCELED, "canceled": OrderStatus.CANCELED}


def identifier(row, field):
    value = row[field]
    if not isinstance(value, (str, int)) or isinstance(value, bool) or not str(value).strip():
        raise ValueError(f"HTX missing {field}")
    return str(value)


def order_report(row, item, account_id, identities, now):
    demo = item.info["environment"] == "demo"
    if demo:
        name, venue_id, echo = row["instId"], identifier(row, "ordId"), row.get("clOrdId")
        quantity, filled = base_quantity(item, row["sz"]), base_quantity(item, row["accFillSz"])
        created, updated = int(row["cTime"]) * 1000, int(row["uTime"]) * 1000
        kind, price, avg = row["ordType"], row["px"], row["avgPx"]
        tif = {"ioc": "IOC", "fok": "FOK", "market": "GTC", "post_only": "GTC", "limit": "GTC"}[kind]
        ro = row["reduceOnly"]
    else:
        name, venue_id, echo = row["contract_code"], identifier(row, "order_id"), row.get("client_order_id")
        quantity, filled = base_quantity(item, row["volume"]), base_quantity(item, row["trade_volume"])
        created, updated = int(row["created_time"]) * 10**6, int(row["updated_time"]) * 10**6
        kind, price, avg = row["type"], row.get("price"), row.get("trade_avg_price")
        tif = str(row.get("time_in_force") or "gtc").upper()
        ro = row["reduce_only"]
    if name != item.raw_symbol.value or kind not in {"market", "limit", "ioc", "fok", "post_only"}:
        raise ValueError("HTX unexpected symbol or type in order report")
    state = STATES[row["state"]]
    if quantity.as_decimal() <= 0 or filled > quantity or (state == OrderStatus.FILLED and filled != quantity):
        raise ValueError("HTX inconsistent order quantities")
    order_type = OrderType.MARKET if kind == "market" else OrderType.LIMIT
    limit_price = number(price) if order_type == OrderType.LIMIT else None
    client = (identities.resolve(venue_id, echo, item.id, row["side"], quantity.as_decimal(), created,
                                 order_type.name, limit_price) if identities is not None else None)
    reduce_only = {"true": True, "false": False, "1": True, "0": False}[str(ro).lower()]
    return OrderStatusReport(
        account_id=account_id, instrument_id=item.id, venue_order_id=VenueOrderId(venue_id),
        client_order_id=client, order_side=SIDES[row["side"]], order_type=order_type,
        order_status=state, time_in_force=TimeInForce[tif], quantity=quantity, filled_qty=filled,
        price=item.make_price(limit_price) if limit_price is not None else None,
        avg_px=number(avg) if filled.as_decimal() and avg not in ("", None) else None,
        reduce_only=reduce_only, post_only=kind == "post_only", report_id=UUID4(),
        ts_accepted=created, ts_last=updated, ts_init=now,
    )


def fill_report(row, item, account_id, uid, identities, now, *, pushed=False):
    environment = item.info["environment"]
    if environment == "demo":
        name, venue_id, raw_id = row["instId"], identifier(row, "ordId"), identifier(row, "tradeId")
        side, echo = row["side"], row.get("clOrdId")
        quantity, price, ts = row["fillSz"], row["fillPx"], int(row["fillTime"]) * 1000
        fee, currency = -number(row["fee"]), identifier(row, "feeCcy")
        role = {"T": LiquiditySide.TAKER, "M": LiquiditySide.MAKER}[row["execType"]]
    else:
        name, venue_id, raw_id = row["contract_code"], identifier(row, "order_id"), identifier(row, "trade_id")
        side, echo = row["direction" if pushed else "side"], row.get("client_order_id")
        quantity, price, ts = row["trade_volume"], row["trade_price"], int(row["created_time"]) * 10**6
        fee, currency = number(row["trade_fee"]), identifier(row, "fee_currency")
        if currency != "USDT" and not pushed and fee:
            rate = number(row["deduction_price"])
            if rate <= 0:
                raise ValueError("HTX missing fee conversion for trade " + raw_id)
            fee /= rate
        role = {"TAKER": LiquiditySide.TAKER, "MAKER": LiquiditySide.MAKER}[row["role"].upper()]
    if name != item.raw_symbol.value or number(quantity) <= 0 or number(price) <= 0:
        raise ValueError("HTX invalid trade instrument, price or size")
    key = json.dumps([environment, uid, str(item.id), venue_id, raw_id], separators=(",", ":"))
    return FillReport(account_id=account_id, instrument_id=item.id, venue_order_id=VenueOrderId(venue_id),
                      client_order_id=identities.resolve(venue_id, echo, item.id, side) if identities is not None else None,
                      trade_id=TradeId(str(uuid5(NAMESPACE_URL, key))), order_side=SIDES[side],
                      last_qty=base_quantity(item, quantity), last_px=item.make_price(number(price)),
                      commission=Money(fee, Currency.from_str(currency)), liquidity_side=role,
                      report_id=UUID4(), ts_event=ts, ts_init=now)


def position_report(row, item, account, now):
    if row is None:
        size, price, ts = Decimal(0), None, now
    elif item.info["environment"] == "demo":
        if row["instId"] != item.raw_symbol.value or row["posSide"] != "net" or row["mgnMode"] != "cross":
            raise ValueError("HTX expected a cross-margin net position")
        size, price, ts = number(row["pos"]), row["avgPx"], int(row["uTime"]) * 1000
    else:
        if row["contract_code"] != item.raw_symbol.value or row["position_side"] != "both" or row["margin_mode"] != "cross":
            raise ValueError("HTX expected a cross-margin one-way position")
        size = number(row["volume"]) * {"buy": 1, "sell": -1}[row["direction"]]
        price, ts = row["open_avg_price"], int(row["updated_time"]) * 10**6
    side = PositionSide.FLAT if not size else (PositionSide.LONG if size > 0 else PositionSide.SHORT)
    return PositionStatusReport(account_id=account, instrument_id=item.id, position_side=side,
                                quantity=base_quantity(item, abs(size)), avg_px_open=number(price) if size else None,
                                report_id=UUID4(), ts_last=ts, ts_init=now)
