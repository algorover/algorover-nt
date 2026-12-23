"""Parse Bithumb public and legacy private payloads into Nautilus objects."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.bithumb.constants import FEE_RATE
from nautilus_trader.adapters.bithumb.symbol import instrument_id_from_market
from nautilus_trader.adapters.bithumb.symbol import market_code
from nautilus_trader.adapters.bithumb.symbol import split_market
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


def price_precision(text: str) -> int:
    """Fractional digits of a price string. ``1350`` is zero; ``1.20`` is two."""
    value = str(text).strip()
    if "." not in value:
        return 0
    return len(value.split(".", 1)[1])


def currency(code: str) -> Currency:
    return Currency.from_str(code.upper())


def instrument_from_market(market: str, price_text: str, ts_init: int) -> CurrencyPair:
    """A KRW (or other quote) spot pair. Size uses 8 decimals; the venue rejects a smaller order."""
    base, quote = split_market(market)
    instrument_id = instrument_id_from_market(market)
    precision = price_precision(price_text)
    increment = Decimal(1).scaleb(-precision) if precision else Decimal(1)
    size_increment = Decimal("0.00000001")
    fee = Decimal(FEE_RATE)
    return CurrencyPair(
        instrument_id=instrument_id,
        raw_symbol=Symbol(market.upper()),
        base_currency=currency(base),
        quote_currency=currency(quote),
        price_precision=precision,
        size_precision=8,
        price_increment=Price(increment, precision),
        size_increment=Quantity(size_increment, 8),
        ts_event=ts_init,
        ts_init=ts_init,
        min_quantity=Quantity(size_increment, 8),
        maker_fee=fee,
        taker_fee=fee,
        info={"market": market.upper()},
    )


def balance_amounts(total: Decimal, locked: Decimal, code: str) -> tuple[Decimal, Decimal, Decimal]:
    """Round to the currency precision first, then ``free = total - locked``.

    Bithumb reports ``available`` and ``in_use`` at different scales. Quantizing each
    side separately breaks Nautilus' ``total - locked == free`` check.
    """
    unit = currency(code)
    quantum = Decimal(1).scaleb(-unit.precision)
    total_q = total.quantize(quantum)
    locked_q = min(locked.quantize(quantum), total_q)
    if locked_q < 0:
        locked_q = Decimal(0)
    return total_q, locked_q, total_q - locked_q


def cash_rows(data: dict[str, Any]) -> list[tuple[str, Decimal, Decimal]]:
    """``(currency, total, locked)`` for every non-zero legacy balance field."""
    totals: dict[str, Decimal] = {}
    locked: dict[str, Decimal] = {}
    for key, value in data.items():
        name = str(key)
        if name.startswith("total_"):
            totals[name.removeprefix("total_").upper()] = Decimal(str(value))
        elif name.startswith("in_use_"):
            locked[name.removeprefix("in_use_").upper()] = Decimal(str(value))
    rows = []
    for code, total in totals.items():
        held = locked.get(code, Decimal(0))
        if total == 0 and held == 0:
            continue
        rows.append((code, total, held))
    return rows


def candle_row(payload: dict[str, Any], unit_minutes: int) -> tuple[int, str, str, str, str, str] | None:
    """One closed candle as ``(open_ms, open, high, low, close, base_volume)``.

    ``candle_date_time_utc`` is the open. A still-forming candle is the caller's to drop.
    Daily candles open at 15:00 UTC and are not represented here.
    """
    if unit_minutes <= 0:
        raise ValueError(f"Bithumb candle unit {unit_minutes} is not positive")
    opened = payload.get("candle_date_time_utc")
    if not isinstance(opened, str):
        return None
    open_ms = _utc_ms(opened)
    if open_ms is None:
        return None
    return (
        open_ms,
        str(payload["opening_price"]),
        str(payload["high_price"]),
        str(payload["low_price"]),
        str(payload["trade_price"]),
        str(payload["candle_acc_trade_volume"]),
    )


def kst_timestamp(payload: dict[str, Any]) -> str | None:
    """The exclusive ``to`` cursor. The API reads it as KST, not UTC."""
    value = payload.get("candle_date_time_kst")
    return str(value) if isinstance(value, str) and value else None


def order_status_from_quantities(remaining: Decimal, filled: Decimal, status_text: str | None) -> OrderStatus:
    text = (status_text or "").strip().lower()
    if text in {"cancel", "cancelled", "canceled"}:
        return OrderStatus.CANCELED
    if remaining <= 0 and filled > 0:
        return OrderStatus.FILLED
    if remaining <= 0 and text in {"completed", "done", "filled"}:
        return OrderStatus.CANCELED if filled == 0 else OrderStatus.FILLED
    if filled > 0:
        return OrderStatus.PARTIALLY_FILLED
    return OrderStatus.ACCEPTED


def legacy_side(value: str) -> OrderSide:
    text = value.strip().lower()
    if text in {"bid", "buy"}:
        return OrderSide.BUY
    if text in {"ask", "sell"}:
        return OrderSide.SELL
    raise ValueError(f"Bithumb order side {value!r} is not bid or ask")


def legacy_side_name(side: OrderSide) -> str:
    if side == OrderSide.BUY:
        return "bid"
    if side == OrderSide.SELL:
        return "ask"
    raise ValueError(f"Bithumb cannot send order side {side}")


def aggressor(ask_bid: str) -> AggressorSide:
    text = ask_bid.strip().upper()
    if text == "BID":
        return AggressorSide.BUYER
    if text == "ASK":
        return AggressorSide.SELLER
    return AggressorSide.NO_AGGRESSOR


def trade_search(value: Any) -> str | None:
    """Legacy ``search`` 1 is a buy fill and 2 is a sell fill. Deposits and other rows are ignored."""
    text = str(value or "").strip()
    if text in {"1", "2"}:
        return text
    return None


def market_of(order_currency: str, payment_currency: str) -> str:
    return market_code(order_currency, payment_currency)


def plain_decimal(value: Decimal) -> str:
    """A decimal string without scientific notation or trailing zeros."""
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def event_ns(value: Any) -> int:
    """Venue timestamps are microseconds (16 digits), milliseconds, or seconds."""
    text = str(value or "").strip()
    if not text.isdigit():
        return 0
    number = int(text)
    if len(text) >= 16:
        return number * 1_000
    if len(text) >= 13:
        return number * 1_000_000
    if len(text) >= 10:
        return number * 1_000_000_000
    return 0


def order_quantities(row: dict[str, Any]) -> tuple[Decimal, Decimal, Decimal, str | None]:
    """``(quantity, remaining, filled, price text)`` from a legacy order row."""
    quantity = _first_decimal(row, ("units", "order_qty", "quantity"))
    remaining = _first_decimal(row, ("units_remaining", "remaining", "units_remaining_qty"))
    filled = _first_decimal(row, ("units_filled", "filled"))
    contracts = row.get("contract")
    if filled == 0 and isinstance(contracts, list):
        filled = sum(
            (_first_decimal(item, ("units", "quantity")) for item in contracts if isinstance(item, dict)),
            Decimal(0),
        )
    if quantity == 0 and remaining + filled > 0:
        quantity = remaining + filled
    if remaining == 0 and quantity > filled and "units_remaining" not in row and "remaining" not in row:
        remaining = quantity - filled
    price = row.get("price")
    if price is None:
        price = row.get("order_price")
    return quantity, remaining, filled, None if price is None else str(price)


def _first_decimal(row: dict[str, Any], names: tuple[str, ...]) -> Decimal:
    for name in names:
        if name in row and row[name] not in (None, ""):
            return Decimal(str(row[name]))
    return Decimal(0)


def _utc_ms(text: str) -> int | None:
    from datetime import datetime
    from datetime import timezone

    try:
        opened = datetime.strptime(text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return int(opened.timestamp() * 1000)
