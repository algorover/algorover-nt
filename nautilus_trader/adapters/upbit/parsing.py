"""Parse Upbit public and private payloads into Nautilus objects."""

from __future__ import annotations

from datetime import datetime
from datetime import timezone
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.upbit.constants import FEE_RATE
from nautilus_trader.adapters.upbit.symbol import instrument_id_from_market
from nautilus_trader.adapters.upbit.symbol import split_market
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


def currency(code: str) -> Currency:
    return Currency.from_str(code.upper())


# Published quote steps. The lower bound is inclusive. KRW books sampled on 2026-11-10
# matched every band that had a trade; the 5, 50 and 500 steps are the published bands
# that had no market that day. USDT steps were checked the same way on 2026-11-11,
# including tick_size from /v1/orderbook/instruments.
_KRW_TICKS: tuple[tuple[Decimal, Decimal], ...] = (
    (Decimal(1_000_000), Decimal(1000)),
    (Decimal(500_000), Decimal(500)),
    (Decimal(100_000), Decimal(100)),
    (Decimal(50_000), Decimal(50)),
    (Decimal(10_000), Decimal(10)),
    (Decimal(5_000), Decimal(5)),
    (Decimal(100), Decimal(1)),
    (Decimal(10), Decimal("0.1")),
    (Decimal(1), Decimal("0.01")),
    (Decimal("0.1"), Decimal("0.001")),
    (Decimal("0.01"), Decimal("0.0001")),
    (Decimal("0.001"), Decimal("0.00001")),
    (Decimal("0.0001"), Decimal("0.000001")),
    (Decimal("0.00001"), Decimal("0.0000001")),
)
_USDT_TICKS: tuple[tuple[Decimal, Decimal], ...] = (
    (Decimal(10), Decimal("0.01")),
    (Decimal(1), Decimal("0.001")),
    (Decimal("0.1"), Decimal("0.0001")),
    (Decimal("0.01"), Decimal("0.00001")),
    (Decimal("0.001"), Decimal("0.000001")),
    (Decimal("0.0001"), Decimal("0.0000001")),
)
_FINEST_TICK = Decimal("0.00000001")


def _quote_step(price: Decimal, bands: tuple[tuple[Decimal, Decimal], ...]) -> Decimal:
    if price <= 0:
        raise ValueError(f"Upbit price {price} is not positive")
    for floor, tick in bands:
        if price >= floor:
            return tick
    return _FINEST_TICK


def krw_tick(price: Decimal) -> Decimal:
    """KRW quote step at ``price``."""
    return _quote_step(price, _KRW_TICKS)


def usdt_tick(price: Decimal) -> Decimal:
    """USDT quote step at ``price``."""
    return _quote_step(price, _USDT_TICKS)


def quote_tick(quote: str, price: Decimal) -> Decimal:
    """The order step for ``quote`` at ``price``. BTC-quoted markets are not loaded."""
    if quote == "KRW":
        return krw_tick(price)
    if quote == "USDT":
        return usdt_tick(price)
    raise ValueError(f"Upbit quote {quote} has no tick rule")


def on_tick(price: Decimal, quote: str = "KRW") -> bool:
    return price % quote_tick(quote, price) == 0


def instrument_from_market(market: str, price_text: str, ts_init: int) -> CurrencyPair:
    """A KRW or USDT spot pair. Size uses 8 decimals, which is the volume scale the candles report."""
    base, quote = split_market(market)
    if quote not in {"KRW", "USDT"}:
        raise ValueError(f"Upbit adapter loads KRW and USDT markets only, was {market}")
    instrument_id = instrument_id_from_market(market)
    tick = quote_tick(quote, Decimal(str(price_text)))
    precision = max(0, -tick.as_tuple().exponent)
    size_increment = Decimal("0.00000001")
    fee = Decimal(FEE_RATE)
    return CurrencyPair(
        instrument_id=instrument_id,
        raw_symbol=Symbol(market.upper()),
        base_currency=currency(base),
        quote_currency=currency(quote),
        price_precision=precision,
        size_precision=8,
        price_increment=Price(tick, precision),
        size_increment=Quantity(size_increment, 8),
        ts_event=ts_init,
        ts_init=ts_init,
        min_quantity=Quantity(size_increment, 8),
        maker_fee=fee,
        taker_fee=fee,
        info={"market": market.upper()},
    )


def balance_amounts(free: Decimal, locked: Decimal, code: str) -> tuple[Decimal, Decimal, Decimal]:
    """Quantize the sum and the lock, then free is the difference.

    Upbit's ``balance`` is available and ``locked`` is reserved. Rounding each side and
    adding them can show more than the wallet holds. The total is the rounded sum, and
    free is that total minus the rounded lock, so ``total - locked == free``.
    """
    unit = currency(code)
    quantum = Decimal(1).scaleb(-unit.precision)
    total_q = (free + locked).quantize(quantum)
    locked_q = locked.quantize(quantum)
    if total_q < 0:
        total_q = Decimal(0)
    if locked_q < 0:
        locked_q = Decimal(0)
    if locked_q > total_q:
        locked_q = total_q
    return total_q, locked_q, total_q - locked_q


def cash_rows(accounts: list[dict[str, Any]]) -> list[tuple[str, Decimal, Decimal]]:
    """``(currency, free, locked)`` for every non-zero account row."""
    rows = []
    for row in accounts:
        code = str(row.get("currency") or "").upper()
        if not code:
            continue
        free = Decimal(str(row.get("balance") or "0"))
        locked = Decimal(str(row.get("locked") or "0"))
        if free == 0 and locked == 0:
            continue
        rows.append((code, free, locked))
    return rows


def candle_row(payload: dict[str, Any], unit_minutes: int) -> tuple[int, str, str, str, str, str] | None:
    """One candle as ``(open_ms, open, high, low, close, base_volume)``.

    ``candle_date_time_utc`` is the open. ``timestamp`` is the last trade and is not the open.
    A still-forming candle is the caller's to drop. Day, week, month and year candles open at UTC midnight.
    """
    if unit_minutes <= 0:
        raise ValueError(f"Upbit candle unit {unit_minutes} is not positive")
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


def utc_timestamp(payload: dict[str, Any]) -> str | None:
    """The exclusive ``to`` cursor. Upbit reads that parameter as UTC."""
    value = payload.get("candle_date_time_utc")
    return str(value) if isinstance(value, str) and value else None


def order_side(value: str) -> OrderSide:
    text = value.strip().lower()
    if text in {"bid", "buy"}:
        return OrderSide.BUY
    if text in {"ask", "sell"}:
        return OrderSide.SELL
    raise ValueError(f"Upbit order side {value!r} is not bid or ask")


def side_name(side: OrderSide) -> str:
    if side == OrderSide.BUY:
        return "bid"
    if side == OrderSide.SELL:
        return "ask"
    raise ValueError(f"Upbit cannot send order side {side}")


def order_status(state: str, remaining: Decimal, filled: Decimal) -> OrderStatus:
    text = state.strip().lower()
    if text == "cancel":
        return OrderStatus.CANCELED
    if text == "done" or (remaining <= 0 and filled > 0):
        return OrderStatus.FILLED
    if text == "watch":
        return OrderStatus.ACCEPTED
    if filled > 0:
        return OrderStatus.PARTIALLY_FILLED
    return OrderStatus.ACCEPTED


def aggressor(ask_bid: str) -> AggressorSide:
    text = ask_bid.strip().upper()
    if text == "BID":
        return AggressorSide.BUYER
    if text == "ASK":
        return AggressorSide.SELLER
    return AggressorSide.NO_AGGRESSOR


def plain_decimal(value: Decimal) -> str:
    """A decimal string without scientific notation or trailing zeros."""
    text = format(value, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def event_ns(value: Any) -> int:
    """ISO-8601 timestamps, including a trailing ``Z`` and a numeric offset."""
    text = str(value or "").strip()
    if not text:
        return 0
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        stamp = datetime.fromisoformat(text)
    except ValueError:
        return 0
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return int(stamp.timestamp() * 1_000_000_000)


def order_quantities(row: dict[str, Any]) -> tuple[Decimal, Decimal, Decimal, str | None]:
    """``(quantity, remaining, filled, price text)`` from an order object.

    A market buy has no base volume until it trades. Quantity is then the executed volume.
    """
    filled = _decimal(row.get("executed_volume"))
    remaining = _decimal(row.get("remaining_volume"))
    quantity = _decimal(row.get("volume"))
    if quantity == 0 and remaining + filled > 0:
        quantity = remaining + filled
    price = row.get("price")
    # ``price`` on a market buy is the KRW budget, not a limit price.
    if row.get("ord_type") in {"price", "market"}:
        price = None
    return quantity, remaining, filled, None if price in (None, "") else str(price)


def trade_rows(order: dict[str, Any]) -> list[dict[str, Any]]:
    """The order's own trades. Fewer trades than ``trades_count`` is incomplete, not a short history."""
    count = int(order.get("trades_count") or 0)
    trades = order.get("trades")
    if count == 0:
        return []
    if not isinstance(trades, list) or len(trades) < count:
        raise ValueError(
            f"Upbit order {order.get('uuid')} reported {count} trades and returned "
            f"{len(trades) if isinstance(trades, list) else 0}",
        )
    return [row for row in trades if isinstance(row, dict)]


def trade_fees(order: dict[str, Any], trades: list[dict[str, Any]]) -> list[Decimal]:
    """Each trade's share of the order's fee, in the quote currency, in the order of ``trades``.

    Upbit reports the fee once per order: ``paid_fee`` is what the order has paid so far. A trade
    in ``GET /v1/order`` carries ``funds`` (its price times volume) and no fee of its own; the
    ``bid_fee`` and ``ask_fee`` of ``/v1/orders/chance`` are the market's rates, not trade fields
    (2026-11-18 live order details). One order pays one rate, so a trade's share is
    ``paid_fee * funds / sum(funds)`` over the trades listed with it, and an earlier trade of a
    partially filled order keeps the share it had when later trades arrive.
    """
    paid = _decimal(order.get("paid_fee"))
    funds = [_trade_funds(trade) for trade in trades]
    total = sum(funds, Decimal(0))
    if paid <= 0 or total <= 0:
        return [Decimal(0) for _ in trades]
    return [paid * amount / total for amount in funds]


def _trade_funds(trade: dict[str, Any]) -> Decimal:
    if trade.get("funds") not in (None, ""):
        return Decimal(str(trade["funds"]))
    return _decimal(trade.get("price")) * _decimal(trade.get("volume"))


def _decimal(value: Any) -> Decimal:
    if value in (None, ""):
        return Decimal(0)
    return Decimal(str(value))


def _utc_ms(text: str) -> int | None:
    try:
        opened = datetime.strptime(text, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    return int(opened.timestamp() * 1000)
