"""Kalshi perpetual market and candle conversion.

Kalshi quotes the dollar price of one contract (``KXBTCPERP`` at ``7.6660`` is
``0.0001 BTC``). Instruments present the coin price instead: the venue price is divided
by ``contract_size``, the contract size becomes the multiplier, and quantities stay in
whole contracts. So strategies see the same price scale as on other venues and the
notional (``quantity * price * multiplier``) is unchanged. Outbound prices are multiplied
back and rounded to the venue's 0.0001 tick.
"""

from __future__ import annotations

from collections.abc import Iterable
from collections.abc import Mapping
from datetime import datetime
from datetime import timezone
from decimal import ROUND_HALF_EVEN
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.kalshi.constants import KALSHI_CANDLE_MINUTES
from nautilus_trader.adapters.kalshi.constants import KALSHI_PRICE_TICK
from nautilus_trader.adapters.kalshi.symbol import kalshi_base
from nautilus_trader.adapters.kalshi.symbol import kalshi_instrument_id
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import BookOrder
from nautilus_trader.model.data import OrderBookDelta
from nautilus_trader.model.data import OrderBookDeltas
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import RecordFlag
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


# ``(close_ns, open, high, low, close, volume)`` in coin prices and contracts.
CandleRow = tuple[int, Decimal, Decimal, Decimal, Decimal, Decimal]

_NANOS = 1_000_000_000
_SNAPSHOT_LAST = RecordFlag.F_SNAPSHOT | RecordFlag.F_LAST


def _precision(value: Decimal) -> int:
    exponent = value.normalize().as_tuple().exponent
    return max(0, -int(exponent)) if isinstance(exponent, int) else 0


def contract_size(market: Mapping[str, Any]) -> Decimal:
    size = Decimal(str(market["contract_size"]))
    if size <= 0:
        raise ValueError(f"Kalshi market {market.get('ticker')} has contract_size {size}")
    return size


def coin_price(venue_price: Decimal | str, size: Decimal) -> Decimal:
    """The coin price of a per-contract venue price; exact, since the tick divides evenly."""
    return Decimal(str(venue_price)) / size


def venue_price(price: Decimal | str, size: Decimal) -> Decimal:
    """The per-contract venue price of a coin price, on the 0.0001 tick."""
    return (Decimal(str(price)) * size).quantize(KALSHI_PRICE_TICK, rounding=ROUND_HALF_EVEN)


def instrument_from_kalshi_market(market: Mapping[str, Any], ts_init: int) -> CryptoPerpetual:
    """A coin-priced USD perpetual for one ``GET /margin/markets`` entry."""
    ticker = str(market["ticker"])
    if Decimal(str(market["tick_size"])) != KALSHI_PRICE_TICK:
        raise ValueError(f"Kalshi market {ticker} has tick_size {market['tick_size']}, expected {KALSHI_PRICE_TICK}")
    if market.get("fractional_trading_enabled"):
        raise ValueError(f"Kalshi market {ticker} trades fractional contracts, which this adapter does not support")
    size = contract_size(market)
    increment = (KALSHI_PRICE_TICK / size).normalize()
    price_precision = _precision(increment)
    usd = Currency.from_str("USD")
    return CryptoPerpetual(
        instrument_id=kalshi_instrument_id(ticker),
        raw_symbol=Symbol(ticker),
        base_currency=Currency.from_str(kalshi_base(ticker)),
        quote_currency=usd,
        settlement_currency=usd,
        is_inverse=False,
        price_precision=price_precision,
        size_precision=0,
        price_increment=Price(increment, price_precision),
        size_increment=Quantity.from_int(1),
        multiplier=Quantity(size, _precision(size)),
        lot_size=Quantity.from_int(1),
        min_quantity=Quantity.from_int(1),
        # Margin and fees come from the venue settings of a run, as for the other perpetual adapters.
        margin_init=Decimal(0),
        margin_maint=Decimal(0),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=ts_init,
        info=dict(market),
    )


def kalshi_period_minutes(period_seconds: int) -> int:
    """The candlestick ``period_interval`` of a bar step; only 1 minute, 1 hour and 1 day exist."""
    minutes, remainder = divmod(int(period_seconds), 60)
    if remainder or minutes not in KALSHI_CANDLE_MINUTES:
        raise ValueError(f"Kalshi has no {period_seconds}s candle; it lists {KALSHI_CANDLE_MINUTES} minutes")
    return minutes


def kalshi_candle_rows(candles: Iterable[Mapping[str, Any]], size: Decimal) -> list[CandleRow]:
    """Close-stamped coin-price rows of a candlestick response, oldest first.

    A minute without trades has null prices and only ``price.previous`` (the last trade);
    it becomes a flat row at that price with zero volume. A candle with neither is skipped.
    """
    rows: dict[int, CandleRow] = {}
    for candle in candles:
        price = candle.get("price") or {}
        close_ns = int(candle["end_period_ts"]) * _NANOS
        if price.get("close") is not None:
            values = [coin_price(price[key], size) for key in ("open", "high", "low", "close")]
            rows[close_ns] = (close_ns, *values, Decimal(str(candle.get("volume") or "0")))
        elif price.get("previous") is not None:
            flat = coin_price(price["previous"], size)
            rows[close_ns] = (close_ns, flat, flat, flat, flat, Decimal(0))
    return [rows[key] for key in sorted(rows)]


def fill_candle_gaps(rows: list[CandleRow], step_ns: int) -> list[CandleRow]:
    """Insert a flat, zero-volume row for every missing step between two rows.

    Kalshi omits candles while the exchange is down (weekly maintenance, Thursdays around
    08:00-10:00 UTC). Without these rows every coarser bar built over that window would be
    dropped as incomplete. Nothing is invented before the first row or after the last.
    """
    filled: list[CandleRow] = []
    for row in rows:
        if filled:
            previous_close = filled[-1][4]
            cursor = filled[-1][0] + step_ns
            while cursor < row[0]:
                filled.append((cursor, previous_close, previous_close, previous_close, previous_close, Decimal(0)))
                cursor += step_ns
        filled.append(row)
    return filled


def bar_from_kalshi_row(bar_type: BarType, row: CandleRow, price_precision: int, size_precision: int) -> Bar:
    close_ns, open_, high, low, close, volume = row

    def price(value: Decimal) -> Price:
        return Price(value.quantize(Decimal(1).scaleb(-price_precision)), price_precision)

    quantity = volume.quantize(Decimal(1).scaleb(-size_precision))
    return Bar(
        bar_type=bar_type,
        open=price(open_),
        high=price(high),
        low=price(low),
        close=price(close),
        volume=Quantity.zero(size_precision) if quantity == 0 else Quantity(quantity, size_precision),
        ts_event=close_ns,
        ts_init=close_ns,
    )


def best_bid_ask(orderbook: Mapping[str, Any]) -> tuple[Decimal | None, Decimal | None]:
    """The touch of a REST order book. Levels are listed from the far side towards the touch."""
    bids = [Decimal(str(level[0])) for level in orderbook.get("bids") or []]
    asks = [Decimal(str(level[0])) for level in orderbook.get("asks") or []]
    return (max(bids) if bids else None), (min(asks) if asks else None)


def timestamp_ns(value: Any) -> int:
    """Nanoseconds of a venue timestamp such as ``2026-11-03T06:01:43.404203Z``; 0 when absent."""
    text = str(value or "")
    if not text:
        return 0
    head, _, tail = text.rstrip("Z").partition(".")
    moment = datetime.fromisoformat(head).replace(tzinfo=timezone.utc)
    return int(moment.timestamp()) * 1_000_000_000 + int(tail[:9].ljust(9, "0") or 0)


class KalshiBook:
    """
    One market's L2 book.

    The venue sends a signed size change per price level; Nautilus deltas carry the resulting
    size, so the levels are kept here. Prices stay in venue units and are converted on the way out.
    """

    def __init__(self, instrument: CryptoPerpetual) -> None:
        self._instrument = instrument
        self._size = Decimal(str(instrument.multiplier))
        self._levels: dict[OrderSide, dict[Decimal, Decimal]] = {OrderSide.BUY: {}, OrderSide.SELL: {}}

    def snapshot(self, bids: Iterable[Any], asks: Iterable[Any], sequence: int, ts_event: int, ts_init: int) -> OrderBookDeltas:
        instrument_id = self._instrument.id
        self._levels[OrderSide.BUY] = {Decimal(str(row[0])): Decimal(str(row[1])) for row in bids}
        self._levels[OrderSide.SELL] = {Decimal(str(row[0])): Decimal(str(row[1])) for row in asks}
        rows = [(side, price, size) for side, levels in self._levels.items() for price, size in levels.items() if size > 0]
        deltas = [OrderBookDelta(instrument_id, BookAction.CLEAR, None, RecordFlag.F_SNAPSHOT if rows else _SNAPSHOT_LAST,
                                 sequence, ts_event, ts_init)]
        for index, (side, price, size) in enumerate(rows):
            flags = _SNAPSHOT_LAST if index == len(rows) - 1 else RecordFlag.F_SNAPSHOT
            deltas.append(OrderBookDelta(instrument_id, BookAction.ADD, self._order(side, price, size), flags, sequence, ts_event, ts_init))
        return OrderBookDeltas(instrument_id, deltas)

    def apply(self, side: str, price: Any, change: Any, sequence: int, ts_event: int, ts_init: int) -> OrderBookDeltas:
        order_side = OrderSide.BUY if side == "bid" else OrderSide.SELL
        level = Decimal(str(price))
        levels = self._levels[order_side]
        before = levels.get(level, Decimal(0))
        after = before + Decimal(str(change))
        if after <= 0:
            levels.pop(level, None)
            action = BookAction.DELETE
            after = Decimal(0)
        else:
            levels[level] = after
            action = BookAction.UPDATE if before > 0 else BookAction.ADD
        delta = OrderBookDelta(self._instrument.id, action, self._order(order_side, level, after), RecordFlag.F_LAST,
                               sequence, ts_event, ts_init)
        return OrderBookDeltas(self._instrument.id, [delta])

    def _order(self, side: OrderSide, price: Decimal, size: Decimal) -> BookOrder:
        return BookOrder(side, self._instrument.make_price(coin_price(price, self._size)), self._instrument.make_qty(size), 0)


def quote_from_kalshi_ticker(instrument: CryptoPerpetual, message: Mapping[str, Any], ts_event: int, ts_init: int) -> QuoteTick | None:
    """A quote tick of a ``ticker`` message; None until both sides of the book have a price."""
    size = Decimal(str(instrument.multiplier))
    bid, ask = message.get("bid"), message.get("ask")
    if not bid or not ask:
        return None
    return QuoteTick(
        instrument.id,
        instrument.make_price(coin_price(bid, size)),
        instrument.make_price(coin_price(ask, size)),
        instrument.make_qty(Decimal(str(message.get("bid_size_fp") or 0))),
        instrument.make_qty(Decimal(str(message.get("ask_size_fp") or 0))),
        ts_event,
        ts_init,
    )


def trade_from_kalshi(instrument: CryptoPerpetual, message: Mapping[str, Any], ts_init: int) -> TradeTick:
    size = Decimal(str(instrument.multiplier))
    return TradeTick(
        instrument.id,
        instrument.make_price(coin_price(message["price"], size)),
        instrument.make_qty(Decimal(str(message["count"]))),
        AggressorSide.BUYER if message.get("taker_side") == "bid" else AggressorSide.SELLER,
        TradeId(str(message["trade_id"])),
        int(message["ts_ms"]) * 1_000_000,
        ts_init,
    )
