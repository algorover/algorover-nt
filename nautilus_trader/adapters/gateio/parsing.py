"""Parse Gate.io USDT futures public WebSocket payloads into Nautilus data."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.symbol import gateio_instrument_id
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import BookOrder
from nautilus_trader.model.data import NULL_ORDER
from nautilus_trader.model.data import OrderBookDelta
from nautilus_trader.model.data import OrderBookDeltas
from nautilus_trader.model.data import OrderBookDepth10
from nautilus_trader.model.data import MarkPriceUpdate
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import RecordFlag
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


_DEPTH10 = 10


def split_gateio_candle_name(name: str) -> tuple[str, str]:
    """Split ``1m_BTC_USDT`` into the interval and the native contract."""
    interval, separator, contract = str(name).partition("_")
    if not separator or not interval or not contract:
        raise ValueError(f"invalid Gate.io candlestick name {name!r}")
    return interval, contract


def quote_tick_from_gateio(
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> QuoteTick:
    """Parse one ``futures.book_ticker`` result into a top-of-book quote."""
    instrument_id = gateio_instrument_id(str(payload["s"]), GateioProductType.PERP)
    bid_text = _decimal_text(payload["b"])
    ask_text = _decimal_text(payload["a"])
    bid_size_text = _decimal_text(payload["B"])
    ask_size_text = _decimal_text(payload["A"])
    price_precision = _shared_precision(bid_text, ask_text, instrument, "price")
    size_precision = _shared_precision(bid_size_text, ask_size_text, instrument, "size")
    return QuoteTick(
        instrument_id=instrument_id,
        bid_price=_price(bid_text, instrument, price_precision),
        ask_price=_price(ask_text, instrument, price_precision),
        bid_size=_quantity(bid_size_text, instrument, size_precision),
        ask_size=_quantity(ask_size_text, instrument, size_precision),
        ts_event=_event_nanos(payload.get("t")),
        ts_init=ts_init,
    )


def mark_price_from_gateio(
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> MarkPriceUpdate | None:
    """Parse one ``futures.tickers`` row into the exchange mark price.

    Returns None when the row has no positive mark. The receive time is the event
    time: staleness is "no new mark arrived", not the exchange clock.
    """
    raw = payload.get("mark_price")
    if raw is None or str(raw).strip() in {"", "0", "0.0"}:
        return None
    text = _decimal_text(raw)
    if Decimal(text) <= 0:
        return None
    contract = payload.get("contract") or payload.get("s")
    if not contract:
        return None
    price_precision = _shared_precision(text, text, instrument, "price")
    return MarkPriceUpdate(
        instrument_id=gateio_instrument_id(str(contract), GateioProductType.PERP),
        value=_price(text, instrument, price_precision),
        ts_event=ts_init,
        ts_init=ts_init,
    )


def trade_ticks_from_gateio(
    payloads: list[dict[str, Any]],
    ts_init: int,
    instrument: Instrument | None = None,
) -> list[TradeTick]:
    """Parse a ``futures.trades`` result. Positive size is a taker buy."""
    ticks: list[TradeTick] = []
    for payload in payloads:
        signed = Decimal(_decimal_text(payload["size"]))
        if signed == 0:
            continue
        size_text = _decimal_text(abs(signed))
        price_text = _decimal_text(payload["price"])
        price_precision = _shared_precision(price_text, price_text, instrument, "price")
        size_precision = _shared_precision(size_text, size_text, instrument, "size")
        event = payload.get("create_time_ms")
        if event is None:
            event = payload.get("create_time")
        ticks.append(
            TradeTick(
                instrument_id=gateio_instrument_id(
                    str(payload["contract"]),
                    GateioProductType.PERP,
                ),
                price=_price(price_text, instrument, price_precision),
                size=_quantity(size_text, instrument, size_precision),
                aggressor_side=AggressorSide.BUYER if signed > 0 else AggressorSide.SELLER,
                trade_id=TradeId(str(payload["id"])),
                ts_event=_event_nanos(event),
                ts_init=ts_init,
            ),
        )
    return ticks


def order_book_deltas_from_gateio(
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> OrderBookDeltas:
    """Parse a ``futures.order_book`` snapshot (``event=all``) into L2 deltas."""
    instrument_id = gateio_instrument_id(str(payload["contract"]), GateioProductType.PERP)
    ts_event = _event_nanos(payload.get("t"))
    sequence = int(payload.get("id") or payload.get("t") or 0)
    bids, asks = _book_orders(payload, instrument)
    deltas: list[OrderBookDelta] = [
        OrderBookDelta(
            instrument_id=instrument_id,
            action=BookAction.CLEAR,
            order=None,
            flags=RecordFlag.F_SNAPSHOT,
            sequence=sequence,
            ts_event=ts_event,
            ts_init=ts_init,
        ),
    ]
    orders = [(OrderSide.BUY, order) for order in bids]
    orders.extend((OrderSide.SELL, order) for order in asks)
    if not orders:
        deltas[0] = OrderBookDelta(
            instrument_id=instrument_id,
            action=BookAction.CLEAR,
            order=None,
            flags=RecordFlag.F_SNAPSHOT | RecordFlag.F_LAST,
            sequence=sequence,
            ts_event=ts_event,
            ts_init=ts_init,
        )
    for index, (side, order) in enumerate(orders):
        flags = RecordFlag.F_SNAPSHOT
        if index == len(orders) - 1:
            flags |= RecordFlag.F_LAST
        deltas.append(
            OrderBookDelta(
                instrument_id=instrument_id,
                action=BookAction.ADD,
                order=BookOrder(side, order.price, order.size, 0),
                flags=flags,
                sequence=sequence,
                ts_event=ts_event,
                ts_init=ts_init,
            ),
        )
    return OrderBookDeltas(instrument_id=instrument_id, deltas=deltas)


def order_book_depth10_from_gateio(
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> OrderBookDepth10:
    """Parse the top 10 levels of a ``futures.order_book`` snapshot."""
    instrument_id = gateio_instrument_id(str(payload["contract"]), GateioProductType.PERP)
    bids, asks = _book_orders(payload, instrument)
    bids = bids[:_DEPTH10]
    asks = asks[:_DEPTH10]
    count = max(len(bids), len(asks))
    if len(bids) < count:
        bids = bids + [NULL_ORDER] * (count - len(bids))
    if len(asks) < count:
        asks = asks + [NULL_ORDER] * (count - len(asks))
    zeros = [0] * count
    return OrderBookDepth10(
        instrument_id=instrument_id,
        bids=bids,
        asks=asks,
        bid_counts=zeros,
        ask_counts=zeros,
        flags=RecordFlag.F_SNAPSHOT,
        sequence=int(payload.get("id") or payload.get("t") or 0),
        ts_event=_event_nanos(payload.get("t")),
        ts_init=ts_init,
    )


def bar_from_gateio(
    bar_type: BarType,
    candle: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> Bar:
    """
    Parse one closed Gate candlestick.

    Gate stamps ``t`` with the opening second. The bar's event time is the close,
    matching historical REST bars.
    """
    open_text = _decimal_text(candle["o"])
    high_text = _decimal_text(candle["h"])
    low_text = _decimal_text(candle["l"])
    close_text = _decimal_text(candle["c"])
    volume_text = _decimal_text(candle.get("v") or "0")
    price_precision = _shared_precision(open_text, high_text, instrument, "price")
    price_precision = max(
        price_precision,
        _shared_precision(low_text, close_text, instrument, "price"),
    )
    size_precision = _shared_precision(volume_text, volume_text, instrument, "size")
    interval_ns = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
    ts_event = int(candle["t"]) * 1_000_000_000 + interval_ns
    volume = (
        Quantity.zero(size_precision)
        if Decimal(volume_text) == 0
        else _quantity(volume_text, instrument, size_precision)
    )
    return Bar(
        bar_type=bar_type,
        open=_price(open_text, instrument, price_precision),
        high=_price(high_text, instrument, price_precision),
        low=_price(low_text, instrument, price_precision),
        close=_price(close_text, instrument, price_precision),
        volume=volume,
        ts_event=ts_event,
        ts_init=ts_init,
    )


class GateioCandleTracker:
    """Yield each candlestick once, when Gate sets ``w`` or a later candle replaces it."""

    def __init__(self) -> None:
        self._latest: dict[tuple[str, str], dict[str, Any]] = {}
        self._emitted: set[tuple[str, str, int]] = set()

    def push(
        self,
        instrument_key: str,
        interval: str,
        rows: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        """Return candles that closed with this batch, in arrival order."""
        closed: list[dict[str, Any]] = []
        state_key = (instrument_key, interval)
        for row in rows:
            if not isinstance(row, dict) or "t" not in row:
                raise ValueError(f"invalid Gate.io candlestick {row!r}")
            open_second = int(row["t"])
            previous = self._latest.get(state_key)
            self._latest[state_key] = row
            if row.get("w") is True:
                candidate = row
            elif previous is not None and int(previous["t"]) < open_second:
                candidate = previous
            else:
                continue
            token = (instrument_key, interval, int(candidate["t"]))
            if token in self._emitted:
                continue
            self._emitted.add(token)
            closed.append(candidate)
        return closed


def _book_orders(
    payload: dict[str, Any],
    instrument: Instrument | None,
) -> tuple[list[BookOrder], list[BookOrder]]:
    raw_bids = _levels(payload.get("bids"))
    raw_asks = _levels(payload.get("asks"))
    price_precision = 0
    size_precision = 0
    parsed: list[tuple[str, str, str]] = []
    for side, rows in (("bid", raw_bids), ("ask", raw_asks)):
        for price_text, size_text in rows:
            price_precision = max(price_precision, _decimal_precision(price_text))
            size_precision = max(size_precision, _decimal_precision(size_text))
            parsed.append((side, price_text, size_text))
    if instrument is not None:
        price_precision = instrument.price_precision
        size_precision = instrument.size_precision

    bids: list[BookOrder] = []
    asks: list[BookOrder] = []
    for side, price_text, size_text in parsed:
        if Decimal(size_text) <= 0:
            continue
        order = BookOrder(
            OrderSide.BUY if side == "bid" else OrderSide.SELL,
            _price(price_text, instrument, price_precision),
            _quantity(size_text, instrument, size_precision),
            0,
        )
        (bids if side == "bid" else asks).append(order)
    bids.sort(key=lambda order: order.price, reverse=True)
    asks.sort(key=lambda order: order.price)
    return bids, asks


def _levels(rows: Any) -> list[tuple[str, str]]:
    if not rows:
        return []
    if not isinstance(rows, list):
        raise ValueError(f"Gate.io order book side was not a list: {rows!r}")
    levels: list[tuple[str, str]] = []
    for row in rows:
        if isinstance(row, dict):
            price = row.get("p")
            size = row.get("s")
        elif isinstance(row, (list, tuple)) and len(row) >= 2:
            price, size = row[0], row[1]
        else:
            raise ValueError(f"invalid Gate.io order book level {row!r}")
        levels.append((_decimal_text(price), _decimal_text(size)))
    return levels


def _shared_precision(
    left: str,
    right: str,
    instrument: Instrument | None,
    kind: str,
) -> int:
    if instrument is not None:
        return instrument.price_precision if kind == "price" else instrument.size_precision
    return max(_decimal_precision(left), _decimal_precision(right))


def _price(text: str, instrument: Instrument | None, precision: int) -> Price:
    if instrument is not None:
        return instrument.make_price(Decimal(text))
    return Price(Decimal(text), precision)


def _quantity(text: str, instrument: Instrument | None, precision: int) -> Quantity:
    number = Decimal(text)
    if instrument is not None:
        return instrument.make_qty(number)
    if number == 0:
        return Quantity.zero(precision)
    return Quantity(number, precision)


def _decimal_text(value: Any) -> str:
    if isinstance(value, str):
        text = value.strip()
    else:
        text = format(Decimal(str(value)), "f")
    if text.startswith("+"):
        text = text[1:]
    if not text or text in {".", "-", "-."}:
        raise ValueError(f"invalid Gate.io number {value!r}")
    return text


def _decimal_precision(text: str) -> int:
    if "." not in text:
        return 0
    return len(text.split(".", 1)[1])


def _event_nanos(value: Any) -> int:
    """Convert a Gate second or millisecond timestamp to nanoseconds."""
    if value is None:
        raise ValueError("Gate.io market-data message has no timestamp")
    timestamp = int(value)
    if timestamp < 0:
        raise ValueError(f"invalid Gate.io timestamp {value!r}")
    if timestamp < 1_000_000_000_000:
        return timestamp * 1_000_000_000
    return timestamp * 1_000_000
