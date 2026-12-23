"""Parse Bitget UTA public WebSocket payloads into Nautilus data."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.symbol import bitget_instrument_id
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import BookOrder
from nautilus_trader.model.data import NULL_ORDER
from nautilus_trader.model.data import OrderBookDelta
from nautilus_trader.model.data import OrderBookDeltas
from nautilus_trader.model.data import MarkPriceUpdate
from nautilus_trader.model.data import OrderBookDepth10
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
_INST_TYPES = {
    "spot": BitgetProductType.SPOT,
    "usdt-futures": BitgetProductType.USDT_FUTURES,
    "usdc-futures": BitgetProductType.USDC_FUTURES,
    "coin-futures": BitgetProductType.COIN_FUTURES,
}


def product_type_from_inst_type(inst_type: str) -> BitgetProductType:
    """Return the product category for a public WebSocket ``instType``."""
    product_type = _INST_TYPES.get(str(inst_type))
    if product_type is None:
        raise ValueError(f"unsupported Bitget instType {inst_type!r}")
    return product_type


def quote_tick_from_bitget(
    arg: dict[str, Any],
    payload: dict[str, Any],
    ts_init: int,
    *,
    ts_ms: Any,
    instrument: Instrument | None = None,
) -> QuoteTick:
    """Parse one ticker snapshot into a top-of-book quote."""
    instrument_id = bitget_instrument_id(
        str(arg["symbol"]),
        product_type_from_inst_type(str(arg["instType"])),
    )
    bid_text = _decimal_text(payload["bid1Price"])
    ask_text = _decimal_text(payload["ask1Price"])
    bid_size_text = _decimal_text(payload["bid1Size"])
    ask_size_text = _decimal_text(payload["ask1Size"])
    price_precision = _shared_precision(bid_text, ask_text, instrument, "price")
    size_precision = _shared_precision(bid_size_text, ask_size_text, instrument, "size")
    return QuoteTick(
        instrument_id=instrument_id,
        bid_price=_price(bid_text, instrument, price_precision),
        ask_price=_price(ask_text, instrument, price_precision),
        bid_size=_quantity(bid_size_text, instrument, size_precision),
        ask_size=_quantity(ask_size_text, instrument, size_precision),
        ts_event=_millis_to_nanos(ts_ms),
        ts_init=ts_init,
    )


def mark_price_from_bitget(
    arg: dict[str, Any],
    payload: dict[str, Any],
    ts_init: int,
    *,
    instrument: Instrument | None = None,
) -> MarkPriceUpdate | None:
    """Parse a futures ticker ``markPrice``. Spot tickers omit it and return None."""
    raw = payload.get("markPrice")
    if raw is None or str(raw).strip() == "":
        return None
    product = product_type_from_inst_type(str(arg["instType"]))
    if product is BitgetProductType.SPOT:
        return None
    text = _decimal_text(raw)
    if Decimal(text) <= 0:
        return None
    instrument_id = bitget_instrument_id(str(arg["symbol"]), product)
    precision = _shared_precision(text, text, instrument, "price")
    return MarkPriceUpdate(
        instrument_id=instrument_id,
        value=_price(text, instrument, precision),
        ts_event=ts_init,
        ts_init=ts_init,
    )


def trade_ticks_from_bitget(
    arg: dict[str, Any],
    payloads: list[dict[str, Any]],
    ts_init: int,
    instrument: Instrument | None = None,
) -> list[TradeTick]:
    """Parse a ``publicTrade`` batch. ``S=buy`` is a taker buy."""
    instrument_id = bitget_instrument_id(
        str(arg["symbol"]),
        product_type_from_inst_type(str(arg["instType"])),
    )
    ticks: list[TradeTick] = []
    for payload in payloads:
        size_text = _decimal_text(payload["v"])
        if Decimal(size_text) <= 0:
            continue
        price_text = _decimal_text(payload["p"])
        side = str(payload.get("S") or "").lower()
        if side not in {"buy", "sell"}:
            raise ValueError(f"invalid Bitget trade side {payload.get('S')!r}")
        price_precision = _shared_precision(price_text, price_text, instrument, "price")
        size_precision = _shared_precision(size_text, size_text, instrument, "size")
        ticks.append(
            TradeTick(
                instrument_id=instrument_id,
                price=_price(price_text, instrument, price_precision),
                size=_quantity(size_text, instrument, size_precision),
                aggressor_side=AggressorSide.BUYER if side == "buy" else AggressorSide.SELLER,
                trade_id=TradeId(str(payload["i"])),
                ts_event=_millis_to_nanos(payload.get("T")),
                ts_init=ts_init,
            ),
        )
    return ticks


def order_book_deltas_from_bitget(
    arg: dict[str, Any],
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> OrderBookDeltas:
    """Parse a ``books5`` snapshot into L2 clear-then-add deltas."""
    instrument_id = bitget_instrument_id(
        str(arg["symbol"]),
        product_type_from_inst_type(str(arg["instType"])),
    )
    ts_event = _millis_to_nanos(payload.get("ts"))
    sequence = int(payload.get("seq") or 0)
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


def order_book_depth10_from_bitget(
    arg: dict[str, Any],
    payload: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> OrderBookDepth10:
    """Parse a ``books5`` snapshot into a depth-10 view, padding missing levels."""
    instrument_id = bitget_instrument_id(
        str(arg["symbol"]),
        product_type_from_inst_type(str(arg["instType"])),
    )
    bids, asks = _book_orders(payload, instrument)
    bids = (bids + [NULL_ORDER] * _DEPTH10)[:_DEPTH10]
    asks = (asks + [NULL_ORDER] * _DEPTH10)[:_DEPTH10]
    return OrderBookDepth10(
        instrument_id=instrument_id,
        bids=bids,
        asks=asks,
        bid_counts=[0] * _DEPTH10,
        ask_counts=[0] * _DEPTH10,
        flags=RecordFlag.F_SNAPSHOT,
        sequence=int(payload.get("seq") or 0),
        ts_event=_millis_to_nanos(payload.get("ts")),
        ts_init=ts_init,
    )


def bar_from_bitget(
    bar_type: BarType,
    candle: dict[str, Any],
    ts_init: int,
    instrument: Instrument | None = None,
) -> Bar:
    """
    Parse one closed Bitget candlestick.

    ``start`` is the opening millisecond. The bar's event time is the close,
    matching historical REST bars.
    """
    open_text = _decimal_text(candle["open"])
    high_text = _decimal_text(candle["high"])
    low_text = _decimal_text(candle["low"])
    close_text = _decimal_text(candle["close"])
    volume_text = _decimal_text(candle.get("volume") or "0")
    price_precision = _shared_precision(open_text, high_text, instrument, "price")
    price_precision = max(
        price_precision,
        _shared_precision(low_text, close_text, instrument, "price"),
    )
    size_precision = _shared_precision(volume_text, volume_text, instrument, "size")
    interval_ns = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
    ts_event = _millis_to_nanos(candle["start"]) + interval_ns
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


class BitgetCandleTracker:
    """Yield each candlestick once, when a later window replaces it."""

    def __init__(self) -> None:
        self._latest: dict[tuple[str, str], dict[str, Any]] = {}
        self._emitted: set[tuple[str, str, int]] = set()

    def push(
        self,
        instrument_key: str,
        interval: str,
        candle: dict[str, Any],
    ) -> list[dict[str, Any]]:
        """Return the previous candle when ``start`` moves forward."""
        return self.observe(instrument_key, interval, [candle], history=False)

    def observe(
        self,
        instrument_key: str,
        interval: str,
        candles: list[dict[str, Any]],
        *,
        history: bool,
    ) -> list[dict[str, Any]]:
        """
        Return candles that closed with this batch.

        A history snapshot (the first ``kline`` push can contain hundreds of
        windows) only remembers the newest window. It does not publish that
        backlog. A later window emits the one candle that was being followed.
        """
        if not candles:
            return []
        ordered = sorted(candles, key=lambda candle: int(candle["start"]))
        if history or len(ordered) > 1:
            newest = ordered[-1]
            previous = self._latest.get((instrument_key, interval))
            self._latest[(instrument_key, interval)] = newest
            if previous is None or int(previous["start"]) >= int(newest["start"]):
                return []
            return self._emit(instrument_key, interval, previous)
        return self._advance(instrument_key, interval, ordered[0])

    def _advance(
        self,
        instrument_key: str,
        interval: str,
        candle: dict[str, Any],
    ) -> list[dict[str, Any]]:
        if "start" not in candle:
            raise ValueError(f"invalid Bitget candlestick {candle!r}")
        start = int(candle["start"])
        state_key = (instrument_key, interval)
        previous = self._latest.get(state_key)
        self._latest[state_key] = candle
        if previous is None or int(previous["start"]) >= start:
            return []
        return self._emit(instrument_key, interval, previous)

    def _emit(
        self,
        instrument_key: str,
        interval: str,
        candle: dict[str, Any],
    ) -> list[dict[str, Any]]:
        token = (instrument_key, interval, int(candle["start"]))
        if token in self._emitted:
            return []
        self._emitted.add(token)
        return [candle]


def _book_orders(
    payload: dict[str, Any],
    instrument: Instrument | None,
) -> tuple[list[BookOrder], list[BookOrder]]:
    raw_bids = _levels(payload.get("b"), "bids")
    raw_asks = _levels(payload.get("a"), "asks")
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


def _levels(rows: Any, name: str) -> list[tuple[str, str]]:
    if not rows:
        return []
    if not isinstance(rows, list):
        raise ValueError(f"Bitget order book {name} was not a list: {rows!r}")
    levels: list[tuple[str, str]] = []
    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) < 2:
            raise ValueError(f"invalid Bitget order book level {row!r}")
        levels.append((_decimal_text(row[0]), _decimal_text(row[1])))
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
        raise ValueError(f"invalid Bitget number {value!r}")
    return text


def _decimal_precision(text: str) -> int:
    if "." not in text:
        return 0
    return len(text.split(".", 1)[1])


def _millis_to_nanos(value: Any) -> int:
    if value is None:
        raise ValueError("Bitget market-data message has no timestamp")
    timestamp = int(value)
    if timestamp < 0:
        raise ValueError(f"invalid Bitget timestamp {value!r}")
    if timestamp < 1_000_000_000_000:
        return timestamp * 1_000_000_000
    return timestamp * 1_000_000
