"""Pure mappings from Longbridge response objects into Nautilus domain objects."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
from itertools import pairwise
from typing import Any
from uuid import NAMESPACE_URL
from uuid import uuid5

from nautilus_trader.adapters.longbridge.constants import LONGBRIDGE_REMARK_MAX_LENGTH
from nautilus_trader.adapters.longbridge.constants import LONGBRIDGE_REMARK_PREFIX
from nautilus_trader.adapters.longbridge.enums import parse_order_side
from nautilus_trader.adapters.longbridge.enums import parse_order_status
from nautilus_trader.adapters.longbridge.enums import parse_order_type
from nautilus_trader.adapters.longbridge.enums import parse_time_in_force
from nautilus_trader.adapters.longbridge.symbol import longbridge_instrument_id
from nautilus_trader.adapters.longbridge.symbol import parse_longbridge_symbol
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import BarAggregation
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import PriceType
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import AccountBalance
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


def _value(payload: Any, name: str, default: Any = None) -> Any:
    if isinstance(payload, dict):
        return payload.get(name, default)
    return getattr(payload, name, default)


def _decimal(payload: Any, name: str, default: str = "0") -> Decimal:
    value = _value(payload, name, default)
    return Decimal(str(default if value is None else value))


def datetime_to_ns(value: datetime | None, *, fallback: int) -> int:
    """
    Convert an SDK datetime to nanoseconds, or use a supplied fallback.

    Longbridge 4.5.0 converts its offset-aware Rust timestamp with Python's
    ``datetime.fromtimestamp(..., tz=None)``, so response objects contain a
    system-local naive datetime. Calling ``timestamp()`` is the inverse of that
    conversion and preserves the instant. Future aware datetimes use the same
    path without special handling.
    """
    if value is None:
        return fallback
    seconds = int(value.timestamp())
    return seconds * 1_000_000_000 + value.microsecond * 1_000


def longbridge_period_from_bar_type(bar_type: BarType) -> str:
    """Return an official SDK Period member name for a supported LAST bar."""
    if bar_type.spec.price_type != PriceType.LAST:
        raise ValueError(f"Longbridge only publishes LAST bars, was {bar_type.spec.price_type}")
    key = (bar_type.spec.aggregation, bar_type.spec.step)
    periods = {
        (BarAggregation.MINUTE, 1): "Min_1",
        (BarAggregation.MINUTE, 2): "Min_2",
        (BarAggregation.MINUTE, 3): "Min_3",
        (BarAggregation.MINUTE, 5): "Min_5",
        (BarAggregation.MINUTE, 10): "Min_10",
        (BarAggregation.MINUTE, 15): "Min_15",
        (BarAggregation.MINUTE, 20): "Min_20",
        (BarAggregation.MINUTE, 30): "Min_30",
        (BarAggregation.MINUTE, 45): "Min_45",
        (BarAggregation.HOUR, 1): "Min_60",
        (BarAggregation.HOUR, 2): "Min_120",
        (BarAggregation.HOUR, 3): "Min_180",
        (BarAggregation.HOUR, 4): "Min_240",
        (BarAggregation.DAY, 1): "Day",
        (BarAggregation.WEEK, 1): "Week",
        (BarAggregation.MONTH, 1): "Month",
        (BarAggregation.MONTH, 3): "Quarter",
        (BarAggregation.MONTH, 12): "Year",
    }
    try:
        return periods[key]
    except KeyError as exc:
        raise ValueError(f"Unsupported Longbridge bar type {bar_type}") from exc


def quote_tick_from_depth(
    symbol: str,
    depth: Any,
    *,
    instrument: Instrument,
    ts_init: int,
) -> QuoteTick:
    """Build a top-of-book quote from a Longbridge depth push."""
    if longbridge_instrument_id(symbol) != instrument.id:
        raise ValueError(f"Longbridge depth symbol {symbol} does not match {instrument.id}")
    bids = [
        row
        for row in (_value(depth, "bids", ()) or ())
        if _value(row, "price") is not None and int(_value(row, "volume", 0)) > 0
    ]
    asks = [
        row
        for row in (_value(depth, "asks", ()) or ())
        if _value(row, "price") is not None and int(_value(row, "volume", 0)) > 0
    ]
    if not bids or not asks:
        raise ValueError(f"Longbridge depth for {symbol} has no two-sided top of book")
    best_bid = max(bids, key=lambda row: _decimal(row, "price"))
    best_ask = min(asks, key=lambda row: _decimal(row, "price"))
    return QuoteTick(
        instrument_id=instrument.id,
        bid_price=instrument.make_price(_decimal(best_bid, "price")),
        ask_price=instrument.make_price(_decimal(best_ask, "price")),
        bid_size=instrument.make_qty(_decimal(best_bid, "volume")),
        ask_size=instrument.make_qty(_decimal(best_ask, "volume")),
        ts_event=ts_init,
        ts_init=ts_init,
    )


def _aggressor_side(value: Any) -> AggressorSide:
    name = str(value).rsplit(".", 1)[-1].lower()
    if name == "up":
        return AggressorSide.BUYER
    if name == "down":
        return AggressorSide.SELLER
    return AggressorSide.NO_AGGRESSOR


def trade_ticks_from_push(
    symbol: str,
    push: Any,
    *,
    instrument: Instrument,
    ts_init: int,
) -> list[TradeTick]:
    """Map a Longbridge public trade batch with deterministic synthetic IDs."""
    if longbridge_instrument_id(symbol) != instrument.id:
        raise ValueError(f"Longbridge trade symbol {symbol} does not match {instrument.id}")
    ticks: list[TradeTick] = []
    for index, trade in enumerate(_value(push, "trades", ()) or ()):
        ts_event = datetime_to_ns(_value(trade, "timestamp"), fallback=ts_init)
        identity = ":".join(
            [
                symbol.upper(),
                str(ts_event),
                str(_value(trade, "price")),
                str(_value(trade, "volume")),
                str(index),
            ],
        )
        trade_id = sha256(identity.encode()).hexdigest()[:32]
        ticks.append(
            TradeTick(
                instrument_id=instrument.id,
                price=instrument.make_price(_decimal(trade, "price")),
                size=instrument.make_qty(_decimal(trade, "volume")),
                aggressor_side=_aggressor_side(_value(trade, "direction")),
                trade_id=TradeId(f"LB-{trade_id}"),
                ts_event=ts_event,
                ts_init=ts_init,
            ),
        )
    return ticks


def bar_from_candlestick(
    bar_type: BarType,
    candlestick: Any,
    *,
    instrument: Instrument,
    ts_init: int,
) -> Bar:
    """Map one Longbridge candlestick into an external Nautilus bar."""
    return Bar(
        bar_type=bar_type,
        open=instrument.make_price(_decimal(candlestick, "open")),
        high=instrument.make_price(_decimal(candlestick, "high")),
        low=instrument.make_price(_decimal(candlestick, "low")),
        close=instrument.make_price(_decimal(candlestick, "close")),
        volume=instrument.make_qty(_decimal(candlestick, "volume")),
        ts_event=datetime_to_ns(_value(candlestick, "timestamp"), fallback=ts_init),
        ts_init=ts_init,
    )


@dataclass(frozen=True)
class PriceTier:
    """Inclusive Longbridge price range and its valid minimum increment."""

    start: Decimal
    end: Decimal
    increment: Decimal

    def __post_init__(self) -> None:
        if self.start < 0 or self.end < self.start or self.increment <= 0:
            raise ValueError(f"invalid Longbridge price tier {self}")


def price_tiers_from_grid_info(grid_info: Any) -> tuple[PriceTier, ...]:
    """Parse the official grid endpoint's ``bid_sizes`` price tiers."""
    rows = _value(grid_info, "bid_sizes", ()) or ()
    tiers = tuple(
        sorted(
            (
                PriceTier(
                    start=_decimal(row, "str_proceed"),
                    end=_decimal(row, "end_proceed"),
                    increment=_decimal(row, "bid_size"),
                )
                for row in rows
            ),
            key=lambda tier: tier.start,
        ),
    )
    for previous, current in pairwise(tiers):
        if current.start > previous.end:
            raise ValueError(
                f"gap in Longbridge price tiers between {previous.end} and {current.start}",
            )
    return tiers


def price_increment_for(price: Decimal | str, tiers: tuple[PriceTier, ...]) -> Decimal:
    """Return the price increment for a value, preferring the lower tier at boundaries."""
    value = Decimal(str(price))
    for tier in tiers:
        if tier.start <= value <= tier.end:
            return tier.increment
    raise ValueError(f"price {value} is outside Longbridge price tiers")


def validate_limit_price(price: Decimal | str, tiers: tuple[PriceTier, ...]) -> None:
    """Raise when a limit price is not aligned with its Longbridge price tier."""
    value = Decimal(str(price))
    increment = price_increment_for(value, tiers)
    if value % increment != 0:
        raise ValueError(
            f"price {value} is not aligned to Longbridge increment {increment}",
        )


def instrument_from_static_info(
    static_info: Any,
    *,
    grid_info: Any | None,
    ts_init: int,
) -> Equity:
    """Build a HK/US equity instrument from static and optional grid information."""
    native = str(_value(static_info, "symbol", "")).upper()
    _code, market = parse_longbridge_symbol(native)
    currency = Currency.from_str(str(_value(static_info, "currency", "")).upper())
    lot_size = int(_value(static_info, "lot_size", 0))
    if lot_size <= 0:
        raise ValueError(f"invalid Longbridge lot size {lot_size} for {native}")

    tiers = price_tiers_from_grid_info(grid_info) if grid_info is not None else ()
    if market == "HK" and not tiers:
        raise ValueError(f"Longbridge HK instrument {native} requires price tiers")
    minimum_increment = min((tier.increment for tier in tiers), default=Decimal("0.01"))
    price_increment = Price.from_str(str(minimum_increment))
    info = {
        "symbol": native,
        "exchange": str(_value(static_info, "exchange", "")),
        "currency": currency.code,
        "lot_size": lot_size,
        "name_cn": str(_value(static_info, "name_cn", "")),
        "name_en": str(_value(static_info, "name_en", "")),
        "name_hk": str(_value(static_info, "name_hk", "")),
        "price_tiers": [
            {"start": str(tier.start), "end": str(tier.end), "increment": str(tier.increment)}
            for tier in tiers
        ],
    }
    instrument_id = longbridge_instrument_id(native)
    return Equity(
        instrument_id=instrument_id,
        raw_symbol=instrument_id.symbol,
        currency=currency,
        price_precision=price_increment.precision,
        price_increment=price_increment,
        lot_size=Quantity.from_int(lot_size),
        min_quantity=Quantity.from_int(lot_size),
        ts_event=ts_init,
        ts_init=ts_init,
        info=info,
    )


def account_balances_from_response(response: Any) -> list[AccountBalance]:
    """Map every Longbridge cash currency without cross-currency aggregation."""
    balances: list[AccountBalance] = []
    for cash in _value(response, "cash_infos", ()) or ():
        currency = Currency.from_str(str(_value(cash, "currency", "")).upper())
        free = _decimal(cash, "available_cash")
        frozen = _decimal(cash, "frozen_cash")
        settling = _decimal(cash, "settling_cash")
        if min(free, frozen, settling) < 0:
            raise ValueError(f"negative Longbridge cash balance for {currency.code}")
        locked = frozen + settling
        balances.append(
            AccountBalance(
                total=Money(free + locked, currency),
                locked=Money(locked, currency),
                free=Money(free, currency),
            ),
        )
    if not balances:
        raise ValueError("Longbridge account response contains no cash currencies")
    return balances


def validate_single_position_channel(response: Any) -> tuple[str, list[Any]]:
    """Return one position channel and reject unproven cross-channel aggregation."""
    channels = [
        channel
        for channel in (_value(response, "channels", ()) or ())
        if _value(channel, "positions", ())
    ]
    if len(channels) > 1:
        names = ", ".join(
            str(_value(channel, "account_channel", "unknown")) for channel in channels
        )
        raise ValueError(f"multiple Longbridge position channels are not supported: {names}")
    if not channels:
        return "", []
    channel = channels[0]
    return str(_value(channel, "account_channel", "")), list(_value(channel, "positions", ()))


def position_reports_from_response(
    response: Any,
    *,
    account_id: AccountId,
    instruments: dict[str, Instrument],
    ts_init: int,
) -> list[PositionStatusReport]:
    """Map one Longbridge position channel into net Nautilus position reports."""
    _channel, positions = validate_single_position_channel(response)
    reports: list[PositionStatusReport] = []
    for position in positions:
        native = str(_value(position, "symbol", "")).upper()
        instrument = instruments.get(native)
        if instrument is None:
            raise ValueError(f"unknown Longbridge position instrument {native}")
        quantity = _decimal(position, "quantity")
        if quantity > 0:
            side = PositionSide.LONG
        elif quantity < 0:
            side = PositionSide.SHORT
        else:
            side = PositionSide.FLAT
        avg_px = _decimal(position, "cost_price")
        reports.append(
            PositionStatusReport(
                account_id=account_id,
                instrument_id=instrument.id,
                position_side=side,
                quantity=instrument.make_qty(abs(quantity)),
                report_id=UUID4(),
                ts_last=ts_init,
                ts_init=ts_init,
                avg_px_open=avg_px or None,
            ),
        )
    return reports


def client_request_id(client_order_id: ClientOrderId) -> str:
    """Return a deterministic UUID accepted by Longbridge idempotent submission."""
    return str(uuid5(NAMESPACE_URL, f"algorover:longbridge:{client_order_id.value}"))


def client_order_remark(client_order_id: ClientOrderId) -> str:
    """Encode a recoverable Nautilus client order ID in Longbridge ``remark``."""
    remark = f"{LONGBRIDGE_REMARK_PREFIX}{client_order_id.value}"
    if len(remark) > LONGBRIDGE_REMARK_MAX_LENGTH:
        raise ValueError("Longbridge client order remark exceeds 255 characters")
    return remark


def client_order_id_from_remark(remark: str | None) -> ClientOrderId | None:
    """Recover an AlgoRover-owned order ID, leaving manual orders external."""
    if not remark or not remark.startswith(LONGBRIDGE_REMARK_PREFIX):
        return None
    value = remark[len(LONGBRIDGE_REMARK_PREFIX) :]
    return ClientOrderId(value) if value else None


def order_status_report_from_order(
    order: Any,
    *,
    account_id: AccountId,
    instrument: Instrument,
    ts_init: int,
) -> OrderStatusReport:
    """Map a Longbridge order snapshot into a reconciliation report."""
    native = str(_value(order, "symbol", "")).upper()
    if longbridge_instrument_id(native) != instrument.id:
        raise ValueError(f"Longbridge order symbol {native} does not match {instrument.id}")
    submitted_at = _value(order, "submitted_at")
    updated_at = _value(order, "updated_at")
    price = _value(order, "price")
    order_status = parse_order_status(_value(order, "status"))
    message = str(_value(order, "msg", ""))
    return OrderStatusReport(
        account_id=account_id,
        instrument_id=instrument.id,
        venue_order_id=VenueOrderId(str(_value(order, "order_id"))),
        order_side=parse_order_side(_value(order, "side")),
        order_type=parse_order_type(_value(order, "order_type")),
        time_in_force=parse_time_in_force(_value(order, "time_in_force")),
        order_status=order_status,
        quantity=instrument.make_qty(_decimal(order, "quantity")),
        filled_qty=instrument.make_qty(_decimal(order, "executed_quantity")),
        report_id=UUID4(),
        ts_accepted=datetime_to_ns(submitted_at, fallback=ts_init),
        ts_last=datetime_to_ns(updated_at or submitted_at, fallback=ts_init),
        ts_init=ts_init,
        client_order_id=client_order_id_from_remark(_value(order, "remark")),
        price=instrument.make_price(price) if price is not None else None,
        avg_px=(
            _decimal(order, "executed_price")
            if _value(order, "executed_price") is not None
            else None
        ),
        cancel_reason=(
            message or None
            if order_status in {OrderStatus.REJECTED, OrderStatus.CANCELED, OrderStatus.EXPIRED}
            else None
        ),
    )


def fill_report_from_execution(
    execution: Any,
    *,
    account_id: AccountId,
    instrument: Instrument,
    order_side: Any,
    currency: Currency,
    ts_init: int,
    client_order_id: ClientOrderId | None = None,
    quantity: Decimal | None = None,
) -> FillReport:
    """Map a Longbridge execution, optionally using a deduplicated partial quantity."""
    native = str(_value(execution, "symbol", "")).upper()
    if longbridge_instrument_id(native) != instrument.id:
        raise ValueError(f"Longbridge execution symbol {native} does not match {instrument.id}")
    last_qty = quantity if quantity is not None else _decimal(execution, "quantity")
    return FillReport(
        account_id=account_id,
        instrument_id=instrument.id,
        venue_order_id=VenueOrderId(str(_value(execution, "order_id"))),
        trade_id=TradeId(str(_value(execution, "trade_id"))),
        order_side=parse_order_side(order_side),
        last_qty=instrument.make_qty(last_qty),
        last_px=instrument.make_price(_decimal(execution, "price")),
        commission=Money(Decimal(0), currency),
        liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
        report_id=UUID4(),
        ts_event=datetime_to_ns(_value(execution, "trade_done_at"), fallback=ts_init),
        ts_init=ts_init,
        client_order_id=client_order_id,
    )


class FillDeduplicator:
    """Track cumulative quantity and venue trade IDs across push and history sources."""

    def __init__(self) -> None:
        self._accounted: dict[str, Decimal] = {}
        self._history_seen: dict[str, Decimal] = {}
        self._trade_ids: set[str] = set()

    def push_delta(
        self,
        order_id: str,
        cumulative_quantity: Decimal | str,
        last_quantity: Decimal | str | None = None,
    ) -> tuple[TradeId, Decimal] | None:
        """Return a priced push delta, deferring gaps to execution history."""
        cumulative = Decimal(str(cumulative_quantity))
        previous = self._accounted.get(order_id, Decimal(0))
        if cumulative <= previous:
            return None
        delta = cumulative - previous
        if last_quantity is not None and delta != Decimal(str(last_quantity)):
            return None
        self._accounted[order_id] = cumulative
        return TradeId(f"PUSH-{order_id}-{cumulative}"), delta

    def historical_delta(
        self,
        order_id: str,
        trade_id: str,
        quantity: Decimal | str,
    ) -> Decimal | None:
        """Deduplicate ordered execution history against prior pushes and trade IDs."""
        if trade_id in self._trade_ids:
            return None
        self._trade_ids.add(trade_id)
        history_total = self._history_seen.get(order_id, Decimal(0)) + Decimal(str(quantity))
        self._history_seen[order_id] = history_total
        accounted = self._accounted.get(order_id, Decimal(0))
        if history_total <= accounted:
            return None
        delta = history_total - accounted
        self._accounted[order_id] = history_total
        return delta
