"""Alpaca live execution client: market/limit orders and account snapshots."""

from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
import hashlib
import re
from typing import Any

from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca.constants import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.http import AlpacaHttpClient
from nautilus_trader.adapters.alpaca.http import AlpacaHttpError
from nautilus_trader.adapters.alpaca.orders import EQUITY_ORDER_TYPES
from nautilus_trader.adapters.alpaca.orders import apply_order_prices
from nautilus_trader.adapters.alpaca.orders import attach_bracket
from nautilus_trader.adapters.alpaca.orders import bracket_legs
from nautilus_trader.adapters.alpaca.orders import order_rejection
from nautilus_trader.adapters.alpaca.orders import replace_body
from nautilus_trader.adapters.alpaca.providers import AlpacaInstrumentProvider
from nautilus_trader.adapters.alpaca.symbol import alpaca_instrument_id
from nautilus_trader.adapters.alpaca.symbol import is_crypto_symbol
from nautilus_trader.adapters.alpaca.symbol import listing_from_alpaca_payload
from nautilus_trader.adapters.alpaca.symbol import parse_alpaca_instrument_id
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import AccountBalance
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


_ORDER_TYPES = EQUITY_ORDER_TYPES
_REPORT_ORDER_TYPES = {name: order_type for order_type, name in EQUITY_ORDER_TYPES.items()}

# Alpaca stores at most 48 characters of the client order id (the value this adapter sends).
_CLIENT_ORDER_ID_MAX = 48
_SUBMIT_UNKNOWN = object()


def submit_exception_is_definite_reject(exc: BaseException) -> bool:
    """A 4xx from the place call means Alpaca refused the order.

    Timeouts, connection failures and 5xx do not. 408/409/425/429 also do not:
    the order may already exist and must be read back by client order id.
    """
    if not isinstance(exc, AlpacaHttpError):
        return False
    match = re.search(r"failed: (\d{3})\b", str(exc))
    if match is None:
        return False
    code = int(match.group(1))
    return 400 <= code < 500 and code not in {408, 409, 425, 429}


def order_status_query_params(command: Any) -> dict[str, Any]:
    """Map a Nautilus status query onto Alpaca's order list.

    ``open_only=False`` is the startup reconciliation query. It must request
    ``status=all`` so filled and canceled orders are not dropped. ``open_only``
    stays on the open book only.
    """
    params: dict[str, Any] = {
        "status": "open" if getattr(command, "open_only", False) else "all",
        "limit": 500,
        "direction": "desc",
    }
    start = _order_query_time(getattr(command, "start", None))
    end = _order_query_time(getattr(command, "end", None))
    if start is not None:
        params["after"] = start
    if end is not None:
        params["until"] = end
    instrument_id = getattr(command, "instrument_id", None)
    if instrument_id is not None:
        native, _listing = parse_alpaca_instrument_id(instrument_id)
        params["symbols"] = native
    return params


def _order_query_time(value: Any) -> str | None:
    if value is None:
        return None
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def venue_time_ns(value: Any) -> int | None:
    """UNIX nanoseconds of an Alpaca order timestamp such as ``filled_at``; None when absent or unreadable."""
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return (parsed - _EPOCH) // timedelta(microseconds=1) * 1_000


def _later_fill_trade_id(venue_order_id: str, filled: Decimal) -> str:
    """Trade id of a fill after an order's first: the same for the same order and cumulative quantity.

    The first fill keeps the order id. Alpaca order ids are UUIDs, so a suffix would pass the
    36-character limit; this is not a UUID, so it is never taken for a fill reconciliation inferred.
    """
    return hashlib.sha256(f"{venue_order_id}:{filled}".encode()).hexdigest()[:32]


# Statuses of an order that can no longer fill and did not fill in full.
_CANCELED_STATUSES = frozenset({"canceled", "cancelled", "expired", "done_for_day"})
# Seconds to wait before each read of an order whose cancel Alpaca accepted. While it still reads
# open the order stays pending cancel, and the engine's open-order check applies its final state.
_CANCEL_CONFIRM_DELAYS = (0.0, 0.25, 0.75)

_ORDER_STATUS: dict[str, OrderStatus] = {
    "new": OrderStatus.ACCEPTED,
    "accepted": OrderStatus.ACCEPTED,
    "pending_new": OrderStatus.SUBMITTED,
    "accepted_for_bidding": OrderStatus.ACCEPTED,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "done_for_day": OrderStatus.CANCELED,
    "canceled": OrderStatus.CANCELED,
    "cancelled": OrderStatus.CANCELED,
    "expired": OrderStatus.EXPIRED,
    "replaced": OrderStatus.ACCEPTED,
    "pending_cancel": OrderStatus.PENDING_CANCEL,
    "pending_replace": OrderStatus.PENDING_UPDATE,
    "stopped": OrderStatus.TRIGGERED,
    "rejected": OrderStatus.REJECTED,
    "suspended": OrderStatus.ACCEPTED,
    "calculated": OrderStatus.ACCEPTED,
}


class AlpacaExecutionClient(LiveExecutionClient):
    """Alpaca execution: REST orders plus periodic account/position snapshots."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: AlpacaHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: AlpacaInstrumentProvider,
        config: AlpacaExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or ALPACA_VENUE.value),
            venue=ALPACA_VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=USD,
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        self._http = client
        self._config = config
        self._snapshot_task: asyncio.Task | None = None
        # Orders whose cancel is being confirmed. A second confirmation would start from the same
        # cached fills and report a fill the first already sent.
        self._confirming_cancels: set[ClientOrderId] = set()
        self._set_account_id(AccountId(f"{name or ALPACA_VENUE.value}-master"))

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        await self._update_account_state()
        self._snapshot_task = self.create_task(self._snapshot_loop())

    async def _disconnect(self) -> None:
        if self._snapshot_task is not None:
            self._snapshot_task.cancel()
            self._snapshot_task = None

    async def _snapshot_loop(self) -> None:
        while True:
            await asyncio.sleep(30.0)
            try:
                await self._update_account_state()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log.warning(f"Alpaca account snapshot failed: {exc}")

    async def _update_account_state(self) -> None:
        account = await self._http.request("get", "/v2/account")
        cash = Decimal(str(account.get("cash") or "0"))
        equity = Decimal(str(account.get("equity") or cash))
        locked = max(equity - cash, Decimal("0"))
        self.generate_account_state(
            balances=[
                AccountBalance(
                    total=Money(equity, USD),
                    locked=Money(locked, USD),
                    free=Money(cash, USD),
                ),
            ],
            margins=[],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )

    def _find_instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        return self._cache.instrument(instrument_id) or self._instrument_provider.find(instrument_id)

    def _instrument_id_from_row(self, row: dict[str, Any]) -> InstrumentId:
        native = str(row["symbol"])
        listing = listing_from_alpaca_payload(row, native)
        candidate = alpaca_instrument_id(native, listing)
        if self._find_instrument(candidate) is not None:
            return candidate
        for instrument in self._instrument_provider.list_all():
            try:
                inst_native, _listing = parse_alpaca_instrument_id(instrument.id)
            except ValueError:
                continue
            if inst_native == native:
                return instrument.id
        return candidate

    def _validate_order(self, order: Order) -> str | None:
        try:
            native, _listing = parse_alpaca_instrument_id(order.instrument_id)
        except ValueError as exc:
            return str(exc)
        rejection = order_rejection(order, crypto=is_crypto_symbol(native))
        if rejection is not None:
            return rejection
        if is_crypto_symbol(native):
            if order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC}:
                return "CRYPTO_TIME_IN_FORCE_MUST_BE_GTC_OR_IOC"
            if order.side == OrderSide.SELL:
                open_positions = self._cache.positions_open(instrument_id=order.instrument_id)
                qty = (
                    open_positions[0].quantity.as_decimal()
                    if open_positions
                    else Decimal("0")
                )
                if qty <= 0:
                    return "CRYPTO_SHORT_NOT_SUPPORTED"
        elif order.time_in_force not in {TimeInForce.DAY, TimeInForce.GTC, TimeInForce.IOC}:
            return "EQUITY_TIME_IN_FORCE_MUST_BE_DAY_GTC_OR_IOC"
        return None

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        reason = self._validate_order(order)
        if reason is not None:
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )
            return

        native, _listing = parse_alpaca_instrument_id(order.instrument_id)
        time_in_force = {
            TimeInForce.DAY: "day",
            TimeInForce.GTC: "gtc",
            TimeInForce.IOC: "ioc",
        }[order.time_in_force]
        body: dict[str, Any] = {
            "symbol": native,
            "qty": str(order.quantity),
            "side": "buy" if order.side == OrderSide.BUY else "sell",
            "type": _ORDER_TYPES[order.order_type],
            "time_in_force": time_in_force,
            "client_order_id": order.client_order_id.value[:_CLIENT_ORDER_ID_MAX],
        }
        if order.is_reduce_only:
            # Equity has no reduce_only flag. buy_to_close / sell_to_close is rejected
            # when there is no position to close ("position intent mismatch").
            body["position_intent"] = "buy_to_close" if order.side == OrderSide.BUY else "sell_to_close"
        try:
            apply_order_prices(body, order, self._tick_size(order))
        except RuntimeError as exc:
            self.generate_order_denied(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if (
            not is_crypto_symbol(native)
            and not self._config.use_regular_trading_hours
            and order.order_type in {OrderType.MARKET, OrderType.LIMIT}
        ):
            body["extended_hours"] = True
        bracket = (getattr(command, "params", None) or {}).get("alpaca_bracket")
        if bracket is not None:
            attach_bracket(body, bracket[0], bracket[1])

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        try:
            payload = await self._http.request("post", "/v2/orders", body)
        except Exception as exc:
            payload = await self._payload_after_submit_error(order, exc)
            if payload is None:
                self._reject_submitted(order, bracket, str(exc))
                return
            if payload is _SUBMIT_UNKNOWN:
                self._log.error(
                    f"Alpaca order {order.client_order_id} remains submitted: "
                    f"the place result is unknown ({exc})",
                )
                return
        await self._accept_submitted(order, payload, bracket)

    async def _payload_after_submit_error(self, order: Order, exc: Exception) -> Any:
        if submit_exception_is_definite_reject(exc):
            return None
        self._log.warning(f"Alpaca submit result unknown for {order.client_order_id}: {exc}")
        return await self._recover_submitted_order(order)

    async def _recover_submitted_order(self, order: Order) -> Any:
        """Read the client order id. Do not place the order again."""
        try:
            payload = await self._http.request(
                "get",
                "/v2/orders:by_client_order_id",
                {"client_order_id": order.client_order_id.value[:_CLIENT_ORDER_ID_MAX]},
            )
        except AlpacaHttpError as exc:
            if "failed: 404" in str(exc):
                return None
            self._log.error(f"Alpaca order {order.client_order_id} remains unresolved: {exc}")
            return _SUBMIT_UNKNOWN
        except Exception as exc:
            self._log.error(f"Alpaca order {order.client_order_id} remains unresolved: {exc}")
            return _SUBMIT_UNKNOWN
        if not isinstance(payload, dict) or not payload.get("id"):
            return _SUBMIT_UNKNOWN
        return payload

    def _reject_submitted(self, order: Order, bracket: Any, reason: str) -> None:
        self.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )
        for leg in bracket or ():
            self.generate_order_denied(
                strategy_id=leg.strategy_id,
                instrument_id=leg.instrument_id,
                client_order_id=leg.client_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )

    async def _accept_submitted(self, order: Order, payload: dict[str, Any], bracket: Any) -> None:
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId(str(payload["id"])),
            ts_event=self._clock.timestamp_ns(),
        )
        if bracket is not None:
            self._accept_bracket_legs(bracket, payload.get("legs") or [])
        await self._maybe_fill(order, payload)

    def _accept_bracket_legs(self, bracket: tuple[Order, Order], legs: list[Any]) -> None:
        by_type = {str(leg.get("type")): leg for leg in legs if isinstance(leg, dict)}
        take_profit, stop = bracket
        pairs = (
            (take_profit, by_type.get("limit")),
            (stop, by_type.get("stop_limit") or by_type.get("stop")),
        )
        for order, leg in pairs:
            self.generate_order_submitted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                ts_event=self._clock.timestamp_ns(),
            )
            leg_id = None if leg is None else leg.get("id")
            if not leg_id:
                self.generate_order_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason="Alpaca bracket response has no leg id",
                    ts_event=self._clock.timestamp_ns(),
                )
                continue
            self.generate_order_accepted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=VenueOrderId(str(leg_id)),
                ts_event=self._clock.timestamp_ns(),
            )

    def _tick_size(self, order: Order) -> Decimal | None:
        instrument = self._find_instrument(order.instrument_id)
        increment = getattr(instrument, "price_increment", None) if instrument is not None else None
        if increment is None:
            return None
        return Decimal(str(increment))

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        orders = list(command.order_list.orders)
        bracket = bracket_legs(orders)
        if bracket is None:
            for order in orders:
                await self._submit_order(SubmitOrder(
                    trader_id=command.trader_id,
                    strategy_id=command.strategy_id,
                    order=order,
                    command_id=command.id,
                    ts_init=command.ts_init,
                    params=command.params,
                ))
            return
        entry, take_profit, stop = bracket
        native, _listing = parse_alpaca_instrument_id(entry.instrument_id)
        if is_crypto_symbol(native):
            for order in orders:
                await self._submit_order(SubmitOrder(
                    trader_id=command.trader_id,
                    strategy_id=command.strategy_id,
                    order=order,
                    command_id=command.id,
                    ts_init=command.ts_init,
                    params=command.params,
                ))
            return
        for order in (entry, take_profit, stop):
            reason = self._validate_order(order) if order is entry else order_rejection(order, crypto=False)
            if reason is not None:
                self.generate_order_denied(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    reason=reason,
                    ts_event=self._clock.timestamp_ns(),
                )
                return
        # The entry request carries the two exit legs. Alpaca queues them until the entry fills.
        await self._submit_order(SubmitOrder(
            trader_id=command.trader_id,
            strategy_id=command.strategy_id,
            order=entry,
            command_id=command.id,
            ts_init=command.ts_init,
            params={"alpaca_bracket": (take_profit, stop), **dict(command.params or {})},
        ))

    async def _modify_order(self, command: ModifyOrder) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or (order.venue_order_id if order is not None else None)
        if order is None or venue_order_id is None:
            self._log.error(f"Cannot modify {command.client_order_id}: order is not in the cache")
            return
        body = replace_body(order, command)
        if not body:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                reason="Alpaca replace has no price, stop, or quantity to change",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        try:
            payload = await self._http.request("patch", f"/v2/orders/{venue_order_id.value}", body)
        except Exception as exc:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        replaced_id = VenueOrderId(str(payload.get("id") or venue_order_id.value)) if isinstance(payload, dict) else venue_order_id
        self.generate_order_updated(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=replaced_id,
            quantity=command.quantity or order.quantity,
            price=command.price if command.price is not None else (order.price if order.has_price else None),
            trigger_price=(
                command.trigger_price
                if command.trigger_price is not None
                else (order.trigger_price if order.has_trigger_price else None)
            ),
            ts_event=self._clock.timestamp_ns(),
        )

    async def _maybe_fill(self, order: Order, payload: dict[str, Any]) -> None:
        if str(payload.get("status", "")).lower() != "filled":
            return
        filled = self._report_venue_fills(order, payload, (Decimal(0), Decimal(0)))
        if filled[0] > 0:
            await self._update_account_state()

    def _report_venue_fills(
        self,
        order: Order,
        payload: dict[str, Any],
        reported: tuple[Decimal, Decimal],
    ) -> tuple[Decimal, Decimal]:
        """Report what ``payload`` shows filled beyond ``reported`` (quantity, cost) as one fill.

        Alpaca's order carries only the cumulative ``filled_qty`` and ``filled_avg_price``. The
        caller passes what it already reported: a fill sent here reaches the order only once the
        engine processes it, so the cached order cannot be read back for that. Returns the new total.
        """
        quantity, cost = reported
        filled = Decimal(str(payload.get("filled_qty") or "0"))
        last_qty = filled - quantity
        instrument = self._find_instrument(order.instrument_id)
        if last_qty <= 0 or instrument is None:
            return reported
        avg_px = Decimal(str(payload.get("filled_avg_price") or payload.get("limit_price") or "0"))
        last_px = (avg_px * filled - cost) / last_qty if quantity > 0 else avg_px
        if last_px <= 0:
            last_px = avg_px
        venue_id = str(payload["id"])
        self.generate_order_filled(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId(venue_id),
            venue_position_id=None,
            trade_id=TradeId(venue_id if quantity == 0 else _later_fill_trade_id(venue_id, filled)),
            order_side=order.side,
            order_type=order.order_type,
            last_qty=instrument.make_qty(last_qty),
            last_px=instrument.make_price(last_px),
            quote_currency=USD,
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.TAKER,
            ts_event=self._clock.timestamp_ns(),
        )
        return filled, avg_px * filled

    async def _read_order(self, venue_order_id: VenueOrderId) -> dict[str, Any] | None:
        try:
            payload = await self._http.request("get", f"/v2/orders/{venue_order_id.value}")
        except Exception as exc:
            self._log.warning(f"Cannot read Alpaca order {venue_order_id}: {exc}")
            return None
        return payload if isinstance(payload, dict) else None

    async def _cancel_order(self, command: CancelOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is not None and order.is_closed:
            # A cancel sent while the order's last fill or cancel was still on its way: it has ended.
            return
        venue_order_id = command.venue_order_id or (order.venue_order_id if order is not None else None)
        if venue_order_id is None:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=VenueOrderId("NONE"),
                reason="VENUE_ORDER_ID_NONE",
                ts_event=self._clock.timestamp_ns(),
            )
            return
        reported = (
            (order.filled_qty.as_decimal(), Decimal(str(order.avg_px or 0)) * order.filled_qty.as_decimal())
            if order is not None
            else (Decimal(0), Decimal(0))
        )
        try:
            await self._http.request("delete", f"/v2/orders/{venue_order_id.value}")
        except Exception as exc:
            # Alpaca refuses (422) to cancel an order that already filled: report that fill now
            # instead of leaving it to the next open-order check.
            payload = await self._read_order(venue_order_id) if order is not None else None
            if payload is not None and self._settle_cancel(command, venue_order_id, order, payload, reported)[0]:
                return
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        if order is None:
            self._report_canceled(command, venue_order_id)
            return
        if order.client_order_id in self._confirming_cancels:
            return  # the confirmation already running reports the outcome
        self._confirming_cancels.add(order.client_order_id)
        try:
            await self._confirm_cancel(command, venue_order_id, order, reported)
        finally:
            self._confirming_cancels.discard(order.client_order_id)

    async def _confirm_cancel(
        self,
        command: CancelOrder,
        venue_order_id: VenueOrderId,
        order: Order,
        reported: tuple[Decimal, Decimal],
    ) -> None:
        # A 204 means Alpaca took the cancel request, not that the order is canceled. It can still
        # fill until then, and a canceled order keeps what filled. Reporting canceled at once lost
        # that fill until a later check reopened the order, after the strategy had already handled
        # the cancel (EP-385). Report the fills first, and canceled once Alpaca shows it.
        for delay in _CANCEL_CONFIRM_DELAYS:
            if delay:
                await asyncio.sleep(delay)
            payload = await self._read_order(venue_order_id)
            if payload is None:
                continue
            settled, reported = self._settle_cancel(command, venue_order_id, order, payload, reported)
            if settled:
                return
        self._log.warning(
            f"Alpaca accepted the cancel of {order.client_order_id!r} but still shows it open; "
            "it stays pending cancel until the open-order check reads its final state",
        )

    def _settle_cancel(
        self,
        command: CancelOrder,
        venue_order_id: VenueOrderId,
        order: Order,
        payload: dict[str, Any],
        reported: tuple[Decimal, Decimal],
    ) -> tuple[bool, tuple[Decimal, Decimal]]:
        """Report the fills ``payload`` shows, then canceled if Alpaca ended the order. True once it has ended."""
        reported = self._report_venue_fills(order, payload, reported)
        status = str(payload.get("status", "")).lower()
        if status in _CANCELED_STATUSES:
            self._report_canceled(command, venue_order_id)
            return True, reported
        return status == "filled", reported

    def _report_canceled(self, command: CancelOrder, venue_order_id: VenueOrderId) -> None:
        self.generate_order_canceled(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        open_orders = self._cache.orders_open(
            venue=self.venue,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=command.order_side,
        )
        for order in open_orders:
            await self._cancel_order(
                CancelOrder(
                    trader_id=command.trader_id,
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=order.venue_order_id,
                    command_id=command.id,
                    ts_init=command.ts_init,
                ),
            )

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        try:
            if command.venue_order_id is not None:
                payload = await self._http.request("get", f"/v2/orders/{command.venue_order_id.value}")
            elif command.client_order_id is not None:
                payload = await self._http.request(
                    "get",
                    "/v2/orders:by_client_order_id",
                    {"client_order_id": command.client_order_id.value[:_CLIENT_ORDER_ID_MAX]},
                )
            else:
                return None
        except AlpacaHttpError as exc:
            if "failed: 404" in str(exc):
                return None
            raise
        if not isinstance(payload, dict):
            return None
        return self._parse_order_status_report(payload)

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        payload = await self._http.request("get", "/v2/orders", order_status_query_params(command))
        reports = []
        for row in payload or []:
            report = self._parse_order_status_report(row)
            if report is not None:
                if command.instrument_id is None or report.instrument_id == command.instrument_id:
                    reports.append(report)
        return reports

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        return []

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        payload = await self._http.request("get", "/v2/positions")
        reports: list[PositionStatusReport] = []
        for row in payload or []:
            instrument_id = self._instrument_id_from_row(row)
            if command.instrument_id is not None and instrument_id != command.instrument_id:
                continue
            instrument = self._find_instrument(instrument_id)
            if instrument is None:
                try:
                    await self._instrument_provider.load_async(instrument_id)
                except Exception:
                    continue
                instrument = self._find_instrument(instrument_id)
            if instrument is None:
                continue
            qty = Decimal(str(row.get("qty") or "0"))
            side = PositionSide.LONG if qty > 0 else PositionSide.SHORT if qty < 0 else PositionSide.FLAT
            reports.append(
                PositionStatusReport(
                    account_id=self.account_id,
                    instrument_id=instrument_id,
                    position_side=side,
                    quantity=instrument.make_qty(abs(qty)),
                    report_id=UUID4(),
                    ts_last=self._clock.timestamp_ns(),
                    ts_init=self._clock.timestamp_ns(),
                    avg_px_open=Decimal(str(row.get("avg_entry_price") or "0")) or None,
                ),
            )
        return reports

    def _parse_order_status_report(self, row: dict[str, Any]) -> OrderStatusReport | None:
        native = str(row.get("symbol") or "")
        if not native:
            return None
        instrument_id = self._instrument_id_from_row({**row, "symbol": native})
        instrument = self._find_instrument(instrument_id)
        if instrument is None:
            return None
        status = _ORDER_STATUS.get(str(row.get("status", "")).lower())
        if status is None:
            return None
        side = OrderSide.BUY if str(row.get("side")).lower() == "buy" else OrderSide.SELL
        order_type = _REPORT_ORDER_TYPES.get(str(row.get("type")).lower(), OrderType.MARKET)
        tif = {
            "day": TimeInForce.DAY,
            "gtc": TimeInForce.GTC,
            "ioc": TimeInForce.IOC,
        }.get(str(row.get("time_in_force", "")).lower(), TimeInForce.GTC)
        client_oid = row.get("client_order_id")
        # Alpaca returns no fill reports, so reconciliation infers a filled order's fill at ts_last,
        # and the position it opens takes that time. The read time made a rebuilt node show every
        # restored position as opened at the rebuild (EP-416); use the venue's own times.
        now = self._clock.timestamp_ns()
        ts_accepted = venue_time_ns(row.get("submitted_at") or row.get("created_at")) or now
        filled = Decimal(str(row.get("filled_qty") or "0")) > 0
        ts_last = (venue_time_ns(row.get("filled_at")) if filled else None) or venue_time_ns(row.get("updated_at")) or now
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument_id,
            venue_order_id=VenueOrderId(str(row["id"])),
            order_side=side,
            order_type=order_type,
            time_in_force=tif,
            order_status=status,
            quantity=instrument.make_qty(row.get("qty") or 0),
            filled_qty=instrument.make_qty(row.get("filled_qty") or 0),
            report_id=UUID4(),
            ts_accepted=ts_accepted,
            ts_last=max(ts_last, ts_accepted),
            ts_init=now,
            client_order_id=ClientOrderId(str(client_oid)) if client_oid else None,
            price=instrument.make_price(row["limit_price"]) if row.get("limit_price") else None,
            avg_px=Decimal(str(row["filled_avg_price"])) if row.get("filled_avg_price") else None,
        )
