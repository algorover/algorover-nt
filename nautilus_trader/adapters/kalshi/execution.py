"""Kalshi perpetual execution client."""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_CEILING
from decimal import ROUND_FLOOR
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.kalshi.config import KalshiExecClientConfig
from nautilus_trader.adapters.kalshi.constants import KALSHI_PRICE_TICK
from nautilus_trader.adapters.kalshi.constants import KALSHI_VENUE
from nautilus_trader.adapters.kalshi.http import KalshiHttpClient
from nautilus_trader.adapters.kalshi.http import KalshiNotFoundError
from nautilus_trader.adapters.kalshi.http import KalshiRequestError
from nautilus_trader.adapters.kalshi.http import KalshiSigner
from nautilus_trader.adapters.kalshi.http import KalshiTransportError
from nautilus_trader.adapters.kalshi.parsing import best_bid_ask
from nautilus_trader.adapters.kalshi.parsing import coin_price
from nautilus_trader.adapters.kalshi.parsing import timestamp_ns
from nautilus_trader.adapters.kalshi.parsing import venue_price
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.adapters.kalshi.symbol import kalshi_instrument_id
from nautilus_trader.adapters.kalshi.websocket import KalshiWebSocketClient
from nautilus_trader.adapters.oms import oms_from_config
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import BatchCancelOrders
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import QueryAccount
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.execution.messages import SubmitOrderList
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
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
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import AccountBalance
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import MarginBalance
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


_TIME_IN_FORCE = {
    TimeInForce.GTC: "good_till_canceled",
    TimeInForce.IOC: "immediate_or_cancel",
    TimeInForce.FOK: "fill_or_kill",
}
_MAX_CLIENT_ORDER_ID = 64
_PAGE_LIMIT = 200
_MAX_PAGES = 50
_ORDER_SCAN_PAGES = 5
_DEFAULT_LOOKBACK_SECS = 24 * 60 * 60
# Reads see a write about two seconds later (measured on demo, 2026-11-05).
_READ_LAG_SECS = 3.0
_FILL_RECOVERY_ATTEMPTS = 3
_ACCOUNT_REFRESH_DELAY_SECS = 1.0
_CENTS = Decimal("0.01")


@dataclass
class _Tracked:
    """What the client knows of one working order; the venue has no status field to read it from."""

    strategy_id: StrategyId
    instrument_id: InstrumentId
    client_order_id: ClientOrderId
    side: OrderSide
    order_type: OrderType
    quantity: Decimal
    reduce_only: bool
    venue_order_id: VenueOrderId | None = None
    filled: Decimal = Decimal(0)        # contracts already emitted as fills
    venue_filled: Decimal = Decimal(0)  # what the venue says has filled
    venue_done: bool = False            # the venue has nothing left working
    accepted: bool = False
    closed: bool = False
    recovering: bool = False


def _decimal(value: Any) -> Decimal:
    return Decimal(str(value if value not in (None, "") else "0"))


def _fill_ts_event(row: Mapping[str, Any]) -> int:
    """
    A REST fill's time in the push's millisecond resolution.

    The same fill must carry one timestamp whichever way it arrives: a replay after a restart
    otherwise closes its position at a different time and records the close twice.
    """
    return timestamp_ns(row.get("created_time")) // 1_000_000 * 1_000_000


def order_status_from_counts(fill_count: Decimal, remaining: Decimal, quantity: Decimal) -> OrderStatus:
    """Kalshi orders carry no status; ``quantity`` is the order's original size."""
    if remaining > 0:
        return OrderStatus.PARTIALLY_FILLED if fill_count > 0 else OrderStatus.ACCEPTED
    return OrderStatus.FILLED if fill_count > 0 and fill_count >= quantity else OrderStatus.CANCELED


def balances_from_kalshi(row: Mapping[str, Any], currency: Currency) -> tuple[AccountBalance, MarginBalance]:
    """Balances rounded to the currency before subtracting, so ``total - locked == free`` holds exactly."""
    total = _decimal(row.get("account_equity")).quantize(_CENTS)
    free = min(max(_decimal(row.get("available_balance")).quantize(_CENTS), Decimal(0)), max(total, Decimal(0)))
    balance = AccountBalance(Money(total, currency), Money(total - free, currency), Money(free, currency))
    margin = MarginBalance(
        Money(max(_decimal(row.get("initial_margin")), Decimal(0)), currency),
        Money(max(_decimal(row.get("maintenance_margin")), Decimal(0)), currency),
    )
    return balance, margin


class KalshiExecutionClient(LiveExecutionClient):
    """
    REST orders with private ``user_orders`` and ``fill`` pushes.

    Fills and order updates arrive in either order, a fill can arrive before the REST reply that
    placed its order, and an order row has no status. So each order is tracked here, and a
    terminal event is sent only once every fill the venue counted has been emitted. Whatever a
    push misses is recovered from REST after the read lag.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: KalshiHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: KalshiInstrumentProvider,
        config: KalshiExecClientConfig,
        name: str | None = None,
        websocket_client: KalshiWebSocketClient | None = None,
    ) -> None:
        oms_type = oms_from_config(config.oms_type, OmsType.NETTING)
        if oms_type != OmsType.NETTING:
            raise ValueError("Kalshi has one net position per market and requires NETTING")
        super().__init__(
            loop=loop,
            client_id=ClientId(name or KALSHI_VENUE.value),
            venue=KALSHI_VENUE,
            oms_type=oms_type,
            account_type=AccountType.MARGIN,
            base_currency=None,
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )
        self._http_client = client
        self._instrument_provider = instrument_provider
        self._config = config
        self._subaccount = config.subaccount
        self._slippage = Decimal(config.market_slippage_bps) / Decimal(10_000)
        self._ws_client = websocket_client or KalshiWebSocketClient(
            loop=loop,
            url=config.resolved_base_url_ws(),
            signer=KalshiSigner(config.api_key or "", config.api_secret or ""),
            handler=self._handle_ws_message,
            on_reconnect=self._handle_ws_reconnect,
            proxy_url=config.proxy_url,
            logger=self._log,
        )
        self._tracked: dict[ClientOrderId, _Tracked] = {}
        self._client_ids: dict[VenueOrderId, ClientOrderId] = {}
        self._seen_trades: set[str] = set()
        self._refresh_task: asyncio.Task[None] | None = None
        self._refresh_pending = False
        self._set_account_id(AccountId(f"{name or KALSHI_VENUE.value}-{self._subaccount}"))

    @property
    def instrument_provider(self) -> KalshiInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        if not self._http_client.has_credentials:
            raise RuntimeError("Kalshi execution requires api_key and api_secret")
        await self._instrument_provider.initialize()
        await self._ws_client.subscribe("user_orders")
        await self._ws_client.subscribe("fill")
        await self._ws_client.connect()
        try:
            await self._update_account_state()
            await self._await_account_registered()
        except Exception:
            await self._ws_client.disconnect()
            raise
        self._refresh_task = self.create_task(self._refresh_account_loop())

    async def _disconnect(self) -> None:
        if self._refresh_task is not None:
            self._refresh_task.cancel()
            self._refresh_task = None
        await self._ws_client.disconnect()

    async def _query_account(self, command: QueryAccount) -> None:
        del command
        await self._update_account_state()

    # -- COMMANDS ------------------------------------------------------------------------------

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        if order.is_closed:
            self._log.warning(f"Cannot submit already closed order: {order}")
            return
        try:
            body = await self._order_body(order)
        except (ValueError, KalshiRequestError, KalshiTransportError) as exc:
            self._deny_order(order, str(exc))
            return
        tracked = self._track_order(order)
        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        try:
            reply = await self._http_client.request("POST", "/margin/orders", body=body, private=True)
        except KalshiRequestError as exc:
            self._reject_order(tracked, str(exc))
            return
        except KalshiTransportError as exc:
            self._log.warning(f"Kalshi order {order.client_order_id} result is unknown: {exc}")
            await self._resolve_unknown_submit(tracked, body)
            return
        self._apply_order_counts(tracked, reply)

    async def _resolve_unknown_submit(self, tracked: _Tracked, body: Mapping[str, Any]) -> None:
        """
        Send the order again after a lost reply: the venue refuses a client order id it already has.

        An order that stays unresolved keeps its SUBMITTED state, so a later push or the engine's
        in-flight check can settle it; rejecting it here could disown a live order.
        """
        await asyncio.sleep(_READ_LAG_SECS)
        if tracked.accepted or tracked.closed:
            return
        try:
            reply = await self._http_client.request("POST", "/margin/orders", body=body, private=True)
        except KalshiRequestError as exc:
            if exc.code != "order_already_exists":
                self._reject_order(tracked, str(exc))
                return
            row = await self._find_order_row(tracked.client_order_id, tracked.instrument_id)
            if row is None:
                self._log.warning(f"Kalshi order {tracked.client_order_id} exists but is not readable yet")
                return
            self._apply_order_counts(tracked, row)
        except KalshiTransportError as exc:
            self._log.error(f"Kalshi order {tracked.client_order_id} remains unresolved: {exc}")
        else:
            self._apply_order_counts(tracked, reply)

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        for order in command.order_list.orders:
            self._deny_order(order, "Kalshi has no order lists")

    async def _modify_order(self, command: ModifyOrder) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or self._cache.venue_order_id(command.client_order_id)
        instrument = self._instrument_provider.find(command.instrument_id)
        if order is None or venue_order_id is None or instrument is None:
            self._reject_modify(command, venue_order_id, "Kalshi amend needs a known order, venue order id and instrument")
            return
        quantity = command.quantity or order.quantity
        price = command.price or order.price
        size = Decimal(str(instrument.multiplier))
        body = {
            "ticker": instrument.raw_symbol.value,
            "side": "bid" if order.side == OrderSide.BUY else "ask",
            "client_order_id": command.client_order_id.value,
            "count": str(int(quantity)),
            "price": str(venue_price(price.as_decimal(), size)),
        }
        try:
            await self._http_client.request("POST", f"/margin/orders/{venue_order_id.value}/amend", body=body, private=True)
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._reject_modify(command, venue_order_id, str(exc))
            return
        tracked = self._track_order(order)
        tracked.quantity = Decimal(str(quantity))
        self.generate_order_updated(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=venue_order_id,
            quantity=quantity,
            price=price,
            trigger_price=None,
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        venue_order_id = command.venue_order_id or self._cache.venue_order_id(command.client_order_id)
        await self._cancel(command.strategy_id, command.instrument_id, command.client_order_id, venue_order_id)

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        # The venue's cancel-all covers every market of the subaccount, so only the engine's own orders are named.
        for order in self._cache.orders_open(
            venue=KALSHI_VENUE,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=command.order_side,
        ):
            await self._cancel(order.strategy_id, order.instrument_id, order.client_order_id, order.venue_order_id)

    async def _cancel(
        self,
        strategy_id: StrategyId,
        instrument_id: InstrumentId,
        client_order_id: ClientOrderId,
        venue_order_id: VenueOrderId | None,
    ) -> None:
        def refuse(reason: str) -> None:
            self._log.warning(f"Kalshi cancel of {client_order_id} refused: {reason}")
            self.generate_order_cancel_rejected(
                strategy_id=strategy_id,
                instrument_id=instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                reason=reason,
                ts_event=self._clock.timestamp_ns(),
            )

        if venue_order_id is None:
            refuse("Kalshi cancel needs a known venue order id")
            return
        params = {"subaccount": self._subaccount} if self._subaccount else None
        try:
            await self._http_client.request("DELETE", f"/margin/orders/{venue_order_id.value}", params=params, private=True)
        except (KalshiRequestError, KalshiTransportError) as exc:
            refuse(str(exc))
            return
        order = self._cache.order(client_order_id)
        tracked = self._track_order(order) if order is not None else self._tracked.get(client_order_id)
        if tracked is None:
            return
        tracked.venue_order_id = venue_order_id
        tracked.venue_filled = max(tracked.venue_filled, tracked.filled)
        tracked.venue_done = True
        self._settle(tracked)

    async def _order_body(self, order: Order) -> dict[str, Any]:
        if order.order_type not in (OrderType.MARKET, OrderType.LIMIT):
            raise ValueError(f"Kalshi supports MARKET and LIMIT orders, was {order.order_type.name}")
        client_id = order.client_order_id.value
        if len(client_id) > _MAX_CLIENT_ORDER_ID or "." in client_id:
            raise ValueError(f"Kalshi client order ids are at most {_MAX_CLIENT_ORDER_ID} characters without '.', was {client_id}")
        instrument = self._instrument_provider.find(order.instrument_id)
        if instrument is None:
            raise ValueError(f"Kalshi instrument {order.instrument_id} is not loaded")
        time_in_force = order.time_in_force
        if order.order_type == OrderType.MARKET and time_in_force != TimeInForce.FOK:
            time_in_force = TimeInForce.IOC
        if time_in_force not in _TIME_IN_FORCE:
            raise ValueError(f"Kalshi supports GTC, IOC and FOK, was {time_in_force.name}")
        if order.is_reduce_only and time_in_force == TimeInForce.GTC:
            raise ValueError("Kalshi only accepts reduce-only orders with IOC or FOK")
        ticker = instrument.raw_symbol.value
        size = Decimal(str(instrument.multiplier))
        if order.order_type == OrderType.MARKET:
            price = await self._market_price(ticker, order.side)
        else:
            price = venue_price(order.price.as_decimal(), size)
        body: dict[str, Any] = {
            "ticker": ticker,
            "client_order_id": client_id,
            "side": "bid" if order.side == OrderSide.BUY else "ask",
            "count": str(int(order.quantity)),
            "price": str(price),
            "time_in_force": _TIME_IN_FORCE[time_in_force],
            "self_trade_prevention_type": "taker_at_cross",
        }
        if order.is_reduce_only:
            body["reduce_only"] = True
        if order.order_type == OrderType.LIMIT and order.is_post_only:
            body["post_only"] = True
        if self._subaccount:
            body["subaccount"] = self._subaccount
        return body

    async def _market_price(self, ticker: str, side: OrderSide) -> Decimal:
        """The limit behind a market order: the touch plus the slippage cap, on the venue's tick."""
        payload = await self._http_client.request("GET", f"/margin/markets/{ticker}/orderbook", params={"depth": 1})
        bid, ask = best_bid_ask((payload or {}).get("orderbook") or {})
        if side == OrderSide.BUY:
            if ask is None:
                raise ValueError(f"Kalshi {ticker} has no asks to price a market buy")
            return (ask * (1 + self._slippage)).quantize(KALSHI_PRICE_TICK, rounding=ROUND_CEILING)
        if bid is None:
            raise ValueError(f"Kalshi {ticker} has no bids to price a market sell")
        return (bid * (1 - self._slippage)).quantize(KALSHI_PRICE_TICK, rounding=ROUND_FLOOR)

    # -- ORDER STATE ---------------------------------------------------------------------------

    def _track_order(self, order: Order) -> _Tracked:
        tracked = self._tracked.get(order.client_order_id)
        if tracked is None:
            filled = Decimal(str(order.filled_qty))
            tracked = _Tracked(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                side=order.side,
                order_type=order.order_type,
                quantity=Decimal(str(order.quantity)),
                reduce_only=order.is_reduce_only,
                venue_order_id=order.venue_order_id,
                filled=filled,
                venue_filled=filled,
                accepted=order.venue_order_id is not None,
                closed=order.is_closed,
            )
            self._tracked[order.client_order_id] = tracked
            if order.venue_order_id is not None:
                self._client_ids[order.venue_order_id] = order.client_order_id
        return tracked

    def _tracked_for(self, client_order_id: Any) -> _Tracked | None:
        if not client_order_id:
            return None
        key = ClientOrderId(str(client_order_id))
        tracked = self._tracked.get(key)
        if tracked is not None:
            return tracked
        order = self._cache.order(key)
        return self._track_order(order) if order is not None else None

    def _apply_order_counts(self, tracked: _Tracked, row: Mapping[str, Any]) -> None:
        """Apply a REST reply, order row or ``user_order`` push; all carry the same counts."""
        order_id = row.get("order_id")
        if order_id and tracked.venue_order_id is None:
            tracked.venue_order_id = VenueOrderId(str(order_id))
            self._client_ids[tracked.venue_order_id] = tracked.client_order_id
        tracked.venue_filled = max(tracked.venue_filled, _decimal(row.get("fill_count")))
        tracked.venue_done = _decimal(row.get("remaining_count")) == 0
        if tracked.closed:
            return
        if tracked.venue_done and tracked.venue_filled == 0 and tracked.reduce_only and not tracked.accepted:
            # The venue answers 201 with nothing filled when there is no position to reduce. A flatten
            # waits on this order's outcome, so it must end in an event rather than rest as accepted.
            self._reject_order(tracked, "Kalshi reduce-only order filled nothing: no position to reduce or no price")
            return
        self._ensure_accepted(tracked)
        self._settle(tracked)

    def _ensure_accepted(self, tracked: _Tracked) -> None:
        if tracked.accepted or tracked.venue_order_id is None:
            return
        tracked.accepted = True
        self.generate_order_accepted(
            strategy_id=tracked.strategy_id,
            instrument_id=tracked.instrument_id,
            client_order_id=tracked.client_order_id,
            venue_order_id=tracked.venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    def _settle(self, tracked: _Tracked) -> None:
        """Send the terminal event once the venue is done and every counted fill has been emitted."""
        if tracked.closed or not tracked.venue_done:
            return
        if tracked.filled < tracked.venue_filled:
            if not tracked.recovering:
                tracked.recovering = True
                self.create_task(self._recover_fills(tracked))
            return
        tracked.closed = True
        if tracked.filled < tracked.quantity:
            self.generate_order_canceled(
                strategy_id=tracked.strategy_id,
                instrument_id=tracked.instrument_id,
                client_order_id=tracked.client_order_id,
                venue_order_id=tracked.venue_order_id,
                ts_event=self._clock.timestamp_ns(),
            )

    async def _recover_fills(self, tracked: _Tracked) -> None:
        """Read fills the push has not delivered, leaving time for the read lag."""
        try:
            for _ in range(_FILL_RECOVERY_ATTEMPTS):
                await asyncio.sleep(_READ_LAG_SECS)
                if tracked.filled >= tracked.venue_filled:
                    break
                try:
                    await self._replay_rest_fills(self._clock.timestamp_ns() // 1_000_000_000 - _DEFAULT_LOOKBACK_SECS)
                except (KalshiRequestError, KalshiTransportError) as exc:
                    self._log.warning(f"Cannot read Kalshi fills for {tracked.client_order_id}: {exc}")
        finally:
            tracked.recovering = False
        if tracked.filled >= tracked.venue_filled:
            self._settle(tracked)
        else:
            self._log.error(
                f"Kalshi order {tracked.client_order_id} reports {tracked.venue_filled} filled, "
                f"{tracked.filled} found; left open for reconciliation",
            )

    def _deny_order(self, order: Order, reason: str) -> None:
        self._log.error(f"Cannot submit Kalshi order {order.client_order_id}: {reason}")
        self.generate_order_denied(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _reject_order(self, tracked: _Tracked, reason: str) -> None:
        self._log.error(f"Kalshi rejected order {tracked.client_order_id}: {reason}")
        tracked.closed = True
        self.generate_order_rejected(
            strategy_id=tracked.strategy_id,
            instrument_id=tracked.instrument_id,
            client_order_id=tracked.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _reject_modify(self, command: ModifyOrder, venue_order_id: VenueOrderId | None, reason: str) -> None:
        self._log.warning(f"Kalshi amend of {command.client_order_id} refused: {reason}")
        self.generate_order_modify_rejected(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=venue_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    # -- PUSHES --------------------------------------------------------------------------------

    def _handle_ws_message(self, message: dict[str, Any]) -> None:
        try:
            kind = message.get("type")
            body = message.get("msg") or {}
            if kind == "user_order" and int(body.get("subaccount_number") or 0) == self._subaccount:
                tracked = self._tracked_for(body.get("client_order_id"))
                if tracked is not None:
                    self._apply_order_counts(tracked, body)
            elif kind == "fill" and int(body.get("subaccount") or 0) == self._subaccount:
                self._apply_fill(
                    trade_id=str(body["trade_id"]),
                    venue_order_id=str(body["order_id"]),
                    client_order_id=body.get("client_order_id"),
                    price=body["price"],
                    count=body["count"],
                    fee=body.get("fee_cost"),
                    is_taker=bool(body.get("is_taker")),
                    ts_event=int(body.get("ts_ms") or 0) * 1_000_000,
                )
        except Exception as exc:
            self._log.error(f"Failed to handle Kalshi WebSocket message: {exc}")

    def _apply_fill(
        self,
        trade_id: str,
        venue_order_id: str,
        client_order_id: Any,
        price: Any,
        count: Any,
        fee: Any,
        is_taker: bool,
        ts_event: int,
    ) -> None:
        if trade_id in self._seen_trades:
            return
        venue_id = VenueOrderId(venue_order_id)
        tracked = self._tracked_for(client_order_id or self._client_ids.get(venue_id))
        if tracked is None:
            self._log.warning(f"Ignoring Kalshi fill {trade_id} of unknown order {venue_order_id}")
            return
        instrument = self._instrument_provider.find(tracked.instrument_id)
        if instrument is None:
            self._log.error(f"Cannot apply Kalshi fill {trade_id}: {tracked.instrument_id} is not loaded")
            return
        self._seen_trades.add(trade_id)
        if tracked.venue_order_id is None:
            tracked.venue_order_id = venue_id
            self._client_ids[venue_id] = tracked.client_order_id
        self._ensure_accepted(tracked)
        quantity = _decimal(count)
        tracked.filled += quantity
        tracked.venue_filled = max(tracked.venue_filled, tracked.filled)
        self.generate_order_filled(
            strategy_id=tracked.strategy_id,
            instrument_id=tracked.instrument_id,
            client_order_id=tracked.client_order_id,
            venue_order_id=venue_id,
            venue_position_id=None,
            trade_id=TradeId(trade_id),
            order_side=tracked.side,
            order_type=tracked.order_type,
            last_qty=instrument.make_qty(quantity),
            last_px=instrument.make_price(coin_price(price, Decimal(str(instrument.multiplier)))),
            quote_currency=instrument.quote_currency,
            commission=Money(_decimal(fee), instrument.settlement_currency),
            liquidity_side=LiquiditySide.TAKER if is_taker else LiquiditySide.MAKER,
            ts_event=ts_event or self._clock.timestamp_ns(),
        )
        if tracked.filled >= tracked.quantity:
            tracked.closed = True
        else:
            self._settle(tracked)
        self._schedule_account_refresh()

    def _handle_ws_reconnect(self) -> None:
        self.create_task(self._catch_up())

    async def _catch_up(self) -> None:
        """Restore what was missed while the private stream was down."""
        self._log.info("Kalshi private stream reconnected; catching up from REST")
        await asyncio.sleep(_READ_LAG_SECS)
        try:
            await self._replay_rest_fills(self._clock.timestamp_ns() // 1_000_000_000 - _DEFAULT_LOOKBACK_SECS)
            for order in self._cache.orders_open(venue=KALSHI_VENUE):
                if order.venue_order_id is None:
                    continue
                payload = await self._http_client.request(
                    "GET",
                    f"/margin/orders/{order.venue_order_id.value}",
                    private=True,
                )
                self._apply_order_counts(self._track_order(order), payload["order"])
            await self._update_account_state()
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.warning(f"Kalshi catch-up is incomplete: {exc}")

    async def _replay_rest_fills(self, min_ts: int) -> None:
        for row in await self._read_pages("/margin/fills", "fills", {"min_ts": min_ts, "subaccount": self._subaccount}):
            venue_id = VenueOrderId(str(row["order_id"]))
            if str(row["fill_id"]) in self._seen_trades:
                continue
            client_id = self._client_ids.get(venue_id) or self._cache.client_order_id(venue_id)
            if client_id is None:
                continue
            self._apply_fill(
                trade_id=str(row["fill_id"]),
                venue_order_id=venue_id.value,
                client_order_id=client_id.value,
                price=row["price"],
                count=row["count"],
                fee=row.get("fees"),
                is_taker=bool(row.get("is_taker")),
                ts_event=_fill_ts_event(row),
            )

    # -- ACCOUNT -------------------------------------------------------------------------------

    async def _update_account_state(self) -> None:
        payload = await self._http_client.request(
            "GET",
            "/margin/balance",
            params={"compute_available_balance": "true"},  # available_balance reads 0 without this
            private=True,
        )
        rows = (payload or {}).get("subaccount_balances") or []
        row = next((item for item in rows if int(item.get("subaccount") or 0) == self._subaccount), None)
        if row is None:
            raise RuntimeError(f"Kalshi balance has no subaccount {self._subaccount}")
        balance, margin = balances_from_kalshi(row, Currency.from_str("USD"))
        self.generate_account_state(
            balances=[balance],
            margins=[margin],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )

    def _schedule_account_refresh(self) -> None:
        if self._refresh_pending:
            return
        self._refresh_pending = True
        self.create_task(self._refresh_account_soon())

    async def _refresh_account_soon(self) -> None:
        await asyncio.sleep(_ACCOUNT_REFRESH_DELAY_SECS)
        self._refresh_pending = False
        await self._refresh_account()

    async def _refresh_account_loop(self) -> None:
        while True:
            await asyncio.sleep(self._config.account_refresh_secs)
            await self._refresh_account()

    async def _refresh_account(self) -> None:
        try:
            await self._update_account_state()
        except (KalshiRequestError, KalshiTransportError, RuntimeError) as exc:
            self._log.warning(f"Cannot refresh the Kalshi account: {exc}")

    # -- REPORTS -------------------------------------------------------------------------------

    async def _read_pages(self, path: str, field: str, params: Mapping[str, Any], max_pages: int = _MAX_PAGES) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        query = {**params, "limit": _PAGE_LIMIT}
        for _ in range(max_pages):
            payload = await self._http_client.request("GET", path, params=query, private=True)
            rows.extend((payload or {}).get(field) or [])
            cursor = (payload or {}).get("cursor")
            if not cursor:
                return rows
            query["cursor"] = cursor
        if max_pages == _MAX_PAGES:
            raise KalshiTransportError(f"Kalshi {path} has more than {max_pages} pages; the read is incomplete")
        return rows

    async def _find_order_row(self, client_order_id: ClientOrderId, instrument_id: InstrumentId | None) -> dict[str, Any] | None:
        """Search newest first; the venue has no lookup by client order id."""
        instrument = self._instrument_provider.find(instrument_id) if instrument_id is not None else None
        params: dict[str, Any] = {"subaccount": self._subaccount}
        if instrument is not None:
            params["ticker"] = instrument.raw_symbol.value
        rows = await self._read_pages("/margin/orders", "orders", params, max_pages=_ORDER_SCAN_PAGES)
        return next((row for row in rows if row.get("client_order_id") == client_order_id.value), None)

    async def generate_order_status_report(self, command: GenerateOrderStatusReport) -> OrderStatusReport | None:
        # None leaves the order unresolved: a read can miss an order for seconds after it was written,
        # and these reads were down for a whole day on demo (2026-11-03), so 404 does not prove absence.
        client_order_id = command.client_order_id
        venue_order_id = command.venue_order_id
        if venue_order_id is None and client_order_id is not None:
            venue_order_id = self._cache.venue_order_id(client_order_id)
        try:
            row = None
            if venue_order_id is not None:
                try:
                    payload = await self._http_client.request("GET", f"/margin/orders/{venue_order_id.value}", private=True)
                    row = (payload or {}).get("order")
                except KalshiNotFoundError:
                    self._log.warning(f"Kalshi has no readable order {venue_order_id}")
            if row is None and client_order_id is not None:
                row = await self._find_order_row(client_order_id, command.instrument_id)
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.error(f"Cannot query Kalshi order {venue_order_id or client_order_id}: {exc}")
            # 读取失败不是空账户或订单不存在，保留原异常供对账层判定不健康。
            raise
        if not row:
            return None
        averages = await self._fill_averages(self._window(None, None)) if _decimal(row.get("fill_count")) > 0 else {}
        return self._order_report(row, averages)

    async def generate_order_status_reports(self, command: GenerateOrderStatusReports) -> list[OrderStatusReport]:
        params: dict[str, Any] = {"subaccount": self._subaccount}
        if command.instrument_id is not None:
            instrument = self._instrument_provider.find(command.instrument_id)
            if instrument is None:
                raise ValueError(f"Cannot query Kalshi orders: {command.instrument_id} is not loaded")
            params["ticker"] = instrument.raw_symbol.value
        if command.open_only:
            params["status"] = "resting"  # unknown status values read as an empty list rather than an error
        else:
            params.update(self._window(command.start, command.end))
        try:
            rows = await self._read_pages("/margin/orders", "orders", params)
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.error(f"Cannot query Kalshi orders: {exc}")
            # 读取失败不是空账户或订单不存在，保留原异常供对账层判定不健康。
            raise
        try:
            filled = any(_decimal(row.get("fill_count")) > 0 for row in rows)
            averages = await self._fill_averages(self._window(command.start, command.end)) if filled else {}
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.error(f"Cannot query Kalshi fills for the order reports: {exc}")
            # 读取失败不是空账户或订单不存在，保留原异常供对账层判定不健康。
            raise
        reports = (self._order_report(row, averages) for row in rows)
        # The venue lists newest first; replaying a close before its open would invent a position.
        return sorted((report for report in reports if report is not None), key=lambda report: report.ts_accepted)

    async def _fill_averages(self, window: Mapping[str, int]) -> dict[str, Decimal]:
        """Average venue fill price per order id: order rows hold only the limit price."""
        totals: dict[str, tuple[Decimal, Decimal]] = {}
        for row in await self._read_pages("/margin/fills", "fills", {"subaccount": self._subaccount, **window}):
            count, notional = totals.get(str(row["order_id"]), (Decimal(0), Decimal(0)))
            quantity = _decimal(row.get("count"))
            totals[str(row["order_id"])] = (count + quantity, notional + quantity * _decimal(row.get("price")))
        return {order_id: notional / count for order_id, (count, notional) in totals.items() if count > 0}

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        params = {"subaccount": self._subaccount, **self._window(command.start, command.end)}
        try:
            rows = await self._read_pages("/margin/fills", "fills", params)
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.error(f"Cannot query Kalshi fills: {exc}")
            # 读取失败不是空账户或订单不存在，保留原异常供对账层判定不健康。
            raise
        reports = []
        for row in rows:
            report = self._fill_report(row)
            if report is None:
                continue
            if command.instrument_id is not None and report.instrument_id != command.instrument_id:
                continue
            if command.venue_order_id is not None and report.venue_order_id != command.venue_order_id:
                continue
            reports.append(report)
        return sorted(reports, key=lambda report: report.ts_event)

    async def generate_position_status_reports(self, command: GeneratePositionStatusReports) -> list[PositionStatusReport]:
        params: dict[str, Any] = {"subaccount": self._subaccount}
        if command.instrument_id is not None:
            instrument = self._instrument_provider.find(command.instrument_id)
            if instrument is None:
                raise ValueError(f"Cannot query Kalshi positions: {command.instrument_id} is not loaded")
            params["ticker"] = instrument.raw_symbol.value
        try:
            payload = await self._http_client.request("GET", "/margin/positions", params=params, private=True)
        except (KalshiRequestError, KalshiTransportError) as exc:
            self._log.error(f"Cannot query Kalshi positions: {exc}")
            # 读取失败不是空账户或订单不存在，保留原异常供对账层判定不健康。
            raise
        reports = []
        for row in (payload or {}).get("positions") or []:
            report = self._position_report(row)
            # The venue keeps a zero row for every market it has seen; only a filtered read reports flat.
            if report is not None and (report.quantity.as_decimal() != 0 or command.instrument_id is not None):
                reports.append(report)
        if command.instrument_id is not None and not reports:
            now = self._clock.timestamp_ns()
            instrument = self._instrument_provider.find(command.instrument_id)
            reports.append(
                PositionStatusReport(
                    account_id=self.account_id,
                    instrument_id=command.instrument_id,
                    position_side=PositionSide.FLAT,
                    quantity=instrument.make_qty(0),
                    report_id=UUID4(),
                    ts_last=now,
                    ts_init=now,
                ),
            )
        return reports

    def _window(self, start: datetime | None, end: datetime | None) -> dict[str, int]:
        now = self._clock.timestamp_ns() // 1_000_000_000
        window = {"min_ts": int(start.timestamp()) if start is not None else now - _DEFAULT_LOOKBACK_SECS}
        if end is not None:
            window["max_ts"] = int(end.timestamp())
        return window

    def _instrument_of(self, ticker: Any) -> Any:
        try:
            return self._instrument_provider.find(kalshi_instrument_id(str(ticker)))
        except ValueError:
            return None  # a non-crypto market traded on the same account

    def _order_report(self, row: Mapping[str, Any], averages: Mapping[str, Decimal]) -> OrderStatusReport | None:
        instrument = self._instrument_of(row.get("ticker"))
        if instrument is None:
            return None
        fill_count = _decimal(row.get("fill_count"))
        remaining = _decimal(row.get("remaining_count"))
        client_text = row.get("client_order_id")
        client_order_id = ClientOrderId(str(client_text)) if client_text else None
        cached = self._cache.order(client_order_id) if client_order_id is not None else None
        # Rows carry only counts and a limit price: size, type and duration come from the local order.
        quantity = Decimal(str(cached.quantity)) if cached is not None else fill_count + remaining
        if quantity <= 0:
            return None  # filled nothing and never known here: nothing to reconcile
        order_type = cached.order_type if cached is not None else OrderType.LIMIT
        price_text = row.get("price")
        size = Decimal(str(instrument.multiplier))
        average = averages.get(str(row["order_id"]))
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId(str(row["order_id"])),
            client_order_id=client_order_id,
            order_side=OrderSide.BUY if row.get("side") == "bid" else OrderSide.SELL,
            order_type=order_type,
            time_in_force=cached.time_in_force if cached is not None else TimeInForce.GTC,
            order_status=order_status_from_counts(fill_count, remaining, quantity),
            quantity=instrument.make_qty(quantity),
            filled_qty=instrument.make_qty(fill_count),
            report_id=UUID4(),
            ts_accepted=timestamp_ns(row.get("created_time")),
            ts_last=timestamp_ns(row.get("last_update_time")),
            ts_init=self._clock.timestamp_ns(),
            price=(
                instrument.make_price(coin_price(price_text, size))
                if order_type == OrderType.LIMIT and price_text
                else None
            ),
            avg_px=coin_price(average, size) if average is not None else None,
            reduce_only=cached.is_reduce_only if cached is not None else False,
        )

    def _fill_report(self, row: Mapping[str, Any]) -> FillReport | None:
        instrument = self._instrument_of(row.get("ticker"))
        if instrument is None:
            return None
        venue_order_id = VenueOrderId(str(row["order_id"]))
        return FillReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=venue_order_id,
            trade_id=TradeId(str(row["fill_id"])),
            order_side=OrderSide.BUY if row.get("side") == "bid" else OrderSide.SELL,
            last_qty=instrument.make_qty(_decimal(row.get("count"))),
            last_px=instrument.make_price(coin_price(row["price"], Decimal(str(instrument.multiplier)))),
            commission=Money(_decimal(row.get("fees")), instrument.settlement_currency),
            liquidity_side=LiquiditySide.TAKER if row.get("is_taker") else LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=_fill_ts_event(row),
            ts_init=self._clock.timestamp_ns(),
            client_order_id=self._client_ids.get(venue_order_id) or self._cache.client_order_id(venue_order_id),
            venue_position_id=None,
        )

    def _position_report(self, row: Mapping[str, Any]) -> PositionStatusReport | None:
        instrument = self._instrument_of(row.get("market_ticker"))
        if instrument is None:
            return None
        signed = _decimal(row.get("position"))
        entry = _decimal(row.get("entry_price"))
        now = self._clock.timestamp_ns()
        return PositionStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT if signed == 0 else PositionSide.LONG if signed > 0 else PositionSide.SHORT,
            quantity=instrument.make_qty(abs(signed)),
            report_id=UUID4(),
            ts_last=now,
            ts_init=now,
            avg_px_open=coin_price(entry, Decimal(str(instrument.multiplier))) if signed != 0 and entry else None,
        )
