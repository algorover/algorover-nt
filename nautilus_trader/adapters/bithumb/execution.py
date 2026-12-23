"""Bithumb spot execution on the legacy HMAC API.

The key cannot sign the JWT order stream, so orders and fills are polled. A lost
place response is never sent again: the legacy API has no client order id, and a
second place would open a second order. The order stays submitted until one new
open-order id can be bound, or the venue returns a definite refusal.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.bithumb.config import BithumbExecClientConfig
from nautilus_trader.adapters.bithumb.constants import BITHUMB_VENUE
from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.http import BithumbRequestError
from nautilus_trader.adapters.bithumb.http import BithumbTransportError
from nautilus_trader.adapters.bithumb.parsing import balance_amounts
from nautilus_trader.adapters.bithumb.parsing import cash_rows
from nautilus_trader.adapters.bithumb.parsing import currency
from nautilus_trader.adapters.bithumb.parsing import event_ns
from nautilus_trader.adapters.bithumb.parsing import legacy_side
from nautilus_trader.adapters.bithumb.parsing import legacy_side_name
from nautilus_trader.adapters.bithumb.parsing import market_of
from nautilus_trader.adapters.bithumb.parsing import order_quantities
from nautilus_trader.adapters.bithumb.parsing import order_status_from_quantities
from nautilus_trader.adapters.bithumb.parsing import plain_decimal
from nautilus_trader.adapters.bithumb.parsing import trade_search
from nautilus_trader.adapters.bithumb.providers import BithumbInstrumentProvider
from nautilus_trader.adapters.bithumb.symbol import currencies_from_instrument_id
from nautilus_trader.adapters.bithumb.symbol import instrument_id_from_market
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
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import order_type_to_str
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import AccountBalance
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


_POLL_SECS = 3.0


class BithumbExecutionClient(LiveExecutionClient):
    """Spot cash account. Position reports stay empty so a stop does not sell the wallet."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: BithumbHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: BithumbInstrumentProvider,
        config: BithumbExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or BITHUMB_VENUE.value),
            venue=BITHUMB_VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=None,
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )
        self._http = client
        self._instrument_provider = instrument_provider
        self._config = config
        self._client_ids: dict[VenueOrderId, ClientOrderId] = {}
        self._venue_ids: dict[ClientOrderId, VenueOrderId] = {}
        self._sides: dict[VenueOrderId, str] = {}
        self._unresolved: set[ClientOrderId] = set()
        self._seen_trades: set[str] = set()
        self._poll_task: asyncio.Task[None] | None = None
        self._private_ok = False
        self._set_account_id(AccountId(f"{name or BITHUMB_VENUE.value}-master"))

    @property
    def instrument_provider(self) -> BithumbInstrumentProvider:
        return self._instrument_provider

    @property
    def opening_health_ok(self) -> bool:
        return self._private_ok

    async def _connect(self) -> None:
        if not self._http.has_credentials:
            raise RuntimeError("Bithumb execution requires api_key and api_secret")
        await self._instrument_provider.initialize()
        await self._update_account_state()
        self._private_ok = True
        self._poll_task = self.create_task(self._poll_loop())

    async def _disconnect(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None

    async def _query_account(self, command: QueryAccount) -> None:
        del command
        await self._update_account_state()

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        if order.is_closed:
            self._log.warning(f"Cannot submit already closed order: {order}")
            return
        refusal = self._refusal(order)
        if refusal is not None:
            self._deny(order, refusal)
            return
        instrument = self._instrument(order.instrument_id)
        if instrument is None:
            self._deny(order, f"Bithumb instrument {order.instrument_id} is not loaded")
            return
        order_currency, payment_currency = currencies_from_instrument_id(order.instrument_id)
        side = legacy_side_name(order.side)
        try:
            before = await asyncio.to_thread(
                self._http.open_orders_blocking, order_currency, payment_currency,
            )
        except BithumbTransportError as exc:
            self._deny(order, f"Bithumb open orders could not be read before placing: {exc}")
            return
        except BithumbRequestError as exc:
            self._deny(order, str(exc))
            return
        known = {_row_order_id(row) for row in before}
        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        try:
            if order.order_type == OrderType.MARKET:
                venue_order_id = await asyncio.to_thread(
                    self._http.market_sell_blocking,
                    order_currency=order_currency,
                    payment_currency=payment_currency,
                    units=plain_decimal(order.quantity.as_decimal()),
                )
            else:
                venue_order_id = await asyncio.to_thread(
                    self._http.place_limit_blocking,
                    order_currency=order_currency,
                    payment_currency=payment_currency,
                    side=side,
                    units=plain_decimal(order.quantity.as_decimal()),
                    price=plain_decimal(order.price.as_decimal()),
                )
        except BithumbRequestError as exc:
            self._reject(order, str(exc))
            return
        except BithumbTransportError as exc:
            self._log.warning(f"Bithumb order {order.client_order_id} result is unknown: {exc}")
            await self._bind_unknown(order, order_currency, payment_currency, side, known)
            return
        self._accept(order, VenueOrderId(venue_order_id), side)

    async def _bind_unknown(
        self,
        order: Order,
        order_currency: str,
        payment_currency: str,
        side: str,
        known: set[str],
    ) -> None:
        self._unresolved.add(order.client_order_id)
        try:
            rows = await asyncio.to_thread(self._http.open_orders_blocking, order_currency, payment_currency)
        except (BithumbRequestError, BithumbTransportError) as exc:
            self._log.error(f"Bithumb order {order.client_order_id} remains unresolved: {exc}")
            return
        fresh = [row for row in rows if _row_order_id(row) not in known]
        if len(fresh) != 1:
            self._log.error(
                f"Bithumb order {order.client_order_id} remains submitted: "
                f"{len(fresh)} new open orders, not one",
            )
            return
        self._unresolved.discard(order.client_order_id)
        self._accept(order, VenueOrderId(_row_order_id(fresh[0])), side)

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        for order in command.order_list.orders:
            self._deny(order, "Bithumb legacy orders have no order lists")

    async def _modify_order(self, command: ModifyOrder) -> None:
        self.generate_order_modify_rejected(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=command.venue_order_id,
            reason="Bithumb legacy orders cannot be amended",
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        await self._cancel(command.strategy_id, command.instrument_id, command.client_order_id, command.venue_order_id)

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        for order in self._cache.orders_open(
            venue=BITHUMB_VENUE,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=command.order_side,
        ):
            await self._cancel(order.strategy_id, order.instrument_id, order.client_order_id, order.venue_order_id)

    async def _cancel(self, strategy_id, instrument_id, client_order_id, venue_order_id) -> None:
        venue_order_id = venue_order_id or self._venue_ids.get(client_order_id)
        if venue_order_id is None or client_order_id in self._unresolved:
            self._cancel_rejected(
                strategy_id, instrument_id, client_order_id, venue_order_id,
                "Bithumb cancel needs a venue order id; the place result is still unknown",
            )
            return
        instrument = self._instrument(instrument_id)
        if instrument is None:
            self._cancel_rejected(strategy_id, instrument_id, client_order_id, venue_order_id, "instrument is not loaded")
            return
        order_currency, payment_currency = currencies_from_instrument_id(instrument_id)
        side = self._sides.get(venue_order_id)
        if side is None:
            cached = self._cache.order(client_order_id)
            side = legacy_side_name(cached.side) if cached is not None else None
        if side is None:
            self._cancel_rejected(strategy_id, instrument_id, client_order_id, venue_order_id, "order side is unknown")
            return
        try:
            await asyncio.to_thread(
                self._http.cancel_blocking,
                order_id=venue_order_id.value,
                side=side,
                order_currency=order_currency,
                payment_currency=payment_currency,
            )
        except BithumbRequestError as exc:
            self._cancel_rejected(strategy_id, instrument_id, client_order_id, venue_order_id, str(exc))
            return
        except BithumbTransportError as exc:
            self._log.warning(f"Bithumb cancel of {client_order_id} result is unknown: {exc}")
            return
        self.generate_order_canceled(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    async def _update_account_state(self) -> None:
        data = await asyncio.to_thread(self._http.balances_blocking)
        balances = []
        for code, total, locked in cash_rows(data):
            total_q, locked_q, free = balance_amounts(total, locked, code)
            unit = currency(code)
            balances.append(AccountBalance(
                total=Money(total_q, unit),
                locked=Money(locked_q, unit),
                free=Money(free, unit),
            ))
        self.generate_account_state(
            balances=balances,
            margins=[],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )
        self._private_ok = True

    async def _poll_loop(self) -> None:
        while True:
            await asyncio.sleep(_POLL_SECS)
            try:
                await self._poll_open_orders()
                await self._update_account_state()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log.warning(f"Bithumb order poll failed: {exc}")

    async def _poll_open_orders(self) -> None:
        for order in self._cache.orders_open(venue=BITHUMB_VENUE):
            venue_order_id = order.venue_order_id or self._venue_ids.get(order.client_order_id)
            if venue_order_id is None:
                continue
            report = await self.generate_order_status_report(_report_command(order.instrument_id, order.client_order_id, venue_order_id, self._clock.timestamp_ns()))
            if report is None or report.order_status not in {OrderStatus.CANCELED, OrderStatus.FILLED, OrderStatus.EXPIRED, OrderStatus.REJECTED}:
                await self._emit_fills(order.instrument_id, venue_order_id)
                continue
            await self._emit_fills(order.instrument_id, venue_order_id)
            if report.order_status == OrderStatus.CANCELED and order.is_open:
                self.generate_order_canceled(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=venue_order_id,
                    ts_event=self._clock.timestamp_ns(),
                )

    async def generate_order_status_report(self, command: GenerateOrderStatusReport) -> OrderStatusReport | None:
        client_order_id = command.client_order_id
        if client_order_id is not None and client_order_id in self._unresolved:
            raise BithumbTransportError(f"Bithumb order {client_order_id} place result is still unknown")
        venue_order_id = command.venue_order_id
        if venue_order_id is None and client_order_id is not None:
            venue_order_id = self._venue_ids.get(client_order_id) or self._cache.venue_order_id(client_order_id)
        if venue_order_id is None or command.instrument_id is None:
            return None
        order_currency, payment_currency = currencies_from_instrument_id(command.instrument_id)
        try:
            row = await asyncio.to_thread(
                self._http.order_detail_blocking, venue_order_id.value, order_currency, payment_currency,
            )
        except BithumbTransportError:
            raise
        except BithumbRequestError as exc:
            self._log.error(f"Cannot query Bithumb order {venue_order_id}: {exc}")
            raise
        if row is None:
            return None
        return self._order_report(row, command.instrument_id, venue_order_id, client_order_id)

    async def generate_order_status_reports(self, command: GenerateOrderStatusReports) -> list[OrderStatusReport]:
        markets = await self._markets_for_reports(command.instrument_id)
        reports: list[OrderStatusReport] = []
        for order_currency, payment_currency in markets:
            try:
                rows = await asyncio.to_thread(self._http.open_orders_blocking, order_currency, payment_currency)
            except (BithumbRequestError, BithumbTransportError) as exc:
                self._log.error(f"Cannot query Bithumb open orders {order_currency}/{payment_currency}: {exc}")
                raise
            instrument_id = instrument_id_from_market(market_of(order_currency, payment_currency))
            for row in rows:
                venue_order_id = VenueOrderId(_row_order_id(row))
                report = self._order_report(row, instrument_id, venue_order_id, self._client_ids.get(venue_order_id))
                if report is not None:
                    reports.append(report)
        return sorted(reports, key=lambda report: report.ts_accepted)

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        if command.instrument_id is None:
            return []
        order_currency, payment_currency = currencies_from_instrument_id(command.instrument_id)
        if command.venue_order_id is not None:
            # Account transactions have no order id. The fills of one order are its detail contracts.
            try:
                detail = await asyncio.to_thread(
                    self._http.order_detail_blocking,
                    command.venue_order_id.value, order_currency, payment_currency,
                )
            except (BithumbRequestError, BithumbTransportError) as exc:
                self._log.error(f"Cannot query Bithumb fills for {command.venue_order_id}: {exc}")
                raise
            if not isinstance(detail, dict):
                return []
            return self._contract_fills(detail, command.instrument_id, command.venue_order_id)
        try:
            rows = await asyncio.to_thread(
                self._http.transactions_blocking, order_currency, payment_currency, 100,
            )
        except (BithumbRequestError, BithumbTransportError) as exc:
            self._log.error(f"Cannot query Bithumb fills for {command.instrument_id}: {exc}")
            raise
        reports = []
        for row in rows:
            report = self._fill_report(row, command.instrument_id)
            if report is not None:
                reports.append(report)
        return sorted(reports, key=lambda report: report.ts_event)

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        del command
        return []

    async def _markets_for_reports(self, instrument_id: InstrumentId | None) -> list[tuple[str, str]]:
        markets: list[tuple[str, str]] = []
        if instrument_id is not None:
            markets.append(currencies_from_instrument_id(instrument_id))
        else:
            data = await asyncio.to_thread(self._http.balances_blocking)
            krw_locked = next((locked for code, _total, locked in cash_rows(data) if code == "KRW"), Decimal(0))
            if krw_locked > 0:
                self._log.warning("Bithumb has KRW locked; open bids are reported only for markets this process has traded")
            for code, _total, locked in cash_rows(data):
                if code != "KRW" and locked > 0:
                    markets.append((code, "KRW"))
        for client_order_id in self._venue_ids:
            order = self._cache.order(client_order_id)
            if order is not None:
                markets.append(currencies_from_instrument_id(order.instrument_id))
        return list(dict.fromkeys(markets))

    async def _emit_fills(self, instrument_id: InstrumentId, venue_order_id: VenueOrderId) -> None:
        try:
            reports = await self.generate_fill_reports(_fill_command(instrument_id, venue_order_id, self._clock.timestamp_ns()))
        except (BithumbRequestError, BithumbTransportError) as exc:
            self._log.warning(f"Cannot read Bithumb fills for {venue_order_id}: {exc}")
            return
        for report in reports:
            if report.trade_id.value in self._seen_trades:
                continue
            client_order_id = report.client_order_id or self._client_ids.get(venue_order_id)
            order = self._cache.order(client_order_id) if client_order_id is not None else None
            if order is None or client_order_id is None:
                continue
            self._seen_trades.add(report.trade_id.value)
            self.generate_order_filled(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                venue_position_id=None,
                trade_id=report.trade_id,
                order_side=order.side,
                order_type=order.order_type,
                last_qty=report.last_qty,
                last_px=report.last_px,
                quote_currency=currency(currencies_from_instrument_id(order.instrument_id)[1]),
                commission=report.commission,
                liquidity_side=report.liquidity_side,
                ts_event=report.ts_event,
            )

    def _order_report(
        self,
        row: dict[str, Any],
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
        client_order_id: ClientOrderId | None,
    ) -> OrderStatusReport | None:
        instrument = self._instrument(instrument_id)
        if instrument is None:
            self._log.error(f"Cannot report Bithumb order {venue_order_id}: {instrument_id} is not loaded")
            return None
        quantity, remaining, filled, price_text = order_quantities(row)
        side_text = str(row.get("type") or row.get("order_type") or "")
        try:
            side = legacy_side(side_text) if side_text else OrderSide.BUY
        except ValueError:
            cached = self._cache.order(client_order_id) if client_order_id is not None else None
            side = cached.side if cached is not None else OrderSide.BUY
        status_text = str(row.get("order_status") or row.get("status") or "")
        status = order_status_from_quantities(remaining, filled, status_text)
        price = instrument.make_price(price_text) if price_text else None
        now = self._clock.timestamp_ns()
        accepted = event_ns(row.get("order_date")) or now
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=venue_order_id,
            client_order_id=client_order_id or self._client_ids.get(venue_order_id),
            order_side=side,
            order_type=OrderType.LIMIT if price is not None else OrderType.MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=status,
            quantity=instrument.make_qty(quantity),
            filled_qty=instrument.make_qty(filled),
            report_id=UUID4(),
            ts_accepted=accepted,
            ts_last=accepted,
            ts_init=now,
            price=price,
        )

    def _contract_fills(
        self,
        detail: dict[str, Any],
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
    ) -> list[FillReport]:
        instrument = self._instrument(instrument_id)
        contracts = detail.get("contract")
        if instrument is None or not isinstance(contracts, list):
            return []
        try:
            side = legacy_side(str(detail.get("type") or ""))
        except ValueError:
            side = OrderSide.BUY
        reports = []
        for item in contracts:
            if not isinstance(item, dict):
                continue
            units = Decimal(str(item.get("units") or "0"))
            price = str(item.get("price") or "0")
            if units <= 0:
                continue
            stamp = event_ns(item.get("transaction_date"))
            fee = Decimal(str(item.get("fee") or "0"))
            fee_code = str(item.get("fee_currency") or instrument.quote_currency.code)
            reports.append(FillReport(
                account_id=self.account_id,
                instrument_id=instrument.id,
                venue_order_id=venue_order_id,
                trade_id=TradeId(f"{stamp}-{plain_decimal(units)}-{price}"),
                order_side=side,
                last_qty=instrument.make_qty(units),
                last_px=instrument.make_price(price),
                commission=Money(fee, currency(fee_code)),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                report_id=UUID4(),
                ts_event=stamp or self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
                client_order_id=self._client_ids.get(venue_order_id),
            ))
        return sorted(reports, key=lambda report: report.ts_event)

    def _fill_report(self, row: dict[str, Any], instrument_id: InstrumentId) -> FillReport | None:
        if trade_search(row.get("search")) is None:
            return None
        instrument = self._instrument(instrument_id)
        if instrument is None:
            return None
        units = Decimal(str(row.get("units") or "0"))
        price = str(row.get("price") or "0")
        if units <= 0:
            return None
        fee = Decimal(str(row.get("fee") or "0"))
        fee_code = str(row.get("fee_currency") or instrument.quote_currency.code)
        stamp = event_ns(row.get("transfer_date"))
        trade_id = f"{stamp}-{row.get('search')}-{plain_decimal(units)}-{price}"
        venue_text = row.get("order_id")
        venue_order_id = VenueOrderId(str(venue_text)) if venue_text else None
        return FillReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=venue_order_id,
            trade_id=TradeId(trade_id),
            order_side=OrderSide.BUY if str(row.get("search")) == "1" else OrderSide.SELL,
            last_qty=instrument.make_qty(units),
            last_px=instrument.make_price(price),
            commission=Money(fee, currency(fee_code)),
            liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
            report_id=UUID4(),
            ts_event=stamp or self._clock.timestamp_ns(),
            ts_init=self._clock.timestamp_ns(),
            client_order_id=self._client_ids.get(venue_order_id) if venue_order_id is not None else None,
        )

    def _accept(self, order: Order, venue_order_id: VenueOrderId, side: str) -> None:
        self._client_ids[venue_order_id] = order.client_order_id
        self._venue_ids[order.client_order_id] = venue_order_id
        self._sides[venue_order_id] = side
        self._unresolved.discard(order.client_order_id)
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    def _deny(self, order: Order, reason: str) -> None:
        self._log.error(f"Cannot submit Bithumb order {order.client_order_id}: {reason}")
        self.generate_order_denied(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _reject(self, order: Order, reason: str) -> None:
        self._log.error(f"Bithumb rejected order {order.client_order_id}: {reason}")
        self._unresolved.discard(order.client_order_id)
        self.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _cancel_rejected(self, strategy_id, instrument_id, client_order_id, venue_order_id, reason: str) -> None:
        self._log.warning(f"Bithumb cancel of {client_order_id} refused: {reason}")
        self.generate_order_cancel_rejected(
            strategy_id=strategy_id,
            instrument_id=instrument_id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _instrument(self, instrument_id: InstrumentId) -> CurrencyPair | None:
        found = self._cache.instrument(instrument_id) or self._instrument_provider.find(instrument_id)
        return found if isinstance(found, CurrencyPair) else None

    def _refusal(self, order: Order) -> str | None:
        if order.is_reduce_only:
            return "Bithumb spot has no positions to reduce; a sell spends wallet base quantity"
        if getattr(order, "is_post_only", False):
            return "Bithumb legacy orders have no post-only flag"
        if order.time_in_force != TimeInForce.GTC:
            return "Bithumb legacy orders are GTC only"
        if order.order_type == OrderType.LIMIT:
            return None
        if order.order_type == OrderType.MARKET and order.side == OrderSide.SELL:
            return None
        if order.order_type == OrderType.MARKET:
            return "Bithumb market buy spends KRW, not base quantity; send a limit order"
        return f"Bithumb does not accept {order_type_to_str(order.order_type)} orders"


def _row_order_id(row: dict[str, Any]) -> str:
    return str(row.get("order_id") or "")


def _report_command(instrument_id, client_order_id, venue_order_id, ts_init):
    return GenerateOrderStatusReport(
        instrument_id=instrument_id,
        client_order_id=client_order_id,
        venue_order_id=venue_order_id,
        command_id=UUID4(),
        ts_init=ts_init,
    )


def _fill_command(instrument_id, venue_order_id, ts_init):
    return GenerateFillReports(
        instrument_id=instrument_id,
        venue_order_id=venue_order_id,
        start=None,
        end=None,
        command_id=UUID4(),
        ts_init=ts_init,
    )
