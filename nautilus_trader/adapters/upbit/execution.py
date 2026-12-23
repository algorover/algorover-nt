"""Upbit KRW and USDT spot execution.

The client order id is sent as ``identifier`` and is never submitted twice. A lost place
response is resolved by reading that identifier. A second place would open a second
order, and the venue also rejects a reused identifier. Position reports stay empty so a
stop does not sell coins that were already in the wallet.
"""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.upbit.config import UpbitExecClientConfig
from nautilus_trader.adapters.upbit.constants import MIN_TOTAL_KRW
from nautilus_trader.adapters.upbit.constants import MIN_TOTAL_USDT
from nautilus_trader.adapters.upbit.constants import UPBIT_PRIVATE_WS_URL
from nautilus_trader.adapters.upbit.constants import UPBIT_VENUE
from nautilus_trader.adapters.upbit.http import UpbitHttpClient
from nautilus_trader.adapters.upbit.http import UpbitRequestError
from nautilus_trader.adapters.upbit.http import UpbitTransportError
from nautilus_trader.adapters.upbit.parsing import balance_amounts
from nautilus_trader.adapters.upbit.parsing import cash_rows
from nautilus_trader.adapters.upbit.parsing import currency
from nautilus_trader.adapters.upbit.parsing import event_ns
from nautilus_trader.adapters.upbit.parsing import on_tick
from nautilus_trader.adapters.upbit.parsing import quote_tick
from nautilus_trader.adapters.upbit.parsing import order_quantities
from nautilus_trader.adapters.upbit.parsing import order_side
from nautilus_trader.adapters.upbit.parsing import order_status
from nautilus_trader.adapters.upbit.parsing import plain_decimal
from nautilus_trader.adapters.upbit.parsing import side_name
from nautilus_trader.adapters.upbit.parsing import trade_fees
from nautilus_trader.adapters.upbit.parsing import trade_rows
from nautilus_trader.adapters.upbit.providers import UpbitInstrumentProvider
from nautilus_trader.adapters.upbit.symbol import instrument_id_from_market
from nautilus_trader.adapters.upbit.symbol import market_from_instrument_id
from nautilus_trader.adapters.upbit.symbol import split_market
from nautilus_trader.adapters.upbit.websocket import UpbitWebSocketClient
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
from nautilus_trader.model.enums import PriceType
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
_MIN_TOTAL = {"KRW": Decimal(MIN_TOTAL_KRW), "USDT": Decimal(MIN_TOTAL_USDT)}
_SIZE_STEP = Decimal("0.00000001")
# Detail rows of closed orders kept for fill reports. A closed order's trades no longer change.
_CLOSED_DETAILS = 2048


class UpbitExecutionClient(LiveExecutionClient):
    """Spot cash account. One net wallet per currency; there is no position to reduce."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: UpbitHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: UpbitInstrumentProvider,
        config: UpbitExecClientConfig,
        name: str | None = None,
        websocket_client: UpbitWebSocketClient | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or UPBIT_VENUE.value),
            venue=UPBIT_VENUE,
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
        self._sent: set[ClientOrderId] = set()
        self._unresolved: set[ClientOrderId] = set()
        self._seen_trades: set[str] = set()
        self._trade_counts: dict[str, int] = {}
        self._closed_details: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._poll_task: asyncio.Task[None] | None = None
        self._private_ok = False
        self._ws = websocket_client or UpbitWebSocketClient(
            loop=loop,
            url=UPBIT_PRIVATE_WS_URL,
            handler=self._on_private_message,
            proxy_url=config.proxy_url,
            logger=self._log,
            headers=lambda: [("Authorization", self._http.authorization_header())],
        )
        self._set_account_id(AccountId(f"{name or UPBIT_VENUE.value}-master"))

    @property
    def instrument_provider(self) -> UpbitInstrumentProvider:
        return self._instrument_provider

    @property
    def opening_health_ok(self) -> bool:
        return self._private_ok

    async def _connect(self) -> None:
        if not self._http.has_credentials:
            raise RuntimeError("Upbit execution requires api_key and api_secret")
        await self._instrument_provider.initialize()
        await self._update_account_state()
        self._private_ok = True
        try:
            await self._ws.subscribe_my_order()
            await self._ws.connect()
        except Exception as exc:
            self._log.warning(f"Upbit private order stream is not connected; orders will be polled: {exc}")
        self._poll_task = self.create_task(self._poll_loop())

    async def _disconnect(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            self._poll_task = None
        await self._ws.disconnect()

    async def _query_account(self, command: QueryAccount) -> None:
        del command
        await self._update_account_state()

    async def _submit_order(self, command: SubmitOrder) -> None:
        order = command.order
        if order.is_closed:
            self._log.warning(f"Cannot submit already closed order: {order}")
            return
        if order.client_order_id in self._sent:
            await self._recover_sent(order)
            return
        refusal = self._refusal(order)
        if refusal is not None:
            self._deny(order, refusal)
            return
        instrument = self._instrument(order.instrument_id)
        if instrument is None:
            self._deny(order, f"Upbit instrument {order.instrument_id} is not loaded")
            return
        self._sent.add(order.client_order_id)
        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        params = self._place_params(order)
        try:
            placed = await asyncio.to_thread(self._http.place_order_blocking, params)
        except UpbitRequestError as exc:
            if exc.status and "identifier" in exc.status:
                await self._recover_sent(order)
                return
            self._reject(order, str(exc))
            return
        except UpbitTransportError as exc:
            self._log.warning(f"Upbit order {order.client_order_id} result is unknown: {exc}")
            self._unresolved.add(order.client_order_id)
            await self._recover_sent(order)
            return
        self._accept(order, VenueOrderId(str(placed["uuid"])))
        await self._apply_order(placed)

    async def _recover_sent(self, order: Order) -> None:
        """Read the identifier. Do not place again."""
        self._unresolved.add(order.client_order_id)
        try:
            found = await asyncio.to_thread(self._http.order_blocking, identifier=order.client_order_id.value)
        except (UpbitRequestError, UpbitTransportError) as exc:
            self._log.error(f"Upbit order {order.client_order_id} remains unresolved: {exc}")
            return
        if found is None:
            self._log.error(
                f"Upbit order {order.client_order_id} remains submitted: "
                "the identifier is not on the venue yet",
            )
            return
        self._accept(order, VenueOrderId(str(found["uuid"])))
        await self._apply_order(found)

    async def _submit_order_list(self, command: SubmitOrderList) -> None:
        for order in command.order_list.orders:
            self._deny(order, "Upbit does not accept order lists")

    async def _modify_order(self, command: ModifyOrder) -> None:
        self.generate_order_modify_rejected(
            strategy_id=command.strategy_id,
            instrument_id=command.instrument_id,
            client_order_id=command.client_order_id,
            venue_order_id=command.venue_order_id,
            reason="Upbit orders cannot be amended in place",
            ts_event=self._clock.timestamp_ns(),
        )

    async def _cancel_order(self, command: CancelOrder) -> None:
        await self._cancel(command.strategy_id, command.instrument_id, command.client_order_id, command.venue_order_id)

    async def _batch_cancel_orders(self, command: BatchCancelOrders) -> None:
        for cancel in command.cancels:
            await self._cancel_order(cancel)

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        for order in self._cache.orders_open(
            venue=UPBIT_VENUE,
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
                "Upbit cancel needs a venue order id; the place result is still unknown",
            )
            return
        try:
            payload = await asyncio.to_thread(self._http.cancel_blocking, uuid_value=venue_order_id.value)
        except UpbitRequestError as exc:
            self._cancel_rejected(strategy_id, instrument_id, client_order_id, venue_order_id, str(exc))
            return
        except UpbitTransportError as exc:
            self._log.warning(f"Upbit cancel of {client_order_id} result is unknown: {exc}")
            return
        await self._apply_order(payload)

    async def _update_account_state(self) -> None:
        accounts = await asyncio.to_thread(self._http.accounts_blocking)
        balances = []
        for code, free, locked in cash_rows(accounts):
            total, locked_q, free_q = balance_amounts(free, locked, code)
            unit = currency(code)
            balances.append(AccountBalance(
                total=Money(total, unit),
                locked=Money(locked_q, unit),
                free=Money(free_q, unit),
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
                await self._poll_orders()
                await self._update_account_state()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._log.warning(f"Upbit order poll failed: {exc}")

    async def _poll_orders(self) -> None:
        for client_order_id in list(self._unresolved):
            cached = self._cache.order(client_order_id)
            if cached is not None and not cached.is_closed:
                await self._recover_sent(cached)
        rows = await asyncio.to_thread(self._http.open_orders_blocking)
        open_ids = {str(row.get("uuid") or "") for row in rows}
        for row in rows:
            count = int(row.get("trades_count") or 0)
            venue_id = str(row.get("uuid") or "")
            if count > self._trade_counts.get(venue_id, 0):
                await self._refresh(venue_id)
            else:
                self._remember(row)
        for order in self._cache.orders_open(venue=UPBIT_VENUE):
            venue_order_id = order.venue_order_id or self._venue_ids.get(order.client_order_id)
            if venue_order_id is None or venue_order_id.value in open_ids:
                continue
            await self._refresh(venue_order_id.value)

    def _on_private_message(self, message: dict[str, Any]) -> None:
        if message.get("type") != "myOrder":
            return
        venue_id = str(message.get("uuid") or "")
        if not venue_id:
            return
        self._loop.call_soon_threadsafe(lambda: self.create_task(self._refresh(venue_id)))

    async def _refresh(self, venue_id: str) -> None:
        try:
            row = await asyncio.to_thread(self._http.order_blocking, uuid_value=venue_id)
        except (UpbitRequestError, UpbitTransportError) as exc:
            self._log.warning(f"Cannot read Upbit order {venue_id}: {exc}")
            return
        if row is not None:
            await self._apply_order(row)

    async def generate_order_status_report(self, command: GenerateOrderStatusReport) -> OrderStatusReport | None:
        client_order_id = command.client_order_id
        if client_order_id is not None and client_order_id in self._unresolved:
            await self._recover_sent_id(client_order_id)
            if client_order_id in self._unresolved:
                raise UpbitTransportError(f"Upbit order {client_order_id} place result is still unknown")
        venue_order_id = command.venue_order_id
        if venue_order_id is None and client_order_id is not None:
            venue_order_id = self._venue_ids.get(client_order_id)
        try:
            if venue_order_id is not None:
                row = await asyncio.to_thread(self._http.order_blocking, uuid_value=venue_order_id.value)
            elif client_order_id is not None:
                row = await asyncio.to_thread(self._http.order_blocking, identifier=client_order_id.value)
            else:
                return None
        except UpbitTransportError:
            raise
        except UpbitRequestError as exc:
            self._log.error(f"Cannot query Upbit order: {exc}")
            raise
        if row is None:
            return None
        return self._order_report(row)

    async def _recover_sent_id(self, client_order_id: ClientOrderId) -> None:
        cached = self._cache.order(client_order_id)
        if cached is not None:
            await self._recover_sent(cached)

    async def generate_order_status_reports(self, command: GenerateOrderStatusReports) -> list[OrderStatusReport]:
        """Open orders, and with ``open_only=False`` and a start the loaded markets' closed orders in the window.

        A closed order is in the window when it was placed or traded there. The closed lists come in whole
        pages, so older orders on the same page are dropped here: reported, an order the cache does not know
        is claimed as external by the instrument's strategy, which then holds a position it never traded.
        Without a start the closed lists would be paged back through all history; those orders are closed,
        so the report stays open orders only rather than failing on the page limit.
        """
        try:
            rows = await asyncio.to_thread(self._http.open_orders_blocking)
        except (UpbitRequestError, UpbitTransportError) as exc:
            self._log.error(f"Cannot query Upbit open orders: {exc}")
            raise
        markets = self._markets(command.instrument_id)
        if not command.open_only and command.start is not None:
            start_ns = _ns(command.start)
            for market in markets:
                for state in ("done", "cancel"):
                    for row in await self._closed_rows(market, state, start_ns):
                        if await self._active_since(row, start_ns):
                            rows.append(row)
        reports: dict[str, OrderStatusReport] = {}
        for row in rows:
            market = str(row.get("market") or "")
            if not market.startswith(("KRW-", "USDT-")):
                continue
            if command.instrument_id is not None and market not in markets:
                continue
            report = self._order_report(row)
            if report is not None:
                reports.setdefault(report.venue_order_id.value, report)
        return sorted(reports.values(), key=lambda report: report.ts_accepted)

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        if command.venue_order_id is not None:
            row = await asyncio.to_thread(self._http.order_blocking, uuid_value=command.venue_order_id.value)
            if row is None:
                return []
            return self._fill_reports(row)
        # No instrument is an account-wide request (the mass status and the runtime snapshot send one):
        # it covers every loaded market, not none of them. Unbounded, it would page every market's whole
        # closed history, so it then reads the open orders' trades only.
        markets = self._markets(command.instrument_id)
        reports: list[FillReport] = []
        if command.instrument_id is not None or command.start is not None:
            for market in markets:
                for state in ("done", "cancel"):
                    reports.extend(await self._closed_fills(market, state, command))
        reports.extend(await self._open_fills(set(markets), command))
        unique = {report.trade_id.value: report for report in reports}
        return sorted(unique.values(), key=lambda report: report.ts_event)

    def _markets(self, instrument_id: InstrumentId | None) -> list[str]:
        if instrument_id is not None:
            return [market_from_instrument_id(instrument_id)]
        return sorted({
            market_from_instrument_id(instrument.id)
            for instrument in self._instrument_provider.list_all()
            if isinstance(instrument, CurrencyPair)
        })

    async def _open_fills(self, markets: set[str], command: GenerateFillReports) -> list[FillReport]:
        """Trades of still-open orders. A partly filled resting order is in no closed list yet."""
        if not markets:
            return []
        try:
            rows = await asyncio.to_thread(self._http.open_orders_blocking)
        except (UpbitRequestError, UpbitTransportError) as exc:
            self._log.error(f"Cannot query Upbit open orders: {exc}")
            raise
        start_ns, end_ns = _ns(command.start), _ns(command.end)
        reports: list[FillReport] = []
        for row in rows:
            if str(row.get("market") or "") not in markets or int(row.get("trades_count") or 0) <= 0:
                continue
            detail = await asyncio.to_thread(self._http.order_blocking, uuid_value=str(row.get("uuid")))
            if detail is None:
                continue  # closed since the list was read; the closed list has it next time
            reports.extend(
                report for report in self._fill_reports(detail) if _within(report.ts_event, start_ns, end_ns)
            )
        return reports

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        del command
        return []

    async def _closed_fills(self, market: str, state: str, command: GenerateFillReports) -> list[FillReport]:
        start_ns, end_ns = _ns(command.start), _ns(command.end)
        reports: list[FillReport] = []
        for row in await self._closed_rows(market, state, start_ns):
            if int(row.get("trades_count") or 0) <= 0:
                continue
            detail = await self._closed_detail(str(row.get("uuid") or ""))
            reports.extend(
                report for report in self._fill_reports(detail) if _within(report.ts_event, start_ns, end_ns)
            )
        return reports

    async def _closed_rows(self, market: str, state: str, start_ns: int | None) -> list[dict[str, Any]]:
        """Closed orders newest first, down to the first page that reaches back before ``start_ns``."""
        found: list[dict[str, Any]] = []
        seen: set[str] = set()
        for page in range(1, 21):
            try:
                rows = await asyncio.to_thread(self._http.closed_orders_blocking, market, state, page=page)
            except (UpbitRequestError, UpbitTransportError) as exc:
                self._log.error(f"Cannot query Upbit {state} orders for {market}: {exc}")
                raise
            fresh = [row for row in rows if str(row.get("uuid") or "") not in seen]
            if rows and not fresh:
                raise UpbitRequestError(f"Upbit {state} order page {page} for {market} repeated")
            oldest = None
            for row in fresh:
                seen.add(str(row.get("uuid") or ""))
                created = event_ns(row.get("created_at"))
                oldest = created if oldest is None else min(oldest, created)
                found.append(row)
            if len(rows) < 100:
                return found
            if start_ns is not None and oldest is not None and oldest < start_ns:
                return found
        raise UpbitRequestError(f"Upbit {state} orders for {market} did not finish within the page limit")

    async def _active_since(self, row: dict[str, Any], start_ns: int) -> bool:
        """Placed at or after ``start_ns``, or traded then. The list has no close time, so a resting order
        placed earlier and filled in the window is judged by its trades (the same detail the fill reports
        read, cached). One placed earlier and closed without a trade is left out: when it closed is unknown,
        and closed it holds nothing."""
        if event_ns(row.get("created_at")) >= start_ns:
            return True
        if int(row.get("trades_count") or 0) <= 0:
            return False
        detail = await self._closed_detail(str(row.get("uuid") or ""))
        return any(event_ns(trade.get("created_at")) >= start_ns for trade in detail.get("trades") or [])

    async def _closed_detail(self, venue_id: str) -> dict[str, Any]:
        """A closed order with its trades. Read once: the runtime asks for the same window every minute."""
        cached = self._closed_details.get(venue_id)
        if cached is not None:
            self._closed_details.move_to_end(venue_id)
            return cached
        detail = await asyncio.to_thread(self._http.order_blocking, uuid_value=venue_id)
        if detail is None:
            raise UpbitRequestError(f"Upbit closed order {venue_id} disappeared before its trades were read")
        if str(detail.get("state") or "").lower() in {"done", "cancel"}:
            self._closed_details[venue_id] = detail
            while len(self._closed_details) > _CLOSED_DETAILS:
                self._closed_details.popitem(last=False)
        return detail

    async def _apply_order(self, row: dict[str, Any]) -> None:
        venue_order_id = VenueOrderId(str(row.get("uuid") or ""))
        if not venue_order_id.value:
            return
        self._remember(row)
        client_order_id = self._client_ids.get(venue_order_id) or _client_id(row.get("identifier"))
        try:
            fills = self._fill_reports(row)
        except ValueError as exc:
            self._log.error(str(exc))
            return
        # A trade of our order that cannot be applied yet (the cache has not loaded the order) is not
        # consumed, and neither is the trade count, so the next poll reads the order again.
        deferred = False
        for report in fills:
            if report.trade_id.value in self._seen_trades:
                continue
            owner = client_order_id or report.client_order_id
            if owner is None:
                self._seen_trades.add(report.trade_id.value)  # no identifier: not placed through this client
                continue
            order = self._cache.order(owner)
            if order is None:
                deferred = True
                continue
            if order.is_closed:
                self._seen_trades.add(report.trade_id.value)
                continue
            instrument = self._instrument(order.instrument_id)
            if instrument is None:
                deferred = True
                continue
            self._seen_trades.add(report.trade_id.value)
            self.generate_order_filled(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=owner,
                venue_order_id=venue_order_id,
                venue_position_id=None,
                trade_id=report.trade_id,
                order_side=order.side,
                order_type=order.order_type,
                last_qty=report.last_qty,
                last_px=report.last_px,
                quote_currency=instrument.quote_currency,
                commission=report.commission,
                liquidity_side=report.liquidity_side,
                ts_event=report.ts_event,
            )
        if not deferred:
            self._trade_counts[venue_order_id.value] = int(row.get("trades_count") or 0)
        cached_id = client_order_id or self._client_ids.get(venue_order_id)
        cached = self._cache.order(cached_id) if cached_id is not None else None
        if cached is None or not cached.is_open:
            return
        if str(row.get("state") or "").lower() != "cancel":
            return
        self.generate_order_canceled(
            strategy_id=cached.strategy_id,
            instrument_id=cached.instrument_id,
            client_order_id=cached.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    def _fill_reports(self, row: dict[str, Any]) -> list[FillReport]:
        try:
            instrument_id = instrument_id_from_market(str(row.get("market") or ""))
        except ValueError:
            return []
        instrument = self._instrument(instrument_id)
        if instrument is None:
            return []
        side = order_side(str(row.get("side") or "bid"))
        venue_order_id = VenueOrderId(str(row["uuid"]))
        client_order_id = self._client_ids.get(venue_order_id) or _client_id(row.get("identifier"))
        quote = instrument.quote_currency
        reports = []
        trades = trade_rows(row)
        for trade, fee in zip(trades, trade_fees(row, trades), strict=True):
            volume = Decimal(str(trade.get("volume") or "0"))
            price = str(trade.get("price") or "0")
            trade_uuid = str(trade.get("uuid") or "")
            if volume <= 0 or not trade_uuid:
                continue
            reports.append(FillReport(
                account_id=self.account_id,
                instrument_id=instrument.id,
                venue_order_id=venue_order_id,
                trade_id=TradeId(trade_uuid),
                order_side=side,
                last_qty=instrument.make_qty(volume),
                last_px=instrument.make_price(price),
                commission=_money(fee, quote.code),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                report_id=UUID4(),
                ts_event=event_ns(trade.get("created_at")) or self._clock.timestamp_ns(),
                ts_init=self._clock.timestamp_ns(),
                client_order_id=client_order_id,
            ))
        return sorted(reports, key=lambda report: report.ts_event)

    def _order_report(self, row: dict[str, Any]) -> OrderStatusReport | None:
        market = str(row.get("market") or "")
        if not market.startswith(("KRW-", "USDT-")):
            return None
        try:
            instrument = self._instrument(instrument_id_from_market(market))
        except ValueError:
            return None
        if instrument is None:
            return None
        quantity, _remaining, filled, price_text = order_quantities(row)
        if quantity <= 0:
            return None
        try:
            side = order_side(str(row.get("side") or ""))
        except ValueError:
            return None
        status = order_status(str(row.get("state") or ""), _remaining, filled)
        price = instrument.make_price(price_text) if price_text else None
        venue_order_id = VenueOrderId(str(row["uuid"]))
        client_order_id = self._client_ids.get(venue_order_id) or _client_id(row.get("identifier"))
        now = self._clock.timestamp_ns()
        accepted = event_ns(row.get("created_at")) or now
        order_type = OrderType.LIMIT if price is not None else OrderType.MARKET
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=instrument.id,
            venue_order_id=venue_order_id,
            client_order_id=client_order_id,
            order_side=side,
            order_type=order_type,
            time_in_force=_time_in_force(row.get("time_in_force")),
            order_status=status,
            quantity=instrument.make_qty(quantity),
            filled_qty=instrument.make_qty(filled),
            report_id=UUID4(),
            ts_accepted=accepted,
            ts_last=accepted,
            ts_init=now,
            price=price,
        )

    def _remember(self, row: dict[str, Any]) -> None:
        venue_order_id = VenueOrderId(str(row.get("uuid") or ""))
        client_order_id = _client_id(row.get("identifier"))
        if not venue_order_id.value or client_order_id is None:
            return
        self._client_ids[venue_order_id] = client_order_id
        self._venue_ids[client_order_id] = venue_order_id
        self._unresolved.discard(client_order_id)

    def _accept(self, order: Order, venue_order_id: VenueOrderId) -> None:
        self._client_ids[venue_order_id] = order.client_order_id
        self._venue_ids[order.client_order_id] = venue_order_id
        self._unresolved.discard(order.client_order_id)
        if order.venue_order_id == venue_order_id or order.is_closed:
            return
        self.generate_order_accepted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            venue_order_id=venue_order_id,
            ts_event=self._clock.timestamp_ns(),
        )

    def _place_params(self, order: Order) -> dict[str, str]:
        params = {
            "market": market_from_instrument_id(order.instrument_id),
            "side": side_name(order.side),
            "identifier": order.client_order_id.value,
        }
        if order.order_type == OrderType.MARKET:
            params["ord_type"] = "market"
            params["volume"] = plain_decimal(order.quantity.as_decimal())
            return params
        params["ord_type"] = "limit"
        params["volume"] = plain_decimal(order.quantity.as_decimal())
        params["price"] = plain_decimal(order.price.as_decimal())
        if getattr(order, "is_post_only", False):
            params["time_in_force"] = "post_only"
        elif order.time_in_force == TimeInForce.IOC:
            params["time_in_force"] = "ioc"
        elif order.time_in_force == TimeInForce.FOK:
            params["time_in_force"] = "fok"
        return params

    def _refusal(self, order: Order) -> str | None:
        # CASH cannot borrow base currency: UPBIT enforces available wallet balance on
        # sells. Retain the local marker for Nautilus risk accounting; _place_params
        # deliberately sends an ordinary spot sell without a reduce_only field.
        if order.is_reduce_only and order.side != OrderSide.SELL:
            return "Upbit reduce-only orders must sell spot holdings"
        post_only = bool(getattr(order, "is_post_only", False))
        if post_only and order.time_in_force in {TimeInForce.IOC, TimeInForce.FOK}:
            return "Upbit post-only cannot be combined with IOC or FOK"
        if order.order_type == OrderType.LIMIT:
            if order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}:
                return "Upbit limit orders are GTC, IOC, FOK, or post-only"
            price = order.price.as_decimal()
            quantity = order.quantity.as_decimal()
            _base, quote = split_market(market_from_instrument_id(order.instrument_id))
            if quantity <= 0 or quantity % _SIZE_STEP != 0:
                return "Upbit order size must be a positive multiple of 0.00000001"
            if quote not in _MIN_TOTAL:
                return f"Upbit does not trade {quote} markets"
            if not on_tick(price, quote):
                return f"Upbit price {plain_decimal(price)} is not a multiple of the {quote_tick(quote, price)} {quote} tick"
            minimum = _MIN_TOTAL[quote]
            if price * quantity < minimum:
                return f"Upbit order notional is below {plain_decimal(minimum)} {quote}"
            return None
        if order.order_type == OrderType.MARKET and order.side == OrderSide.SELL:
            if order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}:
                return "Upbit market sells are immediate"
            if post_only:
                return "Upbit market orders cannot be post-only"
            return self._market_sell_below_minimum(order)
        if order.order_type == OrderType.MARKET:
            return "Upbit market buy spends the quote currency, not base quantity; send a limit order"
        return f"Upbit does not accept {order_type_to_str(order.order_type)} orders"

    def _market_sell_below_minimum(self, order: Order) -> str | None:
        """Why a market sell is under the venue minimum at the latest known price, or None.

        Upbit values a market sell at quantity times the best bid and refuses it under 5000 KRW
        (0.5 USDT) with ``under_min_total_market_ask`` (V4.1 UP-06, checked on ``/v1/orders/test``
        2026-11-19). The cached best bid is used; without one the last trade price, which is not
        below the bid when the trade hit the ask. With neither the order is sent and the venue decides.
        """
        _base, quote = split_market(market_from_instrument_id(order.instrument_id))
        minimum = _MIN_TOTAL.get(quote)
        source, price = "best bid", self._cache.price(order.instrument_id, PriceType.BID)
        if price is None:
            source, price = "last trade price", self._cache.price(order.instrument_id, PriceType.LAST)
        if minimum is None or price is None:
            return None
        if order.quantity.as_decimal() * price.as_decimal() < minimum:
            return (f"Upbit market sell value is below {plain_decimal(minimum)} {quote} "
                    f"at the {source} {plain_decimal(price.as_decimal())}")
        return None

    def _deny(self, order: Order, reason: str) -> None:
        self._log.error(f"Cannot submit Upbit order {order.client_order_id}: {reason}")
        self.generate_order_denied(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _reject(self, order: Order, reason: str) -> None:
        self._log.error(f"Upbit rejected order {order.client_order_id}: {reason}")
        self._unresolved.discard(order.client_order_id)
        self.generate_order_rejected(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            reason=reason,
            ts_event=self._clock.timestamp_ns(),
        )

    def _cancel_rejected(self, strategy_id, instrument_id, client_order_id, venue_order_id, reason: str) -> None:
        self._log.warning(f"Upbit cancel of {client_order_id} refused: {reason}")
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


def _client_id(value: Any) -> ClientOrderId | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return ClientOrderId(text)
    except Exception:
        return None


def _ns(moment: Any) -> int | None:
    return int(moment.timestamp() * 1_000_000_000) if moment is not None else None


def _within(ts_event: int, start_ns: int | None, end_ns: int | None) -> bool:
    return (start_ns is None or ts_event >= start_ns) and (end_ns is None or ts_event <= end_ns)


def _time_in_force(value: Any) -> TimeInForce:
    text = str(value or "").strip().lower()
    if text == "ioc":
        return TimeInForce.IOC
    if text == "fok":
        return TimeInForce.FOK
    return TimeInForce.GTC


def _money(amount: Decimal, code: str) -> Money:
    unit = currency(code)
    quantum = Decimal(1).scaleb(-unit.precision)
    return Money(amount.quantize(quantum), unit)
