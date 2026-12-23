"""Longbridge live execution client for HK and US equities."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.longbridge.config import LongbridgeExecClientConfig
from nautilus_trader.adapters.longbridge.constants import LONGBRIDGE_VENUE
from nautilus_trader.adapters.longbridge.enums import parse_order_status
from nautilus_trader.adapters.longbridge.parsing import FillDeduplicator
from nautilus_trader.adapters.longbridge.parsing import PriceTier
from nautilus_trader.adapters.longbridge.parsing import account_balances_from_response
from nautilus_trader.adapters.longbridge.parsing import client_order_id_from_remark
from nautilus_trader.adapters.longbridge.parsing import client_order_remark
from nautilus_trader.adapters.longbridge.parsing import client_request_id
from nautilus_trader.adapters.longbridge.parsing import datetime_to_ns
from nautilus_trader.adapters.longbridge.parsing import fill_report_from_execution
from nautilus_trader.adapters.longbridge.parsing import order_status_report_from_order
from nautilus_trader.adapters.longbridge.parsing import position_reports_from_response
from nautilus_trader.adapters.longbridge.parsing import validate_limit_price
from nautilus_trader.adapters.longbridge.sdk import LongbridgeTradeClient
from nautilus_trader.adapters.longbridge.symbol import parse_longbridge_instrument_id
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.execution.messages import CancelAllOrders
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReport
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.execution.messages import GeneratePositionStatusReports
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.execution.messages import SubmitOrder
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
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import Instrument
from nautilus_trader.model.objects import Money
from nautilus_trader.model.orders import Order


_ORDER_TYPES = {OrderType.LIMIT: "LO", OrderType.MARKET: "MO"}
_ORDER_SIDES = {OrderSide.BUY: "Buy", OrderSide.SELL: "Sell"}
_TIME_IN_FORCE = {TimeInForce.DAY: "Day", TimeInForce.GTC: "GoodTilCanceled"}
_OPEN_ORDER_STATUSES = {
    OrderStatus.SUBMITTED,
    OrderStatus.ACCEPTED,
    OrderStatus.PENDING_UPDATE,
    OrderStatus.PENDING_CANCEL,
    OrderStatus.PARTIALLY_FILLED,
}


def _value(payload: Any, name: str, default: Any = None) -> Any:
    if isinstance(payload, dict):
        return payload.get(name, default)
    return getattr(payload, name, default)


class LongbridgeExecutionClient(LiveExecutionClient):
    """Execute stock orders with multi-currency account and reconciliation support."""

    def __init__(
        self,
        loop: Any,
        client: LongbridgeTradeClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: Any,
        config: LongbridgeExecClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or LONGBRIDGE_VENUE.value),
            venue=LONGBRIDGE_VENUE,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN,
            base_currency=None,
            instrument_provider=instrument_provider,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        self._client = client
        self._config = config
        self._fills = FillDeduplicator()
        self._set_account_id(AccountId(f"{name or LONGBRIDGE_VENUE.value}-master"))

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        self._client.set_on_order_changed(self._on_order_changed)
        await self._client.subscribe_private()
        await self._update_account_state()

    async def _disconnect(self) -> None:
        await self._client.unsubscribe_private()

    def _find_instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        return self._cache.instrument(instrument_id) or self._instrument_provider.find(
            instrument_id
        )

    def _native_symbol(self, instrument_id: InstrumentId) -> str:
        code, market = parse_longbridge_instrument_id(instrument_id)
        return f"{code}.{market}"

    async def _update_account_state(self) -> None:
        accounts = await self._client.account_balance()
        if len(accounts) != 1:
            raise ValueError(
                f"Longbridge returned {len(accounts)} account balance channels; expected one",
            )
        self.generate_account_state(
            balances=account_balances_from_response(accounts[0]),
            margins=[],
            reported=True,
            ts_event=self._clock.timestamp_ns(),
        )

    def _validate_order(self, order: Order) -> str | None:
        if order.order_type not in _ORDER_TYPES:
            return f"UNSUPPORTED_ORDER_TYPE: {order.type_string()}"
        if order.time_in_force not in _TIME_IN_FORCE:
            return f"UNSUPPORTED_TIME_IN_FORCE: {order.time_in_force}"
        instrument = self._find_instrument(order.instrument_id)
        if instrument is None:
            return f"UNKNOWN_INSTRUMENT: {order.instrument_id}"
        if instrument.lot_size is not None:
            lot = instrument.lot_size.as_decimal()
            if order.quantity.as_decimal() % lot != 0:
                return f"QUANTITY_NOT_ALIGNED_TO_LOT_SIZE: {lot}"
        if order.order_type == OrderType.LIMIT:
            if not order.has_price:
                return "LIMIT_PRICE_REQUIRED"
            tiers = tuple(
                PriceTier(
                    start=Decimal(row["start"]),
                    end=Decimal(row["end"]),
                    increment=Decimal(row["increment"]),
                )
                for row in instrument.info.get("price_tiers", ())
            )
            if tiers:
                try:
                    validate_limit_price(order.price.as_decimal(), tiers)
                except ValueError as exc:
                    return f"INVALID_LIMIT_PRICE: {exc}"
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

        self.generate_order_submitted(
            strategy_id=order.strategy_id,
            instrument_id=order.instrument_id,
            client_order_id=order.client_order_id,
            ts_event=self._clock.timestamp_ns(),
        )
        remark = client_order_remark(order.client_order_id)
        try:
            response = await self._client.submit_order(
                symbol=self._native_symbol(order.instrument_id),
                order_type=_ORDER_TYPES[order.order_type],
                side=_ORDER_SIDES[order.side],
                quantity=order.quantity.as_decimal(),
                time_in_force=_TIME_IN_FORCE[order.time_in_force],
                price=order.price.as_decimal() if order.has_price else None,
                remark=remark,
                request_id=client_request_id(order.client_order_id),
            )
        except Exception as exc:
            recovered = await self._recover_submit(remark)
            if recovered is None:
                self._log.error(
                    f"Longbridge submit result is uncertain for {order.client_order_id}: {exc}; "
                    "not retrying until reconciliation",
                )
                return
            response = recovered

        recovered_status = _value(response, "status")
        if (
            recovered_status is not None
            and parse_order_status(recovered_status) == OrderStatus.REJECTED
        ):
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                reason=str(_value(response, "msg", "Longbridge rejected order")),
                ts_event=self._clock.timestamp_ns(),
            )
            return
        venue_order_id = VenueOrderId(str(_value(response, "order_id")))
        indexed = self._cache.venue_order_id(order.client_order_id)
        if indexed is None:
            self.generate_order_accepted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=venue_order_id,
                ts_event=self._clock.timestamp_ns(),
            )
        elif indexed != venue_order_id:
            self._log.error(
                f"Longbridge order identity conflict for {order.client_order_id}: "
                f"push={indexed}, response={venue_order_id}",
            )

    async def _recover_submit(self, remark: str) -> Any | None:
        try:
            orders = await self._client.today_orders()
        except Exception as exc:
            self._log.error(f"Longbridge uncertain submit reconciliation failed: {exc}")
            return None
        matches = [row for row in orders if _value(row, "remark") == remark]
        if len(matches) > 1:
            self._log.error(f"Longbridge submit reconciliation found duplicate remark {remark}")
            return None
        return matches[0] if matches else None

    async def _modify_order(self, command: ModifyOrder) -> None:
        order = self._cache.order(command.client_order_id)
        if order is None or order.venue_order_id is None:
            self._log.error(
                f"Cannot modify Longbridge order {command.client_order_id}: not indexed"
            )
            return
        instrument = self._find_instrument(order.instrument_id)
        price = command.price or order.price
        quantity = command.quantity or order.quantity
        if instrument is not None and price is not None:
            tiers = tuple(
                PriceTier(Decimal(r["start"]), Decimal(r["end"]), Decimal(r["increment"]))
                for r in instrument.info.get("price_tiers", ())
            )
            try:
                if tiers:
                    validate_limit_price(price.as_decimal(), tiers)
            except ValueError as exc:
                self.generate_order_modify_rejected(
                    strategy_id=order.strategy_id,
                    instrument_id=order.instrument_id,
                    client_order_id=order.client_order_id,
                    venue_order_id=order.venue_order_id,
                    reason=f"INVALID_LIMIT_PRICE: {exc}",
                    ts_event=self._clock.timestamp_ns(),
                )
                return
        try:
            await self._client.replace_order(
                order.venue_order_id.value,
                quantity=quantity.as_decimal(),
                price=price.as_decimal() if price is not None else None,
                remark=client_order_remark(order.client_order_id),
            )
        except Exception as exc:
            self.generate_order_modify_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=order.client_order_id,
                venue_order_id=order.venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _cancel_order(self, command: CancelOrder) -> None:
        order = self._cache.order(command.client_order_id)
        venue_order_id = command.venue_order_id or (order.venue_order_id if order else None)
        if venue_order_id is None:
            self._log.error(
                f"Cannot cancel Longbridge order {command.client_order_id}: not indexed"
            )
            return
        try:
            await self._client.cancel_order(venue_order_id.value)
        except Exception as exc:
            self.generate_order_cancel_rejected(
                strategy_id=command.strategy_id,
                instrument_id=command.instrument_id,
                client_order_id=command.client_order_id,
                venue_order_id=venue_order_id,
                reason=str(exc),
                ts_event=self._clock.timestamp_ns(),
            )

    async def _cancel_all_orders(self, command: CancelAllOrders) -> None:
        for order in self._cache.orders_open(
            venue=self.venue,
            instrument_id=command.instrument_id,
            strategy_id=command.strategy_id,
            side=command.order_side,
        ):
            await self._client.cancel_order(order.venue_order_id.value)

    async def _on_order_changed(self, push: Any) -> None:
        venue_order_id = VenueOrderId(str(_value(push, "order_id")))
        client_order_id = self._cache.client_order_id(venue_order_id)
        client_order_id = client_order_id or client_order_id_from_remark(_value(push, "remark"))
        if client_order_id is None:
            return
        order = self._cache.order(client_order_id)
        if order is None:
            return
        ts_event = datetime_to_ns(_value(push, "updated_at"), fallback=self._clock.timestamp_ns())
        status = parse_order_status(_value(push, "status"))
        if order.venue_order_id is None and status != OrderStatus.REJECTED:
            self.generate_order_accepted(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                ts_event=ts_event,
            )
        instrument = self._find_instrument(order.instrument_id)
        last_price = _value(push, "last_price")
        fill = self._fills.push_delta(
            str(venue_order_id),
            _value(push, "executed_quantity", 0),
            _value(push, "last_share"),
        )
        if fill is not None and instrument is not None and last_price is not None:
            trade_id, quantity = fill
            self.generate_order_filled(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                venue_position_id=None,
                trade_id=trade_id,
                order_side=order.side,
                order_type=order.order_type,
                last_qty=instrument.make_qty(quantity),
                last_px=instrument.make_price(last_price),
                quote_currency=instrument.quote_currency,
                commission=Money(0, instrument.quote_currency),
                liquidity_side=LiquiditySide.NO_LIQUIDITY_SIDE,
                ts_event=ts_event,
            )
        if status == OrderStatus.REJECTED:
            self.generate_order_rejected(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                reason=str(_value(push, "msg", "Longbridge rejected order")),
                ts_event=ts_event,
            )
        elif status == OrderStatus.CANCELED:
            self.generate_order_canceled(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                ts_event=ts_event,
            )
        elif status == OrderStatus.EXPIRED:
            self.generate_order_expired(
                strategy_id=order.strategy_id,
                instrument_id=order.instrument_id,
                client_order_id=client_order_id,
                venue_order_id=venue_order_id,
                ts_event=ts_event,
            )
        if fill is not None:
            await self._update_account_state()

    async def _load_instrument(self, native: str) -> Instrument:
        instrument_id = InstrumentId.from_str(f"{native}.LONGBRIDGE")
        instrument = self._find_instrument(instrument_id)
        if instrument is None:
            await self._instrument_provider.load_async(instrument_id)
            instrument = self._find_instrument(instrument_id)
        if instrument is None:
            raise ValueError(f"unknown Longbridge instrument {native}")
        return instrument

    async def generate_order_status_report(
        self,
        command: GenerateOrderStatusReport,
    ) -> OrderStatusReport | None:
        rows = await self._client.today_orders(
            order_id=command.venue_order_id.value if command.venue_order_id else None,
        )
        if command.venue_order_id is None and command.client_order_id is not None:
            expected = client_order_remark(command.client_order_id)
            rows = [row for row in rows if _value(row, "remark") == expected]
        if not rows:
            return None
        instrument = await self._load_instrument(str(_value(rows[0], "symbol")).upper())
        return order_status_report_from_order(
            rows[0],
            account_id=self.account_id,
            instrument=instrument,
            ts_init=self._clock.timestamp_ns(),
        )

    async def generate_order_status_reports(
        self,
        command: GenerateOrderStatusReports,
    ) -> list[OrderStatusReport]:
        native = self._native_symbol(command.instrument_id) if command.instrument_id else None
        rows = await self._client.today_orders(symbol=native)
        if command.start is not None:
            rows += await self._client.history_orders(
                symbol=native,
                start_at=command.start,
                end_at=command.end,
            )
        reports: list[OrderStatusReport] = []
        seen: set[str] = set()
        for row in rows:
            order_id = str(_value(row, "order_id"))
            if order_id in seen:
                continue
            seen.add(order_id)
            instrument = await self._load_instrument(str(_value(row, "symbol")).upper())
            report = order_status_report_from_order(
                row,
                account_id=self.account_id,
                instrument=instrument,
                ts_init=self._clock.timestamp_ns(),
            )
            if not command.open_only or report.order_status in _OPEN_ORDER_STATUSES:
                reports.append(report)
        return reports

    async def generate_fill_reports(self, command: GenerateFillReports) -> list[FillReport]:
        order_id = command.venue_order_id.value if command.venue_order_id else None
        executions = await self._client.today_executions(order_id=order_id)
        if command.start is not None:
            executions += await self._client.history_executions(
                symbol=self._native_symbol(command.instrument_id)
                if command.instrument_id
                else None,
                start_at=command.start,
                end_at=command.end,
            )
        orders = await self._client.today_orders()
        if command.start is not None:
            orders += await self._client.history_orders(start_at=command.start, end_at=command.end)
        orders_by_id = {str(_value(row, "order_id")): row for row in orders}
        reports: list[FillReport] = []
        for execution in sorted(
            executions,
            key=lambda row: _value(row, "trade_done_at"),
        ):
            oid = str(_value(execution, "order_id"))
            order = orders_by_id.get(oid)
            if order is None:
                continue
            instrument = await self._load_instrument(str(_value(execution, "symbol")).upper())
            delta = self._fills.historical_delta(
                oid,
                str(_value(execution, "trade_id")),
                _value(execution, "quantity"),
            )
            if delta is None:
                continue
            reports.append(
                fill_report_from_execution(
                    execution,
                    account_id=self.account_id,
                    instrument=instrument,
                    order_side=_value(order, "side"),
                    currency=instrument.quote_currency,
                    ts_init=self._clock.timestamp_ns(),
                    client_order_id=client_order_id_from_remark(_value(order, "remark")),
                    quantity=delta,
                ),
            )
        return reports

    async def generate_position_status_reports(
        self,
        command: GeneratePositionStatusReports,
    ) -> list[PositionStatusReport]:
        symbols = [self._native_symbol(command.instrument_id)] if command.instrument_id else None
        response = await self._client.stock_positions(symbols)
        instruments: dict[str, Instrument] = {}
        for channel in _value(response, "channels", ()) or ():
            for position in _value(channel, "positions", ()) or ():
                native = str(_value(position, "symbol")).upper()
                instruments[native] = await self._load_instrument(native)
        return position_reports_from_response(
            response,
            account_id=self.account_id,
            instruments=instruments,
            ts_init=self._clock.timestamp_ns(),
        )
