"""Alpaca execution client against an in-memory venue. No network, no credentials.

EP-385: Alpaca's DELETE only takes a cancel request. A partly filled order keeps its fills once
canceled, and an order can fill before the cancel lands, so canceled is reported after the fills
and only once Alpaca shows the order canceled.

EP-416: Alpaca returns no fill reports, so reconciliation infers a filled order's fill at the
order report's ``ts_last``. The report carries Alpaca's own times, not the time it was read.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import unittest
from unittest.mock import patch

from nautilus_trader.adapters.alpaca import execution as alpaca_execution
from nautilus_trader.adapters.alpaca.config import AlpacaExecClientConfig
from nautilus_trader.adapters.alpaca.execution import AlpacaExecutionClient
from nautilus_trader.adapters.alpaca.http import AlpacaHttpError
from nautilus_trader.adapters.alpaca.providers import AlpacaInstrumentProvider
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import CancelOrder
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs


GLD = InstrumentId.from_str("GLD:ARCA.ALPACA")
TRADER = TraderId("TESTER-001")
VENUE_ORDER = "61e69015-8549-4bfd-b9c3-01e75843f47d"


def _equity() -> Equity:
    return Equity(
        instrument_id=GLD, raw_symbol=Symbol("GLD"), currency=USD, price_precision=2,
        price_increment=Price.from_str("0.01"), lot_size=Quantity.from_int(1), ts_event=0, ts_init=0,
        min_quantity=Quantity.from_int(1), maker_fee=Decimal(0), taker_fee=Decimal(0),
    )


def _row(status: str, filled: str, avg: str | None = None, **times: str) -> dict:
    return {
        "id": VENUE_ORDER, "client_order_id": "O-PAIR-1", "symbol": "GLD", "side": "buy", "type": "market",
        "time_in_force": "gtc", "qty": "6", "status": status, "filled_qty": filled, "filled_avg_price": avg,
        **times,
    }


class _Venue:
    """The REST calls the execution client makes, answered from memory."""

    def __init__(self) -> None:
        self.reads: list[dict] = []    # successive GET /v2/orders/{id} answers; the last one repeats
        self.delete_error: Exception | None = None
        self.calls: list[tuple[str, str]] = []
        self.listed: list[dict] = []

    async def request(self, method: str, path: str, params=None):
        await asyncio.sleep(0)  # a real request yields to the loop, so concurrent cancels interleave
        self.calls.append((method, path))
        if method == "delete":
            if self.delete_error is not None:
                raise self.delete_error
            return None
        if path == "/v2/account":
            return {"cash": "100000", "equity": "100000"}
        if path == "/v2/orders":
            return list(self.listed)
        if path.startswith("/v2/orders/"):
            return dict(self.reads.pop(0) if len(self.reads) > 1 else self.reads[0])
        raise AssertionError(f"unexpected request {method} {path}")


class _Harness:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.clock = LiveClock()
        self.msgbus = MessageBus(trader_id=TRADER, clock=self.clock)
        self.cache = TestComponentStubs.cache()
        self.venue = _Venue()
        self.events: list = []
        self.msgbus.register(endpoint="ExecEngine.process", handler=self.events.append)
        self.instrument = _equity()
        self.provider = AlpacaInstrumentProvider(client=self.venue)
        self.provider.add(self.instrument)
        self.cache.add_instrument(self.instrument)
        self.client = AlpacaExecutionClient(
            loop=self.loop, client=self.venue, msgbus=self.msgbus, cache=self.cache, clock=self.clock,
            instrument_provider=self.provider, config=AlpacaExecClientConfig(api_key="k", api_secret="s"),
        )
        self.factory = OrderFactory(trader_id=TRADER, strategy_id=StrategyId("S-001"), clock=self.clock)

    def run(self, coroutine):
        return self.loop.run_until_complete(coroutine)

    def close(self) -> None:
        self.loop.close()

    def accepted_buy(self, *, filled: int = 0):
        """A market buy of 6 the venue accepted, with ``filled`` already applied at 100."""
        order = self.factory.market(GLD, OrderSide.BUY, Quantity.from_int(6))
        order.apply(TestEventStubs.order_submitted(order))
        order.apply(TestEventStubs.order_accepted(order, venue_order_id=VenueOrderId(VENUE_ORDER)))
        if filled:
            order.apply(TestEventStubs.order_filled(
                order, self.instrument, trade_id=None, last_qty=Quantity.from_int(filled),
                last_px=Price.from_str("100.00"),
            ))
        order.apply(TestEventStubs.order_pending_cancel(order))
        self.cache.add_order(order)
        return order

    def cancel(self, order, *, times: int = 1) -> None:
        commands = [
            CancelOrder(
                trader_id=TRADER, strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=order.venue_order_id,
                command_id=UUID4(), ts_init=self.clock.timestamp_ns(),
            )
            for _ in range(times)
        ]

        async def cancel_all() -> None:
            await asyncio.gather(*(self.client._cancel_order(command) for command in commands))

        with patch.object(alpaca_execution, "_CANCEL_CONFIRM_DELAYS", (0.0, 0.0, 0.0)):
            self.run(cancel_all())

    def kinds(self) -> list[str]:
        return [type(event).__name__ for event in self.events]

    def fills(self) -> list:
        return [event for event in self.events if type(event).__name__ == "OrderFilled"]


class CancelConfirmationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)

    def test_a_fill_before_the_cancel_landed_is_reported_before_canceled(self) -> None:
        order = self.harness.accepted_buy()
        self.harness.venue.reads = [_row("canceled", "1", "100.25")]
        self.harness.cancel(order)
        self.assertEqual(self.harness.kinds(), ["OrderFilled", "OrderCanceled"])
        fill = self.harness.fills()[0]
        self.assertEqual((fill.last_qty, fill.last_px, str(fill.trade_id)),
                         (Quantity.from_int(1), Price.from_str("100.25"), VENUE_ORDER))

    def test_canceled_waits_until_alpaca_shows_it(self) -> None:
        order = self.harness.accepted_buy()
        self.harness.venue.reads = [_row("pending_cancel", "0"), _row("pending_cancel", "0"), _row("canceled", "0")]
        self.harness.cancel(order)
        self.assertEqual(self.harness.kinds(), ["OrderCanceled"])
        self.assertEqual([call for call in self.harness.venue.calls if call[0] == "get"], [("get", f"/v2/orders/{VENUE_ORDER}")] * 3)

    def test_an_order_alpaca_still_shows_open_is_not_reported_canceled(self) -> None:
        order = self.harness.accepted_buy()
        self.harness.venue.reads = [_row("partially_filled", "1", "100")]
        self.harness.cancel(order)
        # The fill is reported once across the reads, and the order is left to the open-order check.
        self.assertEqual(self.harness.kinds(), ["OrderFilled"])

    def test_a_later_fill_on_a_partly_filled_order_is_only_the_difference(self) -> None:
        order = self.harness.accepted_buy(filled=1)
        self.harness.venue.reads = [_row("canceled", "3", "101")]
        self.harness.cancel(order)
        self.assertEqual(self.harness.kinds(), ["OrderFilled", "OrderCanceled"])
        fill = self.harness.fills()[0]
        # 3 at 101 on average after 1 at 100: the two new shares cost 101.50 each.
        self.assertEqual((fill.last_qty, fill.last_px, str(fill.trade_id)),
                         (Quantity.from_int(2), Price.from_str("101.50"), alpaca_execution._later_fill_trade_id(VENUE_ORDER, Decimal(3))))

    def test_a_refused_cancel_of_a_filled_order_reports_the_fill_not_a_rejection(self) -> None:
        order = self.harness.accepted_buy(filled=1)
        self.harness.venue.delete_error = AlpacaHttpError("DELETE /v2/orders failed: 422 order is not cancelable")
        self.harness.venue.reads = [_row("filled", "6", "100")]
        self.harness.cancel(order)
        self.assertEqual(self.harness.kinds(), ["OrderFilled"])
        self.assertEqual(self.harness.fills()[0].last_qty, Quantity.from_int(5))

    def test_two_cancels_of_one_order_report_its_fill_once(self) -> None:
        order = self.harness.accepted_buy()
        self.harness.venue.reads = [_row("pending_cancel", "1", "100"), _row("canceled", "1", "100")]
        self.harness.cancel(order, times=2)
        self.assertEqual(self.harness.kinds(), ["OrderFilled", "OrderCanceled"])

    def test_a_cancel_of_an_order_that_has_ended_sends_nothing(self) -> None:
        order = self.harness.accepted_buy()
        order.apply(TestEventStubs.order_canceled(order))
        self.harness.venue.reads = [_row("canceled", "0")]
        self.harness.cancel(order)
        self.assertEqual((self.harness.kinds(), self.harness.venue.calls), ([], []))

    def test_a_refused_cancel_of_an_open_order_is_rejected(self) -> None:
        order = self.harness.accepted_buy()
        self.harness.venue.delete_error = AlpacaHttpError("DELETE /v2/orders failed: 500 boom")
        self.harness.venue.reads = [_row("accepted", "0")]
        self.harness.cancel(order)
        self.assertEqual(self.harness.kinds(), ["OrderCancelRejected"])


class OrderReportTimeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)

    def reports(self, row: dict):
        self.harness.venue.listed = [row]
        command = GenerateOrderStatusReports(
            instrument_id=None, start=None, end=None, open_only=False, command_id=UUID4(),
            ts_init=self.harness.clock.timestamp_ns(),
        )
        return self.harness.run(self.harness.client.generate_order_status_reports(command))

    def test_a_filled_order_reports_when_it_was_submitted_and_filled(self) -> None:
        report = self.reports(_row(
            "filled", "6", "283.08", submitted_at="2026-11-11T20:34:11.212345Z",
            filled_at="2026-11-11T20:34:11.545597123Z", updated_at="2026-11-11T20:34:11.600000Z",
        ))[0]
        self.assertEqual(report.ts_accepted, 1_794_429_251_212_345_000)
        self.assertEqual(report.ts_last, 1_794_429_251_545_597_000)

    def test_an_unfilled_order_reports_its_last_update(self) -> None:
        report = self.reports(_row(
            "canceled", "0", submitted_at="2026-11-11T20:34:11Z", updated_at="2026-11-11T20:35:00Z",
        ))[0]
        self.assertEqual(report.ts_last, 1_794_429_300_000_000_000)

    def test_without_venue_times_the_read_time_is_kept(self) -> None:
        before = self.harness.clock.timestamp_ns()
        report = self.reports(_row("accepted", "0"))[0]
        self.assertGreaterEqual(report.ts_accepted, before)
        self.assertGreaterEqual(report.ts_last, before)


if __name__ == "__main__":
    unittest.main()
