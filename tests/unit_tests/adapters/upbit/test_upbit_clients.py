"""Upbit execution and data clients against an in-memory venue. No network, no credentials."""

from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import timezone
from decimal import Decimal
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from nautilus_trader.adapters.bithumb.execution import BithumbExecutionClient
from nautilus_trader.adapters.upbit import data as upbit_data
from nautilus_trader.adapters.upbit.config import UpbitDataClientConfig
from nautilus_trader.adapters.upbit.config import UpbitExecClientConfig
from nautilus_trader.adapters.upbit.data import UpbitDataClient
from nautilus_trader.adapters.upbit.execution import UpbitExecutionClient
from nautilus_trader.adapters.upbit.providers import UpbitInstrumentProvider
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import GenerateFillReports
from nautilus_trader.execution.messages import GenerateOrderStatusReports
from nautilus_trader.model.currencies import BTC
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.instruments import CurrencyPair
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.stubs.component import TestComponentStubs


BTC_USDT = InstrumentId.from_str("BTC-USDT.UPBIT")
TRADER = TraderId("TESTER-001")


def _pair() -> CurrencyPair:
    return CurrencyPair(
        instrument_id=BTC_USDT, raw_symbol=Symbol("USDT-BTC"), base_currency=BTC, quote_currency=USDT,
        price_precision=2, size_precision=8, price_increment=Price.from_str("0.01"),
        size_increment=Quantity.from_str("0.00000001"), lot_size=None, max_quantity=None, min_quantity=None,
        max_notional=None, min_notional=None, max_price=None, min_price=None, margin_init=Decimal(0),
        margin_maint=Decimal(0), maker_fee=Decimal("0.0025"), taker_fee=Decimal("0.0025"), ts_event=0, ts_init=0,
    )


def _row(uuid: str, identifier: str | None, *, state: str = "wait", trades: list[dict] | None = None,
         created_at: str = "2026-11-14T09:00:00+00:00") -> dict:
    trades = trades or []
    return {
        "uuid": uuid, "identifier": identifier, "market": "USDT-BTC", "side": "bid", "ord_type": "limit",
        "state": state, "price": "100", "volume": "0.01",
        "executed_volume": str(sum(Decimal(trade["volume"]) for trade in trades)),
        "remaining_volume": str(Decimal("0.01") - sum(Decimal(trade["volume"]) for trade in trades)),
        "trades_count": len(trades), "trades": trades, "created_at": created_at,
        # Upbit reports the fee per order only; the USDT market rate is 0.25%.
        "paid_fee": str(sum((Decimal(trade["funds"]) for trade in trades), Decimal(0)) * Decimal("0.0025")),
    }


def _trade(uuid: str, volume: str = "0.004", created_at: str = "2026-11-14T09:00:01+00:00") -> dict:
    """A trade as ``GET /v1/order`` lists it: no fee field of its own."""
    return {"uuid": uuid, "price": "100", "volume": volume, "funds": str(Decimal("100") * Decimal(volume)),
            "created_at": created_at, "side": "bid", "trend": "up", "market": "USDT-BTC"}


class _Venue:
    """The private endpoints the execution client calls, answered from memory."""

    def __init__(self) -> None:
        self.orders: dict[str, dict] = {}
        self.closed: dict[str, list[dict]] = {"done": [], "cancel": []}
        self.detail_reads: list[str] = []
        self.placed: list[dict] = []
        self.has_credentials = True

    def open_orders_blocking(self, market: str | None = None) -> list[dict]:
        return [dict(row, trades=[]) for row in self.orders.values()
                if row["state"] == "wait" and (market is None or row["market"] == market)]

    def order_blocking(self, *, uuid_value: str | None = None, identifier: str | None = None) -> dict | None:
        self.detail_reads.append(uuid_value or identifier or "")
        for row in [*self.orders.values(), *self.closed["done"], *self.closed["cancel"]]:
            if row["uuid"] == uuid_value or (identifier and row["identifier"] == identifier):
                return dict(row)
        return None

    def closed_orders_blocking(self, market: str, state: str, *, page: int = 1, limit: int = 100) -> list[dict]:
        rows = [dict(row, trades=[]) for row in self.closed[state] if row["market"] == market]
        return rows[(page - 1) * limit: page * limit]

    def place_order_blocking(self, params, *, test: bool = False) -> dict:
        self.placed.append(dict(params))
        raise AssertionError("no order may be sent")


class _Socket:
    async def subscribe_my_order(self) -> None:
        return None

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None


class _Harness:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.clock = LiveClock()
        self.msgbus = MessageBus(trader_id=TRADER, clock=self.clock)
        self.cache = TestComponentStubs.cache()
        self.venue = _Venue()
        self.events: list = []
        self.msgbus.register(endpoint="ExecEngine.process", handler=self.events.append)
        self.instrument = _pair()
        self.provider = UpbitInstrumentProvider(client=self.venue)
        self.provider.add(self.instrument)
        self.cache.add_instrument(self.instrument)
        self.client = UpbitExecutionClient(
            loop=self.loop, client=self.venue, msgbus=self.msgbus, cache=self.cache, clock=self.clock,
            instrument_provider=self.provider, config=UpbitExecClientConfig(api_key="k", api_secret="s"),
            websocket_client=_Socket(),
        )
        self.factory = OrderFactory(trader_id=TRADER, strategy_id=StrategyId("S-001"), clock=self.clock)

    def run(self, coroutine):
        return self.loop.run_until_complete(coroutine)

    def close(self) -> None:
        self.loop.close()

    def limit_buy(self, client_order_id: str):
        return self.factory.limit(BTC_USDT, OrderSide.BUY, Quantity.from_str("0.01000000"), Price.from_str("100.00"),
                                  client_order_id=ClientOrderId(client_order_id))

    def fills(self) -> list:
        return [event for event in self.events if type(event).__name__ == "OrderFilled"]

    def kinds(self) -> list[str]:
        return [type(event).__name__ for event in self.events]


class UnsupportedOrderTests(unittest.TestCase):
    """EP-501: an unsupported order type is denied with a reason, not an AttributeError."""

    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)

    def test_stop_orders_are_denied_without_a_request(self) -> None:
        factory = self.harness.factory
        orders = (
            factory.stop_limit(BTC_USDT, OrderSide.SELL, Quantity.from_str("0.01000000"), Price.from_str("98.00"),
                               Price.from_str("99.00")),
            factory.stop_market(BTC_USDT, OrderSide.SELL, Quantity.from_str("0.01000000"), Price.from_str("99.00")),
        )
        for order in orders:
            self.harness.run(self.harness.client._submit_order(SimpleNamespace(order=order)))
        denied = [event for event in self.harness.events if type(event).__name__ == "OrderDenied"]
        self.assertEqual([event.reason for event in denied],
                         ["Upbit does not accept STOP_LIMIT orders", "Upbit does not accept STOP_MARKET orders"])
        self.assertEqual(self.harness.venue.placed, [])

    def test_reduce_only_sell_is_encoded_as_an_ordinary_spot_sell(self) -> None:
        order = self.harness.factory.limit(
            BTC_USDT,
            OrderSide.SELL,
            Quantity.from_str("0.01000000"),
            Price.from_str("100.00"),
            reduce_only=True,
        )
        self.assertIsNone(self.harness.client._refusal(order))
        params = self.harness.client._place_params(order)
        self.assertEqual(params["side"], "ask")
        self.assertNotIn("reduce_only", params)
        self.assertTrue(order.is_reduce_only)

    def test_reduce_only_market_sell_is_accepted_but_buys_stay_refused(self) -> None:
        factory = self.harness.factory
        quantity = Quantity.from_str("0.01000000")
        sell = factory.market(BTC_USDT, OrderSide.SELL, quantity, reduce_only=True)
        self.assertIsNone(self.harness.client._refusal(sell))
        self.assertEqual(self.harness.client._place_params(sell)["ord_type"], "market")
        reduce_buy = factory.limit(BTC_USDT, OrderSide.BUY, quantity, Price.from_str("100.00"),
                                   reduce_only=True)
        self.assertIn("must sell", self.harness.client._refusal(reduce_buy))
        market_buy = factory.market(BTC_USDT, OrderSide.BUY, quantity)
        self.assertIn("quote currency", self.harness.client._refusal(market_buy))

    def test_bithumb_names_the_order_type_it_refuses(self) -> None:
        order = self.harness.factory.stop_market(BTC_USDT, OrderSide.SELL, Quantity.from_str("0.01000000"),
                                                 Price.from_str("99.00"))
        self.assertEqual(BithumbExecutionClient._refusal(None, order), "Bithumb does not accept STOP_MARKET orders")


class LateCacheTests(unittest.TestCase):
    """EP-502: a trade that arrives before its order is cached is applied once the order is."""

    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)
        self.order = self.harness.limit_buy("O-LATE")
        self.row = _row("venue-1", "O-LATE", trades=[_trade("late-t1")])

    def test_a_replay_after_the_cache_is_ready_fills_once(self) -> None:
        client = self.harness.client
        self.harness.run(client._apply_order(self.row))
        self.assertEqual(self.harness.fills(), [])
        self.assertNotIn("late-t1", client._seen_trades)
        self.assertNotIn("venue-1", client._trade_counts)
        self.harness.cache.add_order(self.order)
        for _ in range(3):
            self.harness.run(client._apply_order(self.row))
        fills = self.harness.fills()
        self.assertEqual(len(fills), 1)
        self.assertEqual((str(fills[0].trade_id), fills[0].last_qty), ("late-t1", Quantity.from_str("0.00400000")))
        self.assertEqual(str(fills[0].commission), "0.00100000 USDT")  # the order's paid_fee, not 0
        self.assertEqual(client._trade_counts["venue-1"], 1)

    def test_the_poll_reads_the_order_again_once_the_cache_is_ready(self) -> None:
        client, venue = self.harness.client, self.harness.venue
        venue.orders["venue-1"] = self.row
        self.harness.run(client._poll_orders())
        self.assertEqual(self.harness.fills(), [])
        self.harness.cache.add_order(self.order)
        self.harness.run(client._poll_orders())
        self.assertEqual(len(self.harness.fills()), 1)
        reads = len(venue.detail_reads)
        self.harness.run(client._poll_orders())
        self.assertEqual(len(venue.detail_reads), reads)  # nothing new to read
        self.assertEqual(len(self.harness.fills()), 1)

    def test_an_order_placed_elsewhere_is_consumed_and_not_read_again(self) -> None:
        client, venue = self.harness.client, self.harness.venue
        venue.orders["venue-2"] = _row("venue-2", None, trades=[_trade("ext-t1")])
        self.harness.run(client._poll_orders())
        self.harness.run(client._poll_orders())
        self.assertEqual(venue.detail_reads, ["venue-2"])
        self.assertIn("ext-t1", client._seen_trades)
        self.assertEqual(self.harness.fills(), [])


class MarketSellMinimumTests(unittest.TestCase):
    """V4.1 UP-06: Upbit values a market sell at quantity times the best bid and refuses it under the minimum."""

    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)

    def sell(self, quantity: str = "0.01000000"):
        return self.harness.factory.market(BTC_USDT, OrderSide.SELL, Quantity.from_str(quantity))

    def quote(self, bid: str) -> None:
        self.harness.cache.add_quote_tick(QuoteTick(
            BTC_USDT, Price.from_str(bid), Price.from_str("99.00"), Quantity.from_str("1.00000000"),
            Quantity.from_str("1.00000000"), 1, 1))

    def test_a_sell_under_the_minimum_at_the_best_bid_is_denied_without_a_request(self) -> None:
        self.quote("40.00")  # 0.01 BTC * 40 = 0.4 USDT, under 0.5 USDT
        order = self.sell()
        self.harness.run(self.harness.client._submit_order(SimpleNamespace(order=order)))
        denied = [event.reason for event in self.harness.events if type(event).__name__ == "OrderDenied"]
        self.assertEqual(denied, ["Upbit market sell value is below 0.5 USDT at the best bid 40"])
        self.assertEqual(self.harness.venue.placed, [])

    def test_a_sell_worth_the_minimum_passes(self) -> None:
        self.quote("50.00")  # exactly 0.5 USDT
        self.assertIsNone(self.harness.client._refusal(self.sell()))

    def test_without_a_bid_the_last_trade_price_is_used(self) -> None:
        self.harness.cache.add_trade_tick(TradeTick(
            BTC_USDT, Price.from_str("40.00"), Quantity.from_str("0.10000000"), AggressorSide.BUYER,
            TradeId("t-1"), 1, 1))
        self.assertEqual(self.harness.client._refusal(self.sell()),
                         "Upbit market sell value is below 0.5 USDT at the last trade price 40")
        self.assertIsNone(self.harness.client._refusal(self.sell("0.02000000")))

    def test_with_no_price_known_the_sell_is_sent_and_the_venue_decides(self) -> None:
        self.assertIsNone(self.harness.client._refusal(self.sell("0.00000001")))


def _at(text: str) -> datetime:
    return datetime.fromisoformat(text).astimezone(timezone.utc)


class AccountWideReportTests(unittest.TestCase):
    """EP-502: account-wide fill reports and full order reports cover the loaded markets."""

    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)
        venue = self.harness.venue
        venue.closed["done"].append(_row("done-1", "O-DONE", state="done", trades=[_trade("done-t1", "0.01")]))
        venue.orders["open-1"] = _row("open-1", "O-OPEN", trades=[_trade("open-t1")])
        venue.orders["open-2"] = _row("open-2", "O-REST")

    def fill_command(self, start: str | None = "2026-11-14T08:00:00+00:00") -> GenerateFillReports:
        return GenerateFillReports(instrument_id=None, venue_order_id=None, start=_at(start) if start else None,
                                   end=None, command_id=UUID4(), ts_init=0)

    def test_an_account_wide_fill_request_reads_closed_and_open_orders(self) -> None:
        reports = self.harness.run(self.harness.client.generate_fill_reports(self.fill_command()))
        self.assertEqual(sorted(str(report.trade_id) for report in reports), ["done-t1", "open-t1"])
        self.assertEqual({str(report.client_order_id) for report in reports}, {"O-DONE", "O-OPEN"})
        self.assertEqual({str(report.trade_id): str(report.commission) for report in reports},
                         {"done-t1": "0.00250000 USDT", "open-t1": "0.00100000 USDT"})

    def test_a_closed_order_is_read_once_and_the_window_still_applies(self) -> None:
        client, venue = self.harness.client, self.harness.venue
        self.harness.run(client.generate_fill_reports(self.fill_command()))
        self.harness.run(client.generate_fill_reports(self.fill_command()))
        self.assertEqual(venue.detail_reads.count("done-1"), 1)
        self.assertEqual(venue.detail_reads.count("open-1"), 2)
        later = self.harness.run(client.generate_fill_reports(self.fill_command("2026-11-14T10:00:00+00:00")))
        self.assertEqual(later, [])

    def test_full_order_reports_include_closed_orders_and_open_only_does_not(self) -> None:
        def ids(open_only: bool, start: str | None = "2026-11-14T08:00:00+00:00") -> list[str]:
            command = GenerateOrderStatusReports(instrument_id=None, start=_at(start) if start else None,
                                                 end=None, open_only=open_only, command_id=UUID4(), ts_init=0)
            return sorted(str(report.venue_order_id) for report in self.harness.run(
                self.harness.client.generate_order_status_reports(command)))

        self.assertEqual(ids(True), ["open-1", "open-2"])
        self.assertEqual(ids(False), ["done-1", "open-1", "open-2"])
        self.assertEqual(ids(False, None), ["open-1", "open-2"])  # no window: closed history is not paged

    def test_an_unbounded_account_wide_request_reads_open_orders_only(self) -> None:
        reports = self.harness.run(self.harness.client.generate_fill_reports(self.fill_command(None)))
        self.assertEqual([str(report.trade_id) for report in reports], ["open-t1"])
        self.assertNotIn("done-1", self.harness.venue.detail_reads)


class ReportWindowTests(unittest.TestCase):
    """V4.1 UP-08: a full order report keeps to its window, so a new strategy claims no older order.

    Upbit lists closed orders in pages of 100 with no close time. A manual sell from the day before sat on
    the first page; reported, the strategy of a fresh instance claimed it and held a short it never traded.
    """

    START = "2026-11-14T08:00:00+00:00"

    def setUp(self) -> None:
        self.harness = _Harness()
        self.addCleanup(self.harness.close)
        venue = self.harness.venue
        venue.closed["done"] += [  # newest first, as Upbit lists them
            _row("in-window", "O-NEW", state="done", created_at="2026-11-14T08:30:00+00:00",
                 trades=[_trade("in-t1", "0.01", "2026-11-14T08:30:01+00:00")]),
            _row("filled-late", "O-REST", state="done", created_at="2026-11-14T07:00:00+00:00",
                 trades=[_trade("late-t1", "0.01", "2026-11-14T08:10:00+00:00")]),
            _row("yesterday", "manual-sell", state="done", created_at="2026-11-13T09:00:00+00:00",
                 trades=[_trade("old-t1", "0.01", "2026-11-13T09:00:01+00:00")]),
        ]
        venue.closed["cancel"].append(_row("old-cancel", "O-GONE", state="cancel",
                                           created_at="2026-11-13T10:00:00+00:00"))

    def order_ids(self) -> list[str]:
        command = GenerateOrderStatusReports(instrument_id=None, start=_at(self.START), end=None, open_only=False,
                                             command_id=UUID4(), ts_init=0)
        return sorted(str(report.venue_order_id) for report in self.harness.run(
            self.harness.client.generate_order_status_reports(command)))

    def fill_order_ids(self) -> list[str]:
        command = GenerateFillReports(instrument_id=None, venue_order_id=None, start=_at(self.START), end=None,
                                      command_id=UUID4(), ts_init=0)
        return sorted(str(report.venue_order_id) for report in self.harness.run(
            self.harness.client.generate_fill_reports(command)))

    def test_orders_placed_and_closed_before_the_window_are_left_out(self) -> None:
        self.assertEqual(self.order_ids(), ["filled-late", "in-window"])

    def test_every_fill_in_the_window_has_its_order_reported(self) -> None:
        self.assertEqual(self.fill_order_ids(), ["filled-late", "in-window"])
        self.assertLessEqual(set(self.fill_order_ids()), set(self.order_ids()))

    def test_an_order_without_trades_is_judged_without_reading_its_detail(self) -> None:
        self.order_ids()
        self.assertNotIn("old-cancel", self.harness.venue.detail_reads)


class _PublicSocket:
    def __init__(self, *args, **kwargs) -> None:
        del args, kwargs


class TradeReplayTests(unittest.TestCase):
    """EP-509: a redelivered public trade is one execution, so bar volume is counted once."""

    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.addCleanup(self.loop.close)
        clock = LiveClock()
        msgbus = MessageBus(trader_id=TRADER, clock=clock)
        cache = TestComponentStubs.cache()
        self.ticks: list = []
        msgbus.register(endpoint="DataEngine.process", handler=self.ticks.append)
        provider = UpbitInstrumentProvider(client=_Venue())
        provider.add(_pair())
        cache.add_instrument(_pair())
        self.client = UpbitDataClient(loop=self.loop, client=_Venue(), msgbus=msgbus, cache=cache, clock=clock,
                                      instrument_provider=provider, config=UpbitDataClientConfig(),
                                      websocket_client=_PublicSocket())

    def trade(self, sequential_id: int | None, ts: int = 1_763_110_800_000) -> None:
        message = {"type": "trade", "code": "USDT-BTC", "trade_price": "100", "trade_volume": "0.1",
                   "ask_bid": "BID", "trade_timestamp": ts}
        if sequential_id is not None:
            message["sequential_id"] = sequential_id
        self.client._handle_ws_message(message)

    def volumes(self) -> Decimal:
        return sum((tick.size.as_decimal() for tick in self.ticks if isinstance(tick, TradeTick)), Decimal(0))

    def test_the_same_sequential_id_is_delivered_once(self) -> None:
        for sequential_id in (5000218, 5000219, 5000220, 5000220):
            self.trade(sequential_id)
        self.assertEqual(self.volumes(), Decimal("0.3"))
        self.assertEqual([str(tick.trade_id) for tick in self.ticks], ["5000218", "5000219", "5000220"])

    def test_a_trade_without_a_sequential_id_is_not_dropped(self) -> None:
        self.trade(None, ts=1)
        self.trade(None, ts=1)
        self.assertEqual(len(self.ticks), 2)

    def test_the_memory_per_market_is_bounded(self) -> None:
        with patch.object(upbit_data, "_SEEN_TRADE_IDS", 2):
            for sequential_id in (1, 2, 3, 1):
                self.trade(sequential_id)
        self.assertEqual(len(self.ticks), 4)  # 1 fell out of the window, so its late copy passes
        self.assertEqual(len(self.client._seen_trade_ids[BTC_USDT][0]), 2)


if __name__ == "__main__":
    unittest.main()
