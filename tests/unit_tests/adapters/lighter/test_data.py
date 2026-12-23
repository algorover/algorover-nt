from __future__ import annotations

import asyncio
import unittest
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.lighter.config import LighterDataClientConfig
from nautilus_trader.adapters.lighter.data import LighterDataClient
from nautilus_trader.adapters.lighter.data import lighter_bar_at_close
from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.model.currencies import BTC
from nautilus_trader.model.currencies import USDC
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import CryptoPerpetual
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


BAR_TYPE = BarType.from_str("BTC-PERP.LIGHTER-1-MINUTE-LAST-EXTERNAL")
MINUTE_NS = 60_000_000_000


def btc_perp() -> CryptoPerpetual:
    return CryptoPerpetual(
        instrument_id=BAR_TYPE.instrument_id,
        raw_symbol=Symbol("BTC"),
        base_currency=BTC,
        quote_currency=USDC,
        settlement_currency=USDC,
        is_inverse=False,
        price_precision=1,
        price_increment=Price.from_str("0.1"),
        size_precision=5,
        size_increment=Quantity.from_str("0.00001"),
        max_quantity=None,
        min_quantity=Quantity.from_str("0.00020"),
        max_notional=None,
        min_notional=Money(10, USDC),
        max_price=None,
        min_price=None,
        margin_init=Decimal("0.05"),
        margin_maint=Decimal("0.03"),
        maker_fee=Decimal(0),
        taker_fee=Decimal(0),
        ts_event=0,
        ts_init=0,
    )


def candle(open_ns: int, close: str = "81483.2", volume: str = "0.00000") -> Bar:
    """
    Return a bar stamped at its open, as sent by Lighter.
    """
    price = Price.from_str(close)
    return Bar(BAR_TYPE, price, price, price, price, Quantity.from_str(volume), open_ns, open_ns)


class FakeHttpClient:
    def __init__(self) -> None:
        self.candles: list[Bar] = []
        self.requests: list[Any] = []
        self.limits: list[int | None] = []

    async def request_bars(self, bar_type: Any, start: Any, end: Any, limit: Any) -> list[Any]:
        self.requests.append(start)
        self.limits.append(limit)
        return [bar.to_pyo3() for bar in self.candles]


class FakeWsClient:
    url = "wss://fake/stream"


class LighterDataClientBarTests(unittest.TestCase):
    def setUp(self) -> None:
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.clock = LiveClock()
        self.msgbus = MessageBus(trader_id=TestIdStubs.trader_id(), clock=self.clock)
        self.cache = Cache(database=None)
        self.published: list[Any] = []
        self.msgbus.register(endpoint="DataEngine.process", handler=self.published.append)
        self.msgbus.register(endpoint="DataEngine.response", handler=self.published.append)
        self.http = FakeHttpClient()
        provider = LighterInstrumentProvider(client=self.http)
        provider.add(btc_perp())
        self.client = LighterDataClient(
            loop=self.loop,
            client=self.http,
            ws_client=FakeWsClient(),
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
            instrument_provider=provider,
            config=LighterDataClientConfig(),
        )
        now = self.clock.timestamp_ns()
        self.close = now - now % MINUTE_NS  # the minute that just closed

    def tearDown(self) -> None:
        self.loop.close()

    def _bars(self) -> list[Bar]:
        return [item for item in self.published if isinstance(item, Bar)]

    def test_a_bar_is_stamped_at_its_close(self) -> None:
        bar = lighter_bar_at_close(candle(self.close - MINUTE_NS))
        assert bar.ts_event == self.close
        assert bar.close == Price.from_str("81483.2")

    def test_a_forming_or_repeated_bar_is_not_published(self) -> None:
        assert not self.client._publish_closed_bar(lighter_bar_at_close(candle(self.close)))
        assert self.client._publish_closed_bar(lighter_bar_at_close(candle(self.close - MINUTE_NS)))
        # The websocket delivers the same candle once a later trade arrives.
        assert not self.client._publish_closed_bar(
            lighter_bar_at_close(candle(self.close - MINUTE_NS))
        )
        assert [bar.ts_event for bar in self._bars()] == [self.close]

    def test_rest_publishes_only_the_bar_that_just_closed_before_any_bar(self) -> None:
        self.http.candles = [candle(self.close - n * MINUTE_NS) for n in (3, 2, 1, 0)]
        self.loop.run_until_complete(self.client._fill_closed_bars(BAR_TYPE, self.close, MINUTE_NS))
        assert [bar.ts_event for bar in self._bars()] == [self.close]
        # The pyo3 client refuses anything but a stdlib datetime in ``timezone.utc``.
        start = self.http.requests[0]
        assert type(start) is datetime
        assert start.tzinfo is UTC

    def test_rest_fills_every_quiet_minute_after_the_last_bar(self) -> None:
        self.client._publish_closed_bar(lighter_bar_at_close(candle(self.close - 3 * MINUTE_NS)))
        # Every candle the venue returns after the last published bar is filled in.
        self.http.candles = [candle(self.close - n * MINUTE_NS) for n in (3, 2, 1, 0)]
        self.loop.run_until_complete(self.client._fill_closed_bars(BAR_TYPE, self.close, MINUTE_NS))
        assert [bar.ts_event for bar in self._bars()] == [
            self.close - 2 * MINUTE_NS,
            self.close - MINUTE_NS,
            self.close,
        ]

    def test_historical_bars_are_stamped_at_close_without_the_forming_candle(self) -> None:
        self.http.candles = [candle(self.close - MINUTE_NS), candle(self.close)]
        request = RequestBars(
            bar_type=BAR_TYPE,
            start=None,
            end=None,
            limit=10,
            client_id=None,
            venue=BAR_TYPE.instrument_id.venue,
            callback=lambda _: None,
            request_id=UUID4(),
            ts_init=0,
            params=None,
        )
        self.loop.run_until_complete(self.client._request_bars(request))
        responses = [item for item in self.published if not isinstance(item, Bar)]
        assert [bar.ts_event for bar in responses[0].data] == [self.close]

    def test_websocket_does_not_skip_a_missing_closed_minute(self) -> None:
        first = lighter_bar_at_close(candle(self.close - 3 * MINUTE_NS))
        assert self.client._publish_closed_bar(first)
        assert not self.client._publish_closed_bar(
            lighter_bar_at_close(candle(self.close - MINUTE_NS))
        )
        assert self.client._bar_closed[BAR_TYPE] == first.ts_event

    def test_long_disconnect_requests_from_last_close_with_a_bounded_page(self) -> None:
        first = lighter_bar_at_close(candle(self.close - 20 * MINUTE_NS))
        self.client._publish_closed_bar(first)
        self.loop.run_until_complete(self.client._fill_closed_bars(BAR_TYPE, self.close, MINUTE_NS))
        assert int(self.http.requests[0].timestamp() * 1000000000) == first.ts_event - MINUTE_NS
        assert self.http.limits == [500]
