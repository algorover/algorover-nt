"""EP-402/403: 通过真实客户端与原生分钟聚合器验证成交边界及幂等性。"""

# ruff: noqa: PT009
from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pandas as pd

from nautilus_trader.adapters.kalshi import data as data_module
from nautilus_trader.adapters.kalshi.config import KalshiDataClientConfig
from nautilus_trader.adapters.kalshi.data import KalshiDataClient
from nautilus_trader.adapters.kalshi.parsing import instrument_from_kalshi_market
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.component import TestClock
from nautilus_trader.data.aggregation import TimeBarAggregator
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.stubs.component import TestComponentStubs


class TradeStreamTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.clock = TestClock()
        # 先从非整分钟启动聚合器, 再推进到历史/实时交界, 避免首个立即触发的定时器。
        self.clock.set_time(119_000_000_000)
        self.instrument = instrument_from_kalshi_market(
            {"ticker": "KXBTCPERP1", "tick_size": "0.0001", "contract_size": "0.000100"},
            0,
        )
        self.http = MagicMock()
        self.provider = KalshiInstrumentProvider(self.http)
        self.provider.add(self.instrument)
        self.cache = TestComponentStubs.cache()
        self.cache.add_instrument(self.instrument)
        self.client = KalshiDataClient(
            loop=asyncio.get_running_loop(),
            client=self.http,
            msgbus=MessageBus(TraderId("TEST-001"), self.clock),
            cache=self.cache,
            clock=self.clock,
            instrument_provider=self.provider,
            config=KalshiDataClientConfig(api_key="test", api_secret="unused"),
            websocket_client=AsyncMock(),
        )
        self.client._by_ticker[self.instrument.raw_symbol.value] = self.instrument
        self.bar_type = BarType.from_str(f"{self.instrument.id}-1-MINUTE-LAST-INTERNAL")
        self.bars: list[Bar] = []
        self.ticks = []
        self.aggregator = TimeBarAggregator(
            self.instrument, self.bar_type, self.bars.append, self.clock
        )
        self.aggregator.start_timer()
        self.advance(120)
        self.client._handle_data = self.on_tick
        self.client._handle_bars = MagicMock()
        await self.subscribe()

    async def asyncTearDown(self) -> None:
        self.aggregator.stop_timer()

    def advance(self, seconds: int) -> None:
        for handler in self.clock.advance_time(seconds * 1_000_000_000, set_time=True):
            handler.handle()

    async def subscribe(self) -> None:
        await self.client._subscribe_trade_ticks(SimpleNamespace(instrument_id=self.instrument.id))

    def on_tick(self, tick) -> None:
        self.ticks.append(tick)
        self.aggregator.handle_trade_tick(tick)

    def trade(self, trade_id="t", seconds=130, ticker=None, **changes) -> None:
        self.client._handle_ws_message(
            {
                "type": "trade",
                "msg": {
                    "market_ticker": ticker or self.instrument.raw_symbol.value,
                    "trade_id": trade_id,
                    "ts_ms": seconds * 1000,
                    "price": "7.7000",
                    "count": "1",
                    **changes,
                },
            }
        )

    def historical_bar(self, seconds=120, bar_type=None) -> Bar:
        price = self.instrument.make_price(77000)
        return Bar(
            bar_type or self.bar_type,
            price,
            price,
            price,
            price,
            Quantity.from_int(1),
            seconds * 1_000_000_000,
            seconds * 1_000_000_000,
        )

    async def history(self, bars=None, bar_type=None, fetch=None, end=120) -> None:
        request = SimpleNamespace(
            bar_type=bar_type or self.bar_type,
            id=None,
            start=None,
            end=pd.Timestamp(end, unit="s", tz="UTC"),
            params={},
        )
        self.client._fetch_bars = fetch or AsyncMock(return_value=bars or [])
        await self.client._request_bars(request)

    async def test_late_trade_before_history_close_does_not_pollute_next_native_bar(self) -> None:
        await self.history([self.historical_bar()])
        self.trade("late", 110)
        self.trade("new", 130)
        self.advance(180)
        self.assertEqual(len(self.ticks), 1)
        self.assertEqual(self.bars[-1].volume.as_decimal(), 1)

    async def test_duplicate_trade_is_counted_once_by_native_aggregator(self) -> None:
        self.trade()
        self.trade()
        self.advance(180)
        self.assertEqual(len(self.ticks), 1)
        self.assertEqual(self.bars[-1].volume.as_decimal(), 1)

    async def test_history_close_is_exclusive_for_new_ticks(self) -> None:
        await self.history([self.historical_bar()])
        self.trade("at-close", 120)
        self.trade("after-close", 121)
        self.assertEqual([str(t.trade_id) for t in self.ticks], ["after-close"])

    async def test_distinct_ids_at_same_timestamp_are_not_deduplicated(self) -> None:
        self.trade("a")
        self.trade("b")
        self.advance(180)
        self.assertEqual(self.bars[-1].volume.as_decimal(), 2)

    async def test_empty_failed_and_unclosed_history_do_not_create_a_cutoff(self) -> None:
        for fetch in [
            AsyncMock(return_value=[]),
            AsyncMock(side_effect=RuntimeError("offline")),
            AsyncMock(return_value=[self.historical_bar(180)]),
        ]:
            await self.history(fetch=fetch)
        self.trade("valid", 110)
        self.assertEqual(len(self.ticks), 1)

    async def test_actual_history_close_used_instead_of_requested_end(self) -> None:
        await self.history([self.historical_bar(60)])
        self.trade("not-covered", 110)
        self.assertEqual(len(self.ticks), 1)

    async def test_external_history_does_not_filter_live_trades(self) -> None:
        external = BarType.from_str(f"{self.instrument.id}-1-MINUTE-LAST-EXTERNAL")
        await self.history([self.historical_bar(bar_type=external)], bar_type=external)
        self.trade("valid", 110)
        self.assertEqual(len(self.ticks), 1)

    async def test_quote_history_does_not_filter_trade_stream(self) -> None:
        quote_type = BarType.from_str(f"{self.instrument.id}-1-MINUTE-MID-INTERNAL")
        await self.history([self.historical_bar(bar_type=quote_type)], bar_type=quote_type)
        self.trade("valid", 110)
        self.assertEqual(len(self.ticks), 1)

    async def test_other_instrument_has_independent_cutoff_and_duplicate_ids(self) -> None:
        other = instrument_from_kalshi_market(
            {"ticker": "KXETHPERP1", "tick_size": "0.0001", "contract_size": "0.001"},
            0,
        )
        self.provider.add(other)
        self.client._by_ticker[other.raw_symbol.value] = other
        await self.client._subscribe_trade_ticks(SimpleNamespace(instrument_id=other.id))
        self.client._handle_data = self.ticks.append
        await self.history([self.historical_bar()])
        self.trade("same", 130)
        self.trade("same", 110, ticker=other.raw_symbol.value)
        self.trade("same", 110, ticker=other.raw_symbol.value)
        self.assertEqual([t.instrument_id for t in self.ticks], [self.instrument.id, other.id])

    async def test_disconnect_preserves_replay_deduplication(self) -> None:
        self.trade()
        await self.client._disconnect()
        self.trade()
        self.assertEqual(len(self.ticks), 1)

    async def test_unsubscribe_releases_state_and_resubscribe_starts_fresh(self) -> None:
        await self.history([self.historical_bar()])
        self.trade()
        await self.client._unsubscribe_trade_ticks(
            SimpleNamespace(instrument_id=self.instrument.id)
        )
        self.trade("ignored")
        await self.subscribe()
        self.trade("t", 110)
        self.assertEqual(len(self.ticks), 2)

    async def test_old_history_response_cannot_change_new_subscription(self) -> None:
        async def fetch(_request):
            await self.client._unsubscribe_trade_ticks(
                SimpleNamespace(instrument_id=self.instrument.id)
            )
            await self.subscribe()
            return [self.historical_bar()]

        await self.history(fetch=fetch)
        self.trade("valid", 110)
        self.assertEqual(len(self.ticks), 1)

    async def test_history_requested_before_subscription_still_sets_cutoff(self) -> None:
        await self.client._unsubscribe_trade_ticks(
            SimpleNamespace(instrument_id=self.instrument.id)
        )

        async def fetch(_request):
            await self.subscribe()
            return [self.historical_bar()]

        await self.history(fetch=fetch)
        self.trade("late", 110)
        self.trade("new", 130)
        self.advance(180)
        self.assertEqual(self.bars[-1].volume.as_decimal(), 1)

    async def test_history_completed_before_subscription_still_sets_cutoff(self) -> None:
        await self.client._unsubscribe_trade_ticks(
            SimpleNamespace(instrument_id=self.instrument.id)
        )
        await self.history([self.historical_bar()])
        await self.subscribe()
        self.trade("late", 110)
        self.assertEqual(self.ticks, [])

    async def test_older_history_response_does_not_move_cutoff_backwards(self) -> None:
        await self.history([self.historical_bar()])
        await self.history([self.historical_bar(60)])
        self.trade("late", 110)
        self.assertEqual(self.ticks, [])

    async def test_duplicate_cache_is_bounded(self) -> None:
        with patch.object(data_module, "_MAX_SEEN_TRADES_PER_INSTRUMENT", 2):
            self.trade("a")
            self.trade("b")
            self.trade("c")
            self.trade("c")
            self.assertEqual(len(self.client._seen_trades[self.instrument.id]), 2)
            self.assertEqual(len(self.ticks), 3)

    async def test_malformed_frame_does_not_poison_duplicate_cache(self) -> None:
        self.trade("a", count="bad")
        self.trade("a")
        self.assertEqual(len(self.ticks), 1)
