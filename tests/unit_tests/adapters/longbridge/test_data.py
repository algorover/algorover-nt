"""Offline Longbridge data-client flow tests."""

# ruff: noqa: PT009, PT027

from __future__ import annotations

import asyncio
import unittest
from datetime import UTC
from datetime import datetime
from types import SimpleNamespace
from typing import Any

from nautilus_trader.adapters.longbridge.config import LongbridgeDataClientConfig
from nautilus_trader.adapters.longbridge.data import LongbridgeDataClient
from nautilus_trader.adapters.longbridge.parsing import instrument_from_static_info
from nautilus_trader.adapters.longbridge.providers import LongbridgeInstrumentProvider
from nautilus_trader.adapters.longbridge.sdk import LongbridgeQuoteClient
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


def make_instrument():
    return instrument_from_static_info(
        SimpleNamespace(
            symbol="700.HK",
            exchange="SEHK",
            currency="HKD",
            lot_size=100,
            name_cn="腾讯控股",
            name_en="Tencent",
            name_hk="騰訊控股",
        ),
        grid_info={
            "bid_sizes": [
                {
                    "str_proceed": "0.010",
                    "end_proceed": "500.000",
                    "bid_size": "0.200",
                },
            ],
        },
        ts_init=1,
    )


class FakeQuoteClient:
    def __init__(self) -> None:
        self.callbacks: dict[str, Any] = {}
        self.subscriptions: list[tuple[list[str], list[str]]] = []
        self.unsubscriptions: list[tuple[list[str], list[str]]] = []
        self.bar_subscriptions: list[tuple[str, str]] = []
        self.history: list[Any] = []

    async def static_info(self, symbols: list[str]) -> list[Any]:
        raise AssertionError(f"unexpected static_info call for {symbols}")

    def set_on_depth(self, callback: Any) -> None:
        self.callbacks["depth"] = callback

    def set_on_trades(self, callback: Any) -> None:
        self.callbacks["trades"] = callback

    def set_on_candlestick(self, callback: Any) -> None:
        self.callbacks["candlestick"] = callback

    async def subscribe(self, symbols: list[str], kinds: list[str]) -> None:
        self.subscriptions.append((symbols, kinds))

    async def unsubscribe(self, symbols: list[str], kinds: list[str]) -> None:
        self.unsubscriptions.append((symbols, kinds))

    async def subscribe_candlesticks(self, symbol: str, period: str) -> list[Any]:
        self.bar_subscriptions.append((symbol, period))
        return []

    async def unsubscribe_candlesticks(self, symbol: str, period: str) -> None:
        return None

    async def history_candlesticks(
        self,
        symbol: str,
        period: str,
        *,
        count: int,
        end: Any,
    ) -> list[Any]:
        return self.history[:count]


class LongbridgeDataClientTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.context = FakeQuoteClient()
        self.instrument = make_instrument()
        self.provider = LongbridgeInstrumentProvider(self.context)
        self.provider.add(self.instrument)
        self.clock = LiveClock()
        self.msgbus = MessageBus(TestIdStubs.trader_id(), self.clock)
        self.cache = TestComponentStubs.cache()
        self.client = LongbridgeDataClient(
            loop=asyncio.get_running_loop(),
            client=self.context,  # type: ignore[arg-type]
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
            instrument_provider=self.provider,
            config=LongbridgeDataClientConfig(),
        )
        self.received: list[Any] = []
        self.msgbus.register("DataEngine.process", self.received.append)
        await self.client._connect()

    async def test_subscribes_and_publishes_depth_trades_and_confirmed_bars(self) -> None:
        instrument_id = InstrumentId.from_str("700.HK.LONGBRIDGE")
        bar_type = BarType.from_str("700.HK.LONGBRIDGE-1-MINUTE-LAST-EXTERNAL")
        await self.client._subscribe_quote_ticks(SimpleNamespace(instrument_id=instrument_id))
        await self.client._subscribe_trade_ticks(SimpleNamespace(instrument_id=instrument_id))
        await self.client._subscribe_bars(SimpleNamespace(bar_type=bar_type))
        self.assertEqual(
            self.context.subscriptions,
            [(["700.HK"], ["Depth"]), (["700.HK"], ["Trade"])],
        )
        self.assertEqual(self.context.bar_subscriptions, [("700.HK", "Min_1")])

        now = datetime(2026, 8, 30, 2, 0, tzinfo=UTC)
        self.context.callbacks["depth"](
            "700.HK",
            SimpleNamespace(
                bids=[SimpleNamespace(price="320.200", volume=100)],
                asks=[SimpleNamespace(price="320.400", volume=200)],
            ),
        )
        self.context.callbacks["trades"](
            "700.HK",
            SimpleNamespace(
                trades=[
                    SimpleNamespace(
                        price="320.200",
                        volume=100,
                        timestamp=now,
                        direction="TradeDirection.Up",
                    ),
                ],
            ),
        )
        self.context.callbacks["candlestick"](
            "700.HK",
            SimpleNamespace(
                period="Period.Min_1",
                is_confirmed=True,
                candlestick=SimpleNamespace(
                    open="320.000",
                    high="320.600",
                    low="319.800",
                    close="320.400",
                    volume=1000,
                    timestamp=now,
                ),
            ),
        )
        self.assertEqual(len([item for item in self.received if isinstance(item, QuoteTick)]), 1)
        self.assertEqual(len([item for item in self.received if isinstance(item, TradeTick)]), 1)
        self.assertEqual(len([item for item in self.received if isinstance(item, Bar)]), 1)

    async def test_history_is_sorted_filtered_and_capped_at_sdk_limit(self) -> None:
        bar_type = BarType.from_str("700.HK.LONGBRIDGE-1-MINUTE-LAST-EXTERNAL")
        start = datetime(2026, 8, 30, 2, 0, tzinfo=UTC)
        self.context.history = [
            SimpleNamespace(
                open="320.000",
                high="320.600",
                low="319.800",
                close="320.400",
                volume=1000,
                timestamp=datetime(2026, 8, 30, 2, minute, tzinfo=UTC),
            )
            for minute in (2, 0, 1)
        ]
        bars = await self.client._fetch_bars(
            bar_type,
            start=start,
            end=datetime(2026, 8, 30, 2, 1, tzinfo=UTC),
            limit=2000,
        )
        self.assertEqual(len(bars), 2)
        self.assertLess(bars[0].ts_event, bars[1].ts_event)


class LongbridgeSdkWrapperTest(unittest.IsolatedAsyncioTestCase):
    async def test_maps_string_tokens_and_signed_grid_path(self) -> None:
        class FakeContext:
            def __init__(self) -> None:
                self.calls: list[Any] = []

            async def subscribe(self, symbols: list[str], kinds: list[Any]) -> None:
                self.calls.append((symbols, kinds))

        class FakeHttp:
            async def request_async(self, method: str, path: str) -> dict[str, Any]:
                return {"data": {"path": path, "method": method}}

        openapi = SimpleNamespace(SubType=SimpleNamespace(Depth="depth-token"))
        context = FakeContext()
        client = LongbridgeQuoteClient(context, FakeHttp(), openapi)
        await client.subscribe(["700.HK"], ["Depth"])
        grid = await client.grid_info("700.HK")
        self.assertEqual(context.calls, [(["700.HK"], ["depth-token"])])
        self.assertEqual(grid["path"], "/v1/orders/info?symbol=700.HK")

    async def test_missing_credentials_fail_before_sdk_import(self) -> None:
        with self.assertRaisesRegex(ValueError, "requires app_key"):
            LongbridgeQuoteClient.create(
                LongbridgeDataClientConfig(),
                asyncio.get_running_loop(),
            )


if __name__ == "__main__":
    unittest.main()
