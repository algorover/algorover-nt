# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

from __future__ import annotations

import asyncio
from datetime import UTC
from datetime import datetime
from typing import Any

from nautilus_trader.adapters.lighter.config import LighterDataClientConfig
from nautilus_trader.adapters.lighter.constants import LIGHTER_BAR_FLUSH_ATTEMPTS
from nautilus_trader.adapters.lighter.constants import LIGHTER_BAR_FLUSH_DELAY_SECS
from nautilus_trader.adapters.lighter.constants import LIGHTER_BAR_FLUSH_LOOKBACK
from nautilus_trader.adapters.lighter.constants import LIGHTER_BAR_FLUSH_RETRY_SECS
from nautilus_trader.adapters.lighter.constants import LIGHTER_BAR_SPECS
from nautilus_trader.adapters.lighter.constants import LIGHTER_VENUE
from nautilus_trader.adapters.lighter.providers import LighterInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.core.datetime import ensure_pydatetime_utc
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.data.messages import RequestInstrument
from nautilus_trader.data.messages import RequestInstruments
from nautilus_trader.data.messages import RequestQuoteTicks
from nautilus_trader.data.messages import RequestTradeTicks
from nautilus_trader.data.messages import SubscribeBars
from nautilus_trader.data.messages import SubscribeInstrument
from nautilus_trader.data.messages import SubscribeInstruments
from nautilus_trader.data.messages import SubscribeInstrumentStatus
from nautilus_trader.data.messages import SubscribeOrderBook
from nautilus_trader.data.messages import SubscribeQuoteTicks
from nautilus_trader.data.messages import SubscribeTradeTicks
from nautilus_trader.data.messages import UnsubscribeBars
from nautilus_trader.data.messages import UnsubscribeInstrument
from nautilus_trader.data.messages import UnsubscribeInstruments
from nautilus_trader.data.messages import UnsubscribeInstrumentStatus
from nautilus_trader.data.messages import UnsubscribeOrderBook
from nautilus_trader.data.messages import UnsubscribeQuoteTicks
from nautilus_trader.data.messages import UnsubscribeTradeTicks
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.data import FundingRateUpdate
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.data import capsule_to_data
from nautilus_trader.model.enums import AggregationSource
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import PriceType
from nautilus_trader.model.enums import bar_aggregation_to_str
from nautilus_trader.model.enums import book_type_to_str
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId


def lighter_bar_type_supported(bar_type: BarType) -> str | None:
    """
    Return ``None`` when Lighter serves ``bar_type`` natively, else the reason.

    Lighter candles are LAST/EXTERNAL at 1m/5m/15m/30m/1h/4h/12h/1d.
    """
    if bar_type.aggregation_source != AggregationSource.EXTERNAL:
        return "Lighter candles require EXTERNAL aggregation (aggregate INTERNAL bars locally)"
    if bar_type.spec.price_type != PriceType.LAST:
        return "Lighter candles only support LAST price type"
    spec = f"{bar_type.spec.step}-{bar_aggregation_to_str(bar_type.spec.aggregation)}"
    if spec not in LIGHTER_BAR_SPECS:
        return f"unsupported Lighter candle interval {spec}"
    return None


def bar_interval_ns(bar_type: BarType) -> int:
    return int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)


def lighter_bar_at_close(bar: Bar) -> Bar:
    """
    Return ``bar`` stamped at its close.

    Lighter stamps a candle with its open time (websocket and REST alike); Nautilus EXTERNAL bars, and the
    backtest data these strategies were tested on, carry the close time. Left as is, a one-minute bar is a
    full minute old the moment it arrives.
    """
    ts_event = bar.ts_event + bar_interval_ns(bar.bar_type)
    return Bar(
        bar.bar_type,
        bar.open,
        bar.high,
        bar.low,
        bar.close,
        bar.volume,
        ts_event,
        max(bar.ts_init, ts_event),
    )


class LighterDataClient(LiveMarketDataClient):
    """
    Lighter market data client for the Python ``TradingNode``.

    Quotes, trades, order book deltas/depth10 and closed external candles stream
    from the Lighter WebSocket; historical bars and recent trades come from REST.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        ws_client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: LighterInstrumentProvider,
        config: LighterDataClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or LIGHTER_VENUE.value),
            venue=LIGHTER_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )
        self._instrument_provider: LighterInstrumentProvider = instrument_provider
        self._config = config
        self._http_client = client
        self._ws_client = ws_client
        # Close time of the last bar published per bar type: websocket and REST deliver the same bar.
        self._bar_closed: dict[BarType, int] = {}
        self._bar_flush_tasks: dict[BarType, asyncio.Task] = {}
        environment = config.environment or nautilus_pyo3.LighterEnvironment.MAINNET
        self._log.info(f"config.environment={environment}", LogColor.BLUE)
        self._log.info(f"config.product_types={config.product_types}", LogColor.BLUE)

    @property
    def instrument_provider(self) -> LighterInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        if self._instrument_provider.count == 0:
            await self._instrument_provider.load_all_async()

        for pyo3_instrument in self._instrument_provider.instruments_pyo3():
            self._http_client.cache_instrument(pyo3_instrument)
            market_index = self._http_client.market_index(pyo3_instrument.id)
            if market_index is not None:
                self._ws_client.cache_instrument(market_index, pyo3_instrument)

        for instrument in self._instrument_provider.list_all():
            self._handle_data(instrument)

        await self._ws_client.connect(self._loop, self._handle_msg)
        self._log.info(f"Connected to WebSocket {self._ws_client.url}", LogColor.BLUE)

    async def _disconnect(self) -> None:
        for task in self._bar_flush_tasks.values():
            task.cancel()
        self._bar_flush_tasks.clear()
        await self._ws_client.close()
        self._log.info(f"Disconnected from WebSocket {self._ws_client.url}", LogColor.BLUE)

    def _handle_msg(self, msg: Any) -> None:
        try:
            if nautilus_pyo3.is_pycapsule(msg):
                data = capsule_to_data(msg)
                if isinstance(data, Bar):
                    self._publish_closed_bar(lighter_bar_at_close(data))
                else:
                    self._handle_data(data)
            elif isinstance(msg, nautilus_pyo3.FundingRateUpdate):
                self._handle_data(FundingRateUpdate.from_pyo3(msg))
            elif isinstance(msg, tuple):
                self._log.debug(f"Ignoring Lighter control message {msg[0]!r}")
            else:
                self._log.debug(f"Ignoring Lighter message {type(msg).__name__}")
        except Exception as e:
            self._log.exception("Error handling Lighter websocket message", e)

    # -- SUBSCRIPTIONS ----------------------------------------------------------------------------

    @staticmethod
    def _pyo3_id(instrument_id: InstrumentId) -> Any:
        return nautilus_pyo3.InstrumentId.from_str(instrument_id.value)

    async def _subscribe_instruments(self, command: SubscribeInstruments) -> None:
        pass  # Instruments are published on connect

    async def _subscribe_instrument(self, command: SubscribeInstrument) -> None:
        pass  # Instruments are published on connect

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        pass  # Lighter publishes no trading-status stream

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        if command.book_type != BookType.L2_MBP:
            self._log.warning(
                f"Book type {book_type_to_str(command.book_type)} not supported by Lighter, "
                "skipping subscription",
            )
            return
        await self._ws_client.subscribe_book(self._pyo3_id(command.instrument_id))

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        await self._ws_client.subscribe_book_depth10(self._pyo3_id(command.instrument_id))

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        await self._ws_client.subscribe_quotes(self._pyo3_id(command.instrument_id))

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        await self._ws_client.subscribe_trades(self._pyo3_id(command.instrument_id))

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        reason = lighter_bar_type_supported(command.bar_type)
        if reason is not None:
            self._log.error(f"Cannot subscribe to {command.bar_type}: {reason}")
            return
        await self._ws_client.subscribe_bars(nautilus_pyo3.BarType.from_str(str(command.bar_type)))
        # 仅订阅已验证的原生周期; 更长周期交给产品的统一合成器。
        if command.bar_type not in self._bar_flush_tasks:
            self._bar_flush_tasks[command.bar_type] = self.create_task(
                self._flush_bars(command.bar_type)
            )

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        pass

    async def _unsubscribe_instruments(self, command: UnsubscribeInstruments) -> None:
        pass

    async def _unsubscribe_instrument(self, command: UnsubscribeInstrument) -> None:
        pass

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        await self._ws_client.unsubscribe_book(self._pyo3_id(command.instrument_id))

    async def _unsubscribe_order_book_depth(self, command: UnsubscribeOrderBook) -> None:
        await self._ws_client.unsubscribe_book_depth10(self._pyo3_id(command.instrument_id))

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        await self._ws_client.unsubscribe_quotes(self._pyo3_id(command.instrument_id))

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        await self._ws_client.unsubscribe_trades(self._pyo3_id(command.instrument_id))

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        if lighter_bar_type_supported(command.bar_type) is not None:
            return
        task = self._bar_flush_tasks.pop(command.bar_type, None)
        if task is not None:
            task.cancel()
        await self._ws_client.unsubscribe_bars(
            nautilus_pyo3.BarType.from_str(str(command.bar_type)),
        )

    # -- REQUESTS ---------------------------------------------------------------------------------

    async def _request_instrument(self, request: RequestInstrument) -> None:
        instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            self._log.error(f"Lighter instrument not found: {request.instrument_id}")
            return
        self._handle_instrument(
            instrument,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_instruments(self, request: RequestInstruments) -> None:
        self._handle_instruments(
            request.venue,
            self._instrument_provider.list_all(),
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_quote_ticks(self, request: RequestQuoteTicks) -> None:
        self._log.warning("Cannot request historical quotes: not supported by Lighter")

    async def _request_trade_ticks(self, request: RequestTradeTicks) -> None:
        limit = min(request.limit or 100, 100)
        try:
            pyo3_trades = await self._http_client.request_trades(
                self._pyo3_id(request.instrument_id),
                limit,
            )
        except Exception as e:
            self._log.exception(f"Error requesting trades for {request.instrument_id}", e)
            return
        trades = TradeTick.from_pyo3_list(pyo3_trades)
        self._handle_trade_ticks(
            request.instrument_id,
            trades,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_bars(self, request: RequestBars) -> None:
        reason = lighter_bar_type_supported(request.bar_type)
        if reason is not None:
            self._log.error(f"Cannot request {request.bar_type}: {reason}")
            return
        start = ensure_pydatetime_utc(request.start) if request.start else None
        end = ensure_pydatetime_utc(request.end) if request.end else None
        try:
            pyo3_bars = await self._http_client.request_bars(
                nautilus_pyo3.BarType.from_str(str(request.bar_type)),
                start,
                end,
                request.limit or None,
            )
        except Exception as e:
            self._log.exception(f"Error requesting bars for {request.bar_type}", e)
            return
        now = self._clock.timestamp_ns()
        bars = [
            bar
            for bar in (lighter_bar_at_close(bar) for bar in Bar.from_pyo3_list(pyo3_bars))
            if bar.ts_event <= now  # the candle still forming is not a bar yet
        ]
        self._handle_bars(
            request.bar_type,
            bars,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    # -- CLOSED BARS ------------------------------------------------------------------------------

    def _publish_closed_bar(self, bar: Bar) -> bool:
        """Publish ``bar`` (stamped at its close) unless it is still forming or already published."""
        last = self._bar_closed.get(bar.bar_type)
        if (last is not None and bar.ts_event <= last) or bar.ts_event > self._clock.timestamp_ns():
            return False
        if last is not None and bar.ts_event > last + bar_interval_ns(bar.bar_type):
            # 跳过缺口会让后续补发全部被去重丢弃; 等待 REST 补齐, 绝不伪造零成交 K 线。
            self._log.warning(
                f"Lighter candle gap before {bar.bar_type} at {bar.ts_event}; awaiting REST"
            )
            return False
        self._bar_closed[bar.bar_type] = bar.ts_event
        self._handle_data(bar)
        return True

    async def _flush_bars(self, bar_type: BarType) -> None:
        """After every close, publish the closed bar from REST when the websocket has not delivered it."""
        interval_ns = bar_interval_ns(bar_type)
        while True:
            now = self._clock.timestamp_ns()
            close = (now // interval_ns + 1) * interval_ns
            await asyncio.sleep((close - now) / 1_000_000_000 + LIGHTER_BAR_FLUSH_DELAY_SECS)
            for attempt in range(LIGHTER_BAR_FLUSH_ATTEMPTS):
                if self._bar_closed.get(bar_type, 0) >= close:
                    break
                if attempt:
                    await asyncio.sleep(LIGHTER_BAR_FLUSH_RETRY_SECS)
                try:
                    await self._fill_closed_bars(bar_type, close, interval_ns)
                except Exception as e:
                    self._log.warning(f"Could not read closed {bar_type} bars from REST: {e}")

    async def _fill_closed_bars(self, bar_type: BarType, close: int, interval_ns: int) -> None:
        """
        Publish the bars closing up to ``close``.

        After a published bar every later one is filled in, so a strategy sees no gap; before the first one
        only the bar closing at ``close`` is published, never an old bar.
        """
        last = self._bar_closed.get(bar_type)
        start = (
            last - interval_ns
            if last is not None
            else close - (LIGHTER_BAR_FLUSH_LOOKBACK + 1) * interval_ns
        )
        pyo3_bars = await self._http_client.request_bars(
            nautilus_pyo3.BarType.from_str(str(bar_type)),
            # The binding takes a stdlib datetime in ``timezone.utc`` (a pandas Timestamp is refused).
            datetime.fromtimestamp(start // 1_000_000_000, tz=UTC),
            datetime.fromtimestamp(close // 1_000_000_000, tz=UTC),
            500,  # 单次最多补一页, 长断线窗口逐次推进, 不一次拉取全部历史。
        )
        for bar in sorted(
            (lighter_bar_at_close(bar) for bar in Bar.from_pyo3_list(pyo3_bars)),
            key=lambda bar: bar.ts_event,
        ):
            if bar.ts_event > close or (last is None and bar.ts_event != close):
                continue
            self._publish_closed_bar(bar)
