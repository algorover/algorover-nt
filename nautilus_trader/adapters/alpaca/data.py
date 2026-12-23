"""Alpaca live market data client (instruments and bars over REST)."""

from __future__ import annotations

import asyncio
from datetime import datetime
from datetime import time
from datetime import timezone
from typing import Any
from zoneinfo import ZoneInfo

from nautilus_trader.adapters.alpaca.config import AlpacaDataClientConfig
from nautilus_trader.adapters.alpaca.constants import ALPACA_VENUE
from nautilus_trader.adapters.alpaca.http import AlpacaHttpClient
from nautilus_trader.adapters.alpaca.providers import AlpacaInstrumentProvider
from nautilus_trader.adapters.alpaca.symbol import is_crypto_symbol
from nautilus_trader.adapters.alpaca.symbol import parse_alpaca_instrument_id
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.data.messages import RequestInstrument
from nautilus_trader.data.messages import RequestInstruments
from nautilus_trader.data.messages import RequestQuoteTicks
from nautilus_trader.data.messages import RequestTradeTicks
from nautilus_trader.data.messages import SubscribeBars
from nautilus_trader.data.messages import SubscribeInstrument
from nautilus_trader.data.messages import SubscribeInstruments
from nautilus_trader.data.messages import SubscribeInstrumentStatus
from nautilus_trader.data.messages import SubscribeMarkPrices
from nautilus_trader.data.messages import SubscribeOrderBook
from nautilus_trader.data.messages import SubscribeQuoteTicks
from nautilus_trader.data.messages import SubscribeTradeTicks
from nautilus_trader.data.messages import UnsubscribeBars
from nautilus_trader.data.messages import UnsubscribeInstrument
from nautilus_trader.data.messages import UnsubscribeInstruments
from nautilus_trader.data.messages import UnsubscribeInstrumentStatus
from nautilus_trader.data.messages import UnsubscribeMarkPrices
from nautilus_trader.data.messages import UnsubscribeOrderBook
from nautilus_trader.data.messages import UnsubscribeQuoteTicks
from nautilus_trader.data.messages import UnsubscribeTradeTicks
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BarType
from nautilus_trader.model.enums import BarAggregation
from nautilus_trader.model.enums import bar_aggregation_to_str
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.instruments import Instrument


_NY = ZoneInfo("America/New_York")
_RTH_START = time(9, 30)
_RTH_END = time(16, 0)


def alpaca_interval_from_bar_type(bar_type: BarType) -> str:
    """Return the Alpaca timeframe string for a Nautilus bar type."""
    aggregation = bar_type.spec.aggregation
    step = bar_type.spec.step
    if aggregation == BarAggregation.MINUTE and 1 <= step <= 59:
        return f"{step}Min"
    if aggregation == BarAggregation.HOUR and 1 <= step <= 23:
        return f"{step}Hour"
    if aggregation == BarAggregation.DAY and step == 1:
        return "1Day"
    if aggregation == BarAggregation.WEEK and step == 1:
        return "1Week"
    if aggregation == BarAggregation.MONTH and step in {1, 2, 3, 4, 6, 12}:
        return f"{step}Month"
    raise ValueError(
        f"Cannot convert {bar_type}: aggregation "
        f"{bar_aggregation_to_str(aggregation)} step {step} is not supported by Alpaca",
    )


def live_bar_is_current(ts_event: int, now_ns: int, interval_ns: int) -> bool:
    """Return whether a polled bar is recent enough to publish as a live signal.

    Alpaca's bar timestamp is the start of the interval, so a bar that just
    closed is about one interval old. Bars older than three intervals are a
    stale replay: the previous session after a closed-market start, or a gap
    replayed after reconnect. Those bars stay on the cursor and are not sent
    to strategy callbacks.
    """
    if ts_event <= 0 or now_ns <= 0 or interval_ns <= 0:
        return False
    age = now_ns - ts_event
    return -interval_ns <= age <= interval_ns * 3


_POLL_LOOKBACK_BARS = 5
_POLL_PAGE_LIMIT = 10
_POLL_GRACE_SECONDS = 3.0
_POLL_ALIGN_SPAN_NS = 1_800 * 1_000_000_000


def poll_delay_seconds(interval_ns: int, now_ns: int) -> float:
    """Return how long to wait before the next bar poll.

    Short intraday intervals divide the half hour, so Alpaca's bar boundaries
    line up with the epoch. Polling just after the next boundary delivers a bar
    a few seconds after it closes instead of up to one interval late. Other
    intervals keep the fixed one-interval wait.
    """
    fixed = max(interval_ns / 1_000_000_000, 15.0)
    if interval_ns <= 0 or now_ns <= 0 or _POLL_ALIGN_SPAN_NS % interval_ns != 0:
        return fixed
    to_boundary = (interval_ns - now_ns % interval_ns) / 1_000_000_000
    return to_boundary + _POLL_GRACE_SECONDS


def bar_is_regular_hours(ts: datetime, *, is_daily: bool) -> bool:
    """Return whether a bar timestamp falls in NYSE regular hours."""
    if is_daily:
        return True
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    local = ts.astimezone(_NY)
    if local.weekday() >= 5:
        return False
    return _RTH_START <= local.time() < _RTH_END


def _parse_ts(value: str) -> int:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1_000_000_000)


def bars_from_alpaca(
    bar_type: BarType,
    instrument: Instrument,
    rows: list[dict[str, Any]],
    *,
    use_regular_trading_hours: bool,
) -> list[Bar]:
    """Convert Alpaca bar rows into Nautilus bars."""
    is_daily = bar_type.spec.aggregation == BarAggregation.DAY
    bars: list[Bar] = []
    for row in rows:
        ts_event = _parse_ts(str(row["t"]))
        ts = datetime.fromtimestamp(ts_event / 1_000_000_000, tz=timezone.utc)
        if use_regular_trading_hours and not is_crypto_symbol(instrument.raw_symbol.value):
            if not bar_is_regular_hours(ts, is_daily=is_daily):
                continue
        bars.append(
            Bar(
                bar_type=bar_type,
                open=instrument.make_price(row["o"]),
                high=instrument.make_price(row["h"]),
                low=instrument.make_price(row["l"]),
                close=instrument.make_price(row["c"]),
                volume=instrument.make_qty(row.get("v") or 0, round_down=True),
                ts_event=ts_event,
                ts_init=ts_event,
            ),
        )
    return bars


class AlpacaDataClient(LiveMarketDataClient):
    """Alpaca data client: REST instruments and historical/live bars."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: AlpacaHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: AlpacaInstrumentProvider,
        config: AlpacaDataClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or ALPACA_VENUE.value),
            venue=ALPACA_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )
        self._http = client
        self._config = config
        self._bar_tasks: dict[BarType, asyncio.Task] = {}
        self._bar_cursors: dict[BarType, int] = {}

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        self._send_all_instruments_to_data_engine()

    def _send_all_instruments_to_data_engine(self) -> None:
        for currency in self._instrument_provider.currencies().values():
            self._cache.add_currency(currency)
        for instrument in self._instrument_provider.get_all().values():
            self._handle_data(instrument)

    async def _disconnect(self) -> None:
        for task in list(self._bar_tasks.values()):
            task.cancel()
        self._bar_tasks.clear()

    async def _subscribe_instrument(self, command: SubscribeInstrument) -> None:
        pass

    async def _subscribe_instruments(self, command: SubscribeInstruments) -> None:
        pass

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        self._log.warning("Alpaca order book subscriptions are not implemented")

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        self._log.warning("Alpaca order book subscriptions are not implemented")

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        self._log.warning("Alpaca quote subscriptions are not implemented")

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        self._log.warning("Alpaca trade subscriptions are not implemented")

    async def _subscribe_mark_prices(self, command: SubscribeMarkPrices) -> None:
        pass  # Equities have no exchange mark price.

    async def _unsubscribe_mark_prices(self, command: UnsubscribeMarkPrices) -> None:
        pass

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        bar_type = command.bar_type
        if bar_type in self._bar_tasks:
            return
        self._bar_tasks[bar_type] = self.create_task(self._poll_bars(bar_type))

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        pass

    async def _unsubscribe_instrument(self, command: UnsubscribeInstrument) -> None:
        pass

    async def _unsubscribe_instruments(self, command: UnsubscribeInstruments) -> None:
        pass

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        pass

    async def _unsubscribe_order_book_depth(self, command: UnsubscribeOrderBook) -> None:
        pass

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        pass

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        pass

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        task = self._bar_tasks.pop(command.bar_type, None)
        if task is not None:
            task.cancel()

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        pass

    async def _request_instrument(self, request: RequestInstrument) -> None:
        await self._instrument_provider.load_async(request.instrument_id)
        instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            self._log.error(f"Cannot find instrument {request.instrument_id} on Alpaca")
            return
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request: RequestInstruments) -> None:
        await self._instrument_provider.load_all_async()
        instruments = self._instrument_provider.list_all()
        self._handle_instruments(
            request.venue,
            instruments,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_bars(self, request: RequestBars) -> None:
        bars = await self._fetch_bars(request.bar_type, request.start, request.end, request.limit)
        self._handle_bars(request.bar_type, bars, request.id, request.start, request.end, request.params)

    async def _request_quote_ticks(self, request: RequestQuoteTicks) -> None:
        self._log.warning(f"Cannot request historical quotes for {request.instrument_id}")

    async def _request_trade_ticks(self, request: RequestTradeTicks) -> None:
        self._log.warning(f"Cannot request historical trades for {request.instrument_id}")

    async def _fetch_bars(
        self,
        bar_type: BarType,
        start: datetime | None,
        end: datetime | None,
        limit: int | None,
    ) -> list[Bar]:
        native, _listing = parse_alpaca_instrument_id(bar_type.instrument_id)
        instrument = self._cache.instrument(bar_type.instrument_id) or self._instrument_provider.find(
            bar_type.instrument_id,
        )
        if instrument is None:
            await self._instrument_provider.load_async(bar_type.instrument_id)
            instrument = self._instrument_provider.find(bar_type.instrument_id)
        if instrument is None:
            raise RuntimeError(f"Alpaca instrument {bar_type.instrument_id} is not loaded")

        timeframe = alpaca_interval_from_bar_type(bar_type)
        crypto = is_crypto_symbol(native)
        path = "/v1beta3/crypto/us/bars" if crypto else "/v2/stocks/bars"
        params: dict[str, Any] = {
            "symbols": native,
            "timeframe": timeframe,
            "limit": min(limit or 10000, 10000),
            "sort": "asc",
        }
        if start is not None:
            params["start"] = start.astimezone(timezone.utc).isoformat()
        if end is not None:
            params["end"] = end.astimezone(timezone.utc).isoformat()
        if not crypto:
            params["adjustment"] = self._config.adjustment
            params["feed"] = self._config.feed

        rows: list[dict[str, Any]] = []
        page_token: str | None = None
        while True:
            if page_token:
                params["page_token"] = page_token
            payload = await self._http.request("get", path, params, data=True)
            symbol_bars = (payload or {}).get("bars", {}).get(native) or []
            rows.extend(symbol_bars)
            page_token = (payload or {}).get("next_page_token")
            if not page_token:
                break

        return bars_from_alpaca(
            bar_type,
            instrument,
            rows,
            use_regular_trading_hours=self._config.use_regular_trading_hours,
        )

    async def _poll_bars(self, bar_type: BarType) -> None:
        interval_ns = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
        last_ts = self._bar_cursors.get(bar_type, 0)
        while True:
            try:
                # Without a start Alpaca begins at the session open and the page
                # loop in _fetch_bars walks the whole day on every poll. Ask only
                # for the last few bars so the window fits in a single page.
                window_start = max(self._clock.timestamp_ns() - interval_ns * _POLL_LOOKBACK_BARS, 0)
                start = datetime.fromtimestamp(window_start / 1_000_000_000, tz=timezone.utc)
                bars = await self._fetch_bars(bar_type, start, None, _POLL_PAGE_LIMIT)
                now_ns = self._clock.timestamp_ns()
                for bar in bars:
                    if bar.ts_event <= last_ts:
                        continue
                    last_ts = bar.ts_event
                    if live_bar_is_current(bar.ts_event, now_ns, interval_ns):
                        self._handle_data(bar)
                self._bar_cursors[bar_type] = last_ts
            except asyncio.CancelledError:
                self._bar_cursors[bar_type] = last_ts
                raise
            except Exception as exc:
                self._log.warning(f"Alpaca bar poll failed for {bar_type}: {exc}")
            await asyncio.sleep(poll_delay_seconds(interval_ns, self._clock.timestamp_ns()))
