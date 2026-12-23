"""Kalshi perpetual market data client."""

from __future__ import annotations

import asyncio
import time
from collections import OrderedDict
from collections.abc import Mapping
from datetime import timedelta
from decimal import Decimal
from typing import Any

from nautilus_trader.adapters.kalshi.config import KalshiDataClientConfig
from nautilus_trader.adapters.kalshi.constants import KALSHI_MAX_CANDLES
from nautilus_trader.adapters.kalshi.constants import KALSHI_VENUE
from nautilus_trader.adapters.kalshi.http import KalshiHttpClient
from nautilus_trader.adapters.kalshi.http import KalshiSigner
from nautilus_trader.adapters.kalshi.parsing import KalshiBook
from nautilus_trader.adapters.kalshi.parsing import bar_from_kalshi_row
from nautilus_trader.adapters.kalshi.parsing import fill_candle_gaps
from nautilus_trader.adapters.kalshi.parsing import kalshi_candle_rows
from nautilus_trader.adapters.kalshi.parsing import kalshi_period_minutes
from nautilus_trader.adapters.kalshi.parsing import quote_from_kalshi_ticker
from nautilus_trader.adapters.kalshi.parsing import trade_from_kalshi
from nautilus_trader.adapters.kalshi.providers import KalshiInstrumentProvider
from nautilus_trader.adapters.kalshi.websocket import KalshiWebSocketClient
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.data.messages import RequestInstrument
from nautilus_trader.data.messages import RequestInstruments
from nautilus_trader.data.messages import SubscribeBars
from nautilus_trader.data.messages import SubscribeInstrumentClose
from nautilus_trader.data.messages import SubscribeInstrumentStatus
from nautilus_trader.data.messages import SubscribeOrderBook
from nautilus_trader.data.messages import SubscribeQuoteTicks
from nautilus_trader.data.messages import SubscribeTradeTicks
from nautilus_trader.data.messages import UnsubscribeInstrumentClose
from nautilus_trader.data.messages import UnsubscribeInstrumentStatus
from nautilus_trader.data.messages import UnsubscribeOrderBook
from nautilus_trader.data.messages import UnsubscribeQuoteTicks
from nautilus_trader.data.messages import UnsubscribeTradeTicks
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import PriceType
from nautilus_trader.model.enums import book_type_to_str
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import CryptoPerpetual


# 高频成交流只保留最近一万个唯一 ID, 防止长时间运行后内存持续增长。
_MAX_SEEN_TRADES_PER_INSTRUMENT = 10_000


class KalshiDataClient(LiveMarketDataClient):
    """
    Order book, quote and trade streams over the authenticated margin WebSocket.

    Kalshi pushes no candles: a run aggregates its bars from trades, so a request for an
    ``EXTERNAL`` subscription is an error rather than a silent absence of bars. Historical
    1-minute and 1-hour bars come from the candlestick endpoint of the same environment.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: KalshiHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: KalshiInstrumentProvider,
        config: KalshiDataClientConfig,
        name: str | None = None,
        websocket_client: KalshiWebSocketClient | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or KALSHI_VENUE.value),
            venue=KALSHI_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
            config=config,
        )
        if not config.api_key or not config.api_secret:
            raise ValueError("The Kalshi WebSocket requires api_key and api_secret even for market data")
        self._http_client = client
        self._instrument_provider = instrument_provider
        self._ws_client = websocket_client or KalshiWebSocketClient(
            loop=loop,
            url=config.resolved_base_url_ws(),
            signer=KalshiSigner(config.api_key, config.api_secret),
            handler=self._handle_ws_message,
            proxy_url=config.proxy_url,
            logger=self._log,
        )
        self._books: dict[str, KalshiBook] = {}
        self._book_seq: int | None = None
        self._by_ticker: dict[str, CryptoPerpetual] = {}
        self._quote_ids: set[InstrumentId] = set()
        self._trade_ids: set[InstrumentId] = set()
        # 按订阅隔离历史边界和近期成交; 自动重连保留, 退订后释放。
        self._trade_sessions: dict[InstrumentId, object] = {}
        self._history_close_ns: dict[InstrumentId, int] = {}
        self._seen_trades: dict[InstrumentId, OrderedDict[str, None]] = {}

    @property
    def instrument_provider(self) -> KalshiInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        for currency in self._instrument_provider.currencies().values():
            self._cache.add_currency(currency)
        for instrument in self._instrument_provider.get_all().values():
            self._by_ticker[instrument.raw_symbol.value] = instrument
            self._handle_data(instrument)
        await self._ws_client.connect()

    async def _disconnect(self) -> None:
        await self._ws_client.disconnect()

    # -- SUBSCRIPTIONS -------------------------------------------------------------------------

    def _ticker(self, instrument_id: InstrumentId) -> str:
        instrument = self._instrument_provider.find(instrument_id)
        if instrument is None:
            raise ValueError(f"Kalshi instrument {instrument_id} is not loaded")
        return instrument.raw_symbol.value

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        if command.book_type != BookType.L2_MBP:
            raise ValueError(f"Kalshi supports only L2_MBP order books, was {book_type_to_str(command.book_type)}")
        await self._ws_client.subscribe("orderbook_delta", self._ticker(command.instrument_id))

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        self._quote_ids.add(command.instrument_id)
        await self._ws_client.subscribe("ticker", self._ticker(command.instrument_id))

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        self._trade_ids.add(command.instrument_id)
        self._trade_sessions.setdefault(command.instrument_id, object())
        await self._ws_client.subscribe("trade", self._ticker(command.instrument_id))

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        self._log.error(
            f"Kalshi pushes no candles, cannot subscribe to {command.bar_type}: use an INTERNAL bar aggregated from trades",
        )

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        self._log.debug(f"Kalshi streams no instrument status for {command.instrument_id}")

    async def _subscribe_instrument_close(self, command: SubscribeInstrumentClose) -> None:
        self._log.debug(f"Kalshi perpetuals have no instrument close for {command.instrument_id}")

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        ticker = self._ticker(command.instrument_id)
        await self._ws_client.unsubscribe("orderbook_delta", ticker)
        self._books.pop(ticker, None)

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        self._quote_ids.discard(command.instrument_id)
        await self._ws_client.unsubscribe("ticker", self._ticker(command.instrument_id))

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        self._trade_ids.discard(command.instrument_id)
        self._trade_sessions.pop(command.instrument_id, None)
        self._history_close_ns.pop(command.instrument_id, None)
        self._seen_trades.pop(command.instrument_id, None)
        await self._ws_client.unsubscribe("trade", self._ticker(command.instrument_id))

    # -- REQUESTS ------------------------------------------------------------------------------

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        del command

    async def _unsubscribe_instrument_close(self, command: UnsubscribeInstrumentClose) -> None:
        del command

    async def _request_instrument(self, request: RequestInstrument) -> None:
        instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            await self._instrument_provider.load_async(request.instrument_id)
            instrument = self._instrument_provider.find(request.instrument_id)
        if instrument is None:
            self._log.error(f"Cannot find Kalshi instrument {request.instrument_id}")
            return
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request: RequestInstruments) -> None:
        self._handle_instruments(
            request.venue,
            list(self._instrument_provider.get_all().values()),
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_bars(self, request: RequestBars) -> None:
        instrument_id = request.bar_type.instrument_id
        # 策略通常先请求预热再订阅实时行情, 两者必须共用同一生命周期标记。
        uses_trades = request.bar_type.is_internally_aggregated() and request.bar_type.spec.price_type == PriceType.LAST
        session = self._trade_sessions.setdefault(instrument_id, object()) if uses_trades else None
        try:
            bars = await self._fetch_bars(request)
        except Exception as exc:
            self._log.error(f"Cannot request Kalshi bars for {request.bar_type}: {exc}")
            bars = []
        if bars and session is not None and self._trade_sessions.get(instrument_id) is session:
            # 仅使用实际返回的已闭合历史; 请求截止时间和未闭合蜡烛不能充当覆盖证据。
            end_ns = self._clock.timestamp_ns()
            if request.end is not None:
                end_ns = min(end_ns, int(request.end.timestamp() * 1_000_000_000))
            close_ns = max((bar.ts_event for bar in bars if bar.ts_event <= end_ns), default=0)
            self._history_close_ns[instrument_id] = max(self._history_close_ns.get(instrument_id, 0), close_ns)
        self._handle_bars(request.bar_type, bars, request.id, request.start, request.end, request.params)

    async def _fetch_bars(self, request: RequestBars) -> list[Bar]:
        bar_type = request.bar_type
        step: timedelta = bar_type.spec.timedelta
        step_secs = int(step.total_seconds())
        period = kalshi_period_minutes(step_secs)
        if period == 1440:
            raise ValueError("Kalshi daily candles close at New York midnight; build 1-DAY bars from 1-HOUR bars")
        instrument = self._instrument_provider.find(bar_type.instrument_id)
        if instrument is None:
            raise ValueError(f"Kalshi instrument {bar_type.instrument_id} is not loaded")
        end = int(request.end.timestamp()) if request.end is not None else int(time.time())
        if request.start is not None:
            start = int(request.start.timestamp())
        else:
            start = end - step_secs * (request.limit or 500)
        size = Decimal(str(instrument.multiplier))
        path = f"/margin/markets/{instrument.raw_symbol.value}/candlesticks"
        rows = []
        cursor = start
        while cursor < end:
            window_end = min(cursor + step_secs * (KALSHI_MAX_CANDLES - 1), end)
            payload: Any = await self._http_client.request(
                "GET",
                path,
                params={"start_ts": cursor, "end_ts": window_end, "period_interval": period},
            )
            rows.extend(kalshi_candle_rows(payload.get("candlesticks") or [], size))
            cursor = window_end
        now_ns = self._clock.timestamp_ns()
        closed = sorted({row[0]: row for row in rows if row[0] <= now_ns}.values(), key=lambda row: row[0])
        filled = fill_candle_gaps(closed, step_secs * 1_000_000_000)
        bars = [bar_from_kalshi_row(bar_type, row, instrument.price_precision, instrument.size_precision) for row in filled]
        return bars[-request.limit :] if request.limit else bars

    # -- STREAM --------------------------------------------------------------------------------

    def _handle_ws_message(self, message: dict[str, Any]) -> None:
        try:
            kind = message.get("type")
            body = message.get("msg") or {}
            ts_init = self._clock.timestamp_ns()
            if kind == "orderbook_snapshot":
                self._handle_book_snapshot(message, body, ts_init)
            elif kind == "orderbook_delta":
                self._handle_book_delta(message, body, ts_init)
            elif kind == "ticker":
                self._handle_ticker(message, body, ts_init)
            elif kind == "trade":
                self._handle_trade(body, ts_init)
        except Exception as exc:
            self._log.error(f"Failed to handle Kalshi WebSocket message: {exc}")

    def _handle_book_snapshot(self, message: Mapping[str, Any], body: Mapping[str, Any], ts_init: int) -> None:
        ticker = str(body["market_ticker"])
        instrument = self._by_ticker.get(ticker)
        if instrument is None:
            return
        book = self._books.setdefault(ticker, KalshiBook(instrument))
        sequence = int(message.get("seq") or 0)
        self._book_seq = sequence
        ts_event = int(message.get("sending_ts_ms") or 0) * 1_000_000 or ts_init
        self._handle_data(book.snapshot(body.get("bid") or [], body.get("ask") or [], sequence, ts_event, ts_init))

    def _handle_book_delta(self, message: Mapping[str, Any], body: Mapping[str, Any], ts_init: int) -> None:
        ticker = str(body["market_ticker"])
        book = self._books.get(ticker)
        sequence = int(message.get("seq") or 0)
        if self._book_seq is not None and sequence != self._book_seq + 1:
            # ``seq`` counts the whole subscription, so every subscribed book is suspect after a gap.
            self._log.warning(f"Kalshi order book gap: expected seq {self._book_seq + 1}, was {sequence}; resyncing")
            self._book_seq = None
            for subscribed in list(self._books):
                self.create_task(self._ws_client.request_snapshot(subscribed))
            return
        if self._book_seq is None:
            return  # waiting for the snapshot that follows a gap
        self._book_seq = sequence
        if book is None:
            return
        ts_event = int(body.get("ts_ms") or 0) * 1_000_000 or ts_init
        self._handle_data(book.apply(body["side"], body["price"], body["delta"], sequence, ts_event, ts_init))

    def _handle_ticker(self, message: Mapping[str, Any], body: Mapping[str, Any], ts_init: int) -> None:
        instrument = self._by_ticker.get(str(body.get("market_ticker")))
        if instrument is None or instrument.id not in self._quote_ids:
            return
        ts_event = int(message.get("sending_ts_ms") or 0) * 1_000_000 or ts_init
        quote = quote_from_kalshi_ticker(instrument, body, ts_event, ts_init)
        if quote is not None:
            self._handle_data(quote)

    def _handle_trade(self, body: Mapping[str, Any], ts_init: int) -> None:
        instrument = self._by_ticker.get(str(body.get("market_ticker")))
        if instrument is None or instrument.id not in self._trade_ids:
            return
        trade = trade_from_kalshi(instrument, body, ts_init)
        # Kalshi 蜡烛以收盘时间标记, 截止点及之前的成交已由历史覆盖。
        if trade.ts_event <= self._history_close_ns.get(instrument.id, -1):
            return
        seen = self._seen_trades.get(instrument.id)
        if seen is None:
            seen = OrderedDict()
            self._seen_trades[instrument.id] = seen
        trade_id = str(trade.trade_id)
        if trade_id in seen:
            return
        seen[trade_id] = None
        if len(seen) > _MAX_SEEN_TRADES_PER_INSTRUMENT:
            seen.popitem(last=False)
        self._handle_data(trade)
