import asyncio
from collections import OrderedDict
from contextlib import AsyncExitStack

from nautilus_trader.adapters.htx import HTX
from nautilus_trader.adapters.htx.providers import base_quantity, number
from nautilus_trader.adapters.htx.transport import Stream
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar, BarType, MarkPriceUpdate, QuoteTick, TradeTick
from nautilus_trader.model.enums import AggressorSide, PriceType
from nautilus_trader.model.identifiers import ClientId, TradeId
from nautilus_trader.model.objects import Price


class HtxDataClient(LiveMarketDataClient):
    requires_official_mark_price = True

    def __init__(self, loop, name, config, provider, msgbus, cache, clock):
        super().__init__(loop=loop, client_id=ClientId(name or "HTX"), venue=HTX, msgbus=msgbus,
                         cache=cache, clock=clock, instrument_provider=provider, config=config)
        self.provider = provider
        self.api = provider.api
        self.stream = Stream(self.api, False, self._message, self._recover)
        self.mark_stream = Stream(self.api, False, self._mark_message,
                                  url=f"wss://{self.api.host}{self.api.mark_ws_path}")
        self.mark_lock = asyncio.Lock()
        self.last_mark_ts = {}
        self.required_ids = set(config.instrument_provider.load_ids or ())
        self.required_bars = tuple(map(BarType.from_str, config.required_bar_types))
        self.channels = {}
        self.bars = {}
        self.last_close = {}
        self.current = {}
        self.queued = {}
        self.quotes = {}
        self.trade_ids = OrderedDict()
        self.history_lock = asyncio.Lock()
        self.watcher = None

    def _channel(self, kind, identity, bar=None):
        item = self.provider.find(identity)
        if item is None:
            raise ValueError(f"HTX unknown instrument {identity}")
        period = int(bar.spec.timedelta.total_seconds()) if bar else 0
        if bar and (period not in self.api.periods or bar.spec.price_type != PriceType.LAST):
            raise ValueError(f"HTX unsupported bar type {bar}")
        channel = self.api.channel(kind, item.raw_symbol.value, period)
        self.channels[channel] = item
        if bar:
            self.bars[channel] = bar
        return channel

    def _latest(self, bar):
        period = int(bar.spec.timedelta.total_seconds())
        now = self._clock.timestamp_ns() // 10**9
        return now // period * period

    def opening_health_ok(self):
        now = self._clock.timestamp_ns()
        return (self.stream.healthy()
                and all(-5 * 10**9 <= now - self.quotes.get(i, 0) <= 30 * 10**9 for i in self.required_ids)
                and all(self.last_close.get(k) == self._latest(bar) for k, bar in self.bars.items()))

    async def _connect(self):
        await self.provider.initialize()
        for currency in self.provider.currencies().values():
            self._cache.add_currency(currency)
        for item in self.provider.get_all().values():
            self._cache.add_instrument(item)
            self._handle_data(item)
        initial = [self._channel("quote", i) for i in self.required_ids]
        initial.extend(self._channel("bar", b.instrument_id, b) for b in self.required_bars)
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.stream.close)
            await self.stream.start(initial)
            self.watcher = self.create_task(self._watch())
            cleanup.pop_all()

    async def _disconnect(self):
        if self.watcher:
            self.watcher.cancel()
            await asyncio.gather(self.watcher, return_exceptions=True)
        async with self.mark_lock:
            await asyncio.gather(self.stream.close(), self.mark_stream.close())

    async def _watch(self):
        while True:
            await asyncio.sleep(3)
            if self.stream.healthy():
                result, = await asyncio.gather(self._recover(), return_exceptions=True)
                if isinstance(result, Exception):
                    self._log.warning(f"HTX closed candle reconciliation failed: {result}")
            if self.mark_stream.channels and (self.mark_stream.socket is None or self.mark_stream.failure is not None):
                result, = await asyncio.gather(self._sync_marks(), return_exceptions=True)
                if isinstance(result, Exception):
                    self._log.warning(f"HTX mark price connection failed: {result}")

    async def _sync_marks(self, channel=None, subscribe=True):
        async with self.mark_lock, AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.mark_stream.close)
            if self.mark_stream.failure is not None:
                await self.mark_stream.close()
            if channel is not None:
                await self.mark_stream.change(channel, subscribe)
            if not self.mark_stream.channels:
                return
            if self.mark_stream.socket is None:
                await self.mark_stream.start(())
            cleanup.pop_all()

    async def _subscribe_mark_prices(self, command):
        await self._sync_marks(self._channel("mark", command.instrument_id))

    async def _unsubscribe_mark_prices(self, command):
        channel = self._channel("mark", command.instrument_id)
        await self._sync_marks(channel, False)
        self.last_mark_ts.pop(channel, None)

    def _mark_message(self, obj):
        now = self._clock.timestamp_ns()
        for key, kind, ts, values in self.api.public_events(obj):
            if kind != "mark" or key not in self.mark_stream.channels:
                continue
            item = self.channels[key]
            value = number(values[0])
            if value <= 0 or not 0 < ts <= now + 5_000_000_000:
                raise ValueError(f"HTX invalid mark price or event time for {item.id}")
            previous = self.last_mark_ts.get(key)
            if previous is None:
                cached = self._cache.mark_price(item.id)
                previous = cached.ts_event if cached is not None else 0
            if ts > previous:
                self._handle_data(MarkPriceUpdate(item.id, Price.from_str(str(value)), ts, now))
                self.last_mark_ts[key] = ts

    async def _subscribe_quote_ticks(self, command):
        await self.stream.change(self._channel("quote", command.instrument_id), True)

    async def _unsubscribe_quote_ticks(self, command):
        if command.instrument_id not in self.required_ids:
            await self.stream.change(self._channel("quote", command.instrument_id), False)

    async def _subscribe_trade_ticks(self, command):
        await self.stream.change(self._channel("trade", command.instrument_id), True)

    async def _unsubscribe_trade_ticks(self, command):
        await self.stream.change(self._channel("trade", command.instrument_id), False)

    async def _subscribe_bars(self, command):
        channel = self._channel("bar", command.bar_type.instrument_id, command.bar_type)
        await self.stream.change(channel, True)
        await self._recover()

    async def _unsubscribe_bars(self, command):
        if command.bar_type not in self.required_bars:
            channel = self._channel("bar", command.bar_type.instrument_id, command.bar_type)
            await self.stream.change(channel, False)
            for table in (self.bars, self.last_close, self.queued, self.current):
                table.pop(channel, None)

    def _bar(self, bar, opened, values):
        item = self.provider.find(bar.instrument_id)
        o, h, low, close, volume = map(number, values)
        if not 0 < low <= min(o, close) <= max(o, close) <= h or volume < 0:
            raise ValueError(f"HTX invalid OHLCV on {bar}")
        period = int(bar.spec.timedelta.total_seconds())
        if opened % period:
            raise ValueError(f"HTX invalid candle boundary on {bar}")
        return Bar(bar, *(item.make_price(v) for v in (o, h, low, close)), item.make_qty(volume),
                   (opened + period) * 10**9, self._clock.timestamp_ns())

    def _publish(self, key, close, values):
        bar = self.bars[key]
        period = int(bar.spec.timedelta.total_seconds())
        previous = self.last_close.get(key)
        if close > self._latest(bar) or (previous is not None and close <= previous):
            return
        if previous is None or close != previous + period or self.history_lock.locked():
            queued = self.queued.setdefault(key, {})
            if len(queued) < 128 or close in queued:
                queued[close] = values
            return
        self._handle_data(self._bar(bar, close - period, values))
        self.last_close[key] = close

    async def _recover(self):
        async with self.history_lock:
            for key, bar in tuple(self.bars.items()):
                period = int(bar.spec.timedelta.total_seconds())
                latest = self._latest(bar)
                previous = self.last_close.get(key, latest - period)
                if previous >= latest:
                    continue
                name = self.channels[key].raw_symbol.value
                history = {opened + period: values async for opened, *values
                           in self.api.candles(name, period, previous, latest - period)}
                if key not in self.bars:
                    continue
                queued = self.queued.pop(key, {})
                history.update({t: v for t, v in queued.items() if t not in history})
                for close in range(previous + period, latest + 1, period):
                    if close not in history:
                        raise ValueError(f"HTX {name} missing closed bar ending {close}")
                    self._handle_data(self._bar(bar, close - period, history[close]))
                    self.last_close[key] = close

    async def _request_bars(self, request):
        bar = request.bar_type
        period = int(bar.spec.timedelta.total_seconds())
        item = self.provider.find(bar.instrument_id)
        if bar.spec.price_type != PriceType.LAST or period not in self.api.periods:
            raise ValueError(f"HTX unsupported bar type {bar}")
        end = min(int(request.end.timestamp()), self._latest(bar)) if request.end else self._latest(bar)
        start = int(request.start.timestamp()) if request.start else end - (request.limit or 100) * period
        first = max(0, ((start + period - 1) // period - 1) * period)
        rows = {o: self._bar(bar, o, vals) async for o, *vals in
                self.api.candles(item.raw_symbol.value, period, first, end // period * period - period)}
        bars = [rows[t] for t in sorted(rows) if start <= t + period <= end]
        self._handle_bars(bar, bars[-request.limit:] if request.limit else bars,
                          request.id, request.start, request.end, request.params)

    def _message(self, obj):
        now = self._clock.timestamp_ns()
        for key, kind, ts, values in self.api.public_events(obj):
            if key not in self.stream.channels:
                continue
            item = self.channels[key]
            if kind == "quote":
                bid, bid_size, ask, ask_size = values
                if ts < self.quotes.get(item.id, 0):
                    continue
                self._handle_data(QuoteTick(item.id, item.make_price(bid), item.make_price(ask),
                                            base_quantity(item, bid_size), base_quantity(item, ask_size), ts, now))
                self.quotes[item.id] = ts
            elif kind == "trade":
                identifier, price, size, side = values
                mark = (item.id, str(identifier))
                if mark in self.trade_ids:
                    continue
                self.trade_ids[mark] = None
                if len(self.trade_ids) > 8192:
                    self.trade_ids.popitem(last=False)
                aggressor = {"buy": AggressorSide.BUYER, "sell": AggressorSide.SELLER}[side]
                self._handle_data(TradeTick(item.id, item.make_price(price), base_quantity(item, size),
                                            aggressor, TradeId(str(identifier)), ts, now))
            elif key in self.bars:
                period = int(self.bars[key].spec.timedelta.total_seconds())
                previous = self.current.get(key)
                if previous is not None and ts < previous[0]:
                    continue
                if self.api.environment == "live" and previous is not None and previous[0] < ts:
                    self._publish(key, previous[0] + period, previous[1])
                self.current[key] = (ts, values[:5])
                if values[5]:
                    self._publish(key, ts + period, values[:5])
