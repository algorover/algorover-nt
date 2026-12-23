import asyncio
import ssl
from collections import OrderedDict
from contextlib import AsyncExitStack
from datetime import UTC, datetime

from nautilus_trader.adapters.coinbase_intl.constants import CANDLE_MINUTES, COINBASE_INTL, COINBASE_INTL_VENUE
from nautilus_trader.adapters.coinbase_intl.parsing import chart_rows
from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseStream, certificate_bundle, sdk_result
from nautilus_trader.adapters.coinbase_intl.symbol import coinbase_instrument_id, instrument_name
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar, BarType, QuoteTick, TradeTick
from nautilus_trader.model.enums import AggressorSide, PriceType
from nautilus_trader.model.identifiers import ClientId, TradeId


def bar_channel(bar_type):
    from coinbase.deribit._generated.channels import chart_trades_instrument_name_resolution

    minutes = int(bar_type.spec.timedelta.total_seconds()) // 60
    if (minutes not in CANDLE_MINUTES or bar_type.spec.price_type != PriceType.LAST
            or bar_type.spec.timedelta.total_seconds() != minutes * 60):
        raise ValueError(f"Unsupported Coinbase source bar {bar_type}")
    return chart_trades_instrument_name_resolution(instrument_name(str(bar_type.instrument_id)), str(minutes))


def quote_channel(identity):
    from coinbase.deribit._generated.channels import ticker_instrument_name_interval

    return ticker_instrument_name_interval(instrument_name(str(identity)), "100ms")


def trade_channel(identity):
    from coinbase.deribit._generated.channels import trades_instrument_name_interval

    return trades_instrument_name_interval(instrument_name(str(identity)), "100ms")


def close_time(milliseconds):
    return datetime.fromtimestamp(milliseconds / 1000, UTC).isoformat() if milliseconds is not None else "none"


class CoinbaseIntlDataClient(LiveMarketDataClient):
    def __init__(self, loop, rest, provider, name, config, msgbus, cache, clock):
        from coinbase.deribit.constants import DERIBIT_WS_URL
        from nautilus_trader.adapters.coinbase_intl.transport import RoutedWebSocket

        super().__init__(loop=loop, client_id=ClientId(name or COINBASE_INTL), venue=COINBASE_INTL_VENUE,
                         msgbus=msgbus, cache=cache, clock=clock, instrument_provider=provider, config=config)
        self._rest = rest
        self._provider = provider
        self._bars = {bar_channel(bar): bar for bar in map(BarType.from_str, config.required_bar_types)}
        self._quotes = {}
        self._required_quotes = set(config.instrument_provider.load_ids or ())
        self._required_bars = set(self._bars)
        self._last = {}
        self._current = {}
        self._trades = OrderedDict()
        self._history_lock = asyncio.Lock()
        self._tail_task = None
        self._stream = CoinbaseStream(loop, config.proxy_url, self._message, self._recover, self._log)
        self._chart_client = RoutedWebSocket(loop, api_key=None, api_secret=None, proxy_url=config.proxy_url,
                                             tls=ssl.create_default_context(cafile=certificate_bundle()), url=DERIBIT_WS_URL)

    def opening_health_ok(self):
        now = self._clock.timestamp_ns()
        for identity in self._required_quotes:
            quote = self._quotes.get(str(identity))
            if quote is None or not -5_000_000_000 <= now - quote <= 30_000_000_000:
                return False
        return self._stream.ready and all(
            self._last.get(key) == self._expected(bar) for key, bar in self._bars.items()
        )

    def _expected(self, bar):
        step = int(bar.spec.timedelta.total_seconds() * 1000)
        return (self._clock.timestamp_ns() // 1_000_000) // step * step

    async def _connect(self):
        await self._provider.initialize()
        for currency in self._provider.currencies().values():
            self._cache.add_currency(currency)
        for instrument in self._provider.get_all().values():
            self._cache.add_instrument(instrument)
            self._handle_data(instrument)
        channels = [quote_channel(i) for i in self._required_quotes]
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self._rest.close)
            cleanup.push_async_callback(asyncio.to_thread, self._chart_client.close)
            cleanup.push_async_callback(self._stream.close)
            await self._stream.start([*channels, *self._bars])
            self._tail_task = self.create_task(self._watch())
            cleanup.pop_all()

    async def _watch(self):
        while True:
            await asyncio.sleep(5)
            if not self._stream.has_channels:
                continue
            if not self._stream.ready:
                closes = ", ".join(f"{channel} last_close={close_time(self._last.get(channel))}" for channel in self._bars)
                self._stream.schedule_restore(closes)
            elif any(self._last.get(k) != self._expected(b) for k, b in self._bars.items()):
                self._stream.invalidate()

    async def _disconnect(self):
        if self._tail_task is not None:
            self._tail_task.cancel()
            await asyncio.gather(self._tail_task, return_exceptions=True)
        await self._stream.close()
        await asyncio.to_thread(self._chart_client.close)
        await self._rest.close()
        self._current.clear()
        self._quotes.clear()

    async def _add(self, channel):
        if not self._stream.has_channels and not self._stream.ready:
            await self._stream.start([channel])
        else:
            await self._stream.subscribe(channel)

    async def _remove(self, channel):
        await self._stream.unsubscribe(channel)
        if not self._stream.has_channels:
            await self._stream.close()

    async def _subscribe_quote_ticks(self, command):
        await self._add(quote_channel(command.instrument_id))

    async def _unsubscribe_quote_ticks(self, command):
        if str(command.instrument_id) not in {str(i) for i in self._required_quotes}:
            await self._remove(quote_channel(command.instrument_id))

    async def _subscribe_trade_ticks(self, command):
        await self._add(trade_channel(command.instrument_id))

    async def _unsubscribe_trade_ticks(self, command):
        await self._remove(trade_channel(command.instrument_id))

    async def _subscribe_bars(self, command):
        channel = bar_channel(command.bar_type)
        self._bars[channel] = command.bar_type
        await self._add(channel)
        await self._recover()

    async def _unsubscribe_bars(self, command):
        channel = bar_channel(command.bar_type)
        if channel not in self._required_bars:
            await self._remove(channel)
            self._bars.pop(channel, None)
            self._current.pop(channel, None)
            self._last.pop(channel, None)

    def _bar(self, bar_type, row):
        item = self._provider.find(bar_type.instrument_id)
        close = row[0] + int(bar_type.spec.timedelta.total_seconds() * 1000)
        return Bar(bar_type, *(item.make_price(v) for v in row[1:5]), item.make_qty(row[5]),
                   close * 1_000_000, self._clock.timestamp_ns())

    async def _history(self, bar_type, start, end):
        step = int(bar_type.spec.timedelta.total_seconds() * 1000)
        cursor = max(0, (start + step - 1) // step * step - step)
        now = self._clock.timestamp_ns() // 1_000_000
        last = min(now, end) // step * step - step
        if cursor > last:
            return []
        await asyncio.to_thread(self._chart_client.open)
        bars = []
        while cursor <= last:
            page_end = min(last, cursor + 999 * step)
            reply = await sdk_result(self._chart_client.public_get_tradingview_chart_data,
                                     instrument_name=instrument_name(str(bar_type.instrument_id)), resolution=str(step // 60_000),
                                     start_timestamp=cursor, end_timestamp=page_end)
            bars.extend(self._bar(bar_type, row) for row in chart_rows(reply, step, now)
                        if cursor <= row[0] <= page_end)
            cursor = page_end + step
        return bars

    async def _request_bars(self, request):
        bar_channel(request.bar_type)
        end = int(request.end.timestamp() * 1000) if request.end else self._clock.timestamp_ns() // 1_000_000
        step = int(request.bar_type.spec.timedelta.total_seconds() * 1000)
        start = int(request.start.timestamp() * 1000) if request.start else end - step * (request.limit or 1000)
        bars = await self._history(request.bar_type, start, end)
        self._handle_bars(request.bar_type, bars[-request.limit:] if request.limit else bars,
                          request.id, request.start, request.end, request.params)

    def _publish(self, channel, bar):
        close = bar.ts_event // 1_000_000
        previous = self._last.get(channel)
        if previous is not None:
            if close <= previous:
                return
            if close != previous + int(bar.bar_type.spec.timedelta.total_seconds() * 1000):
                raise ValueError("Coinbase closed bar sequence contains a gap")
        self._handle_data(bar)
        self._last[channel] = close

    async def _recover(self):
        async with self._history_lock:
            for channel, bar_type in tuple(self._bars.items()):
                expected = self._expected(bar_type)
                previous = self._last.get(channel)
                if previous == expected:
                    continue
                step = int(bar_type.spec.timedelta.total_seconds() * 1000)
                start = previous + step if previous is not None else expected
                try:
                    for bar in await self._history(bar_type, start, expected):
                        if channel in self._bars:
                            self._publish(channel, bar)
                    if channel in self._bars and self._last.get(channel) != expected:
                        raise ValueError("Coinbase closed bar history is incomplete")
                finally:
                    last = self._last.get(channel)
                    if channel in self._bars and last != expected:
                        missing = last + step if last is not None else start
                        self._log.warning(f"Coinbase chart history {channel}: last_close={close_time(last)}, "
                                          f"missing_close={close_time(missing)}, target_close={close_time(expected)}")

    def _message(self, channel, data):
        now = self._clock.timestamp_ns()
        if channel in self._bars:
            previous = self._current.get(channel)
            tick = int(data["tick"])
            if previous is not None and tick < previous["tick"]:
                return
            bar_type = self._bars[channel]
            step = int(bar_type.spec.timedelta.total_seconds() * 1000)
            if previous is not None and tick == previous["tick"] + step and not self._history_lock.locked():
                if self._last.get(channel) == previous["tick"]:
                    arrays = {k: [previous[k]] for k in ("open", "high", "low", "close", "volume", "cost")}
                    rows = chart_rows({"status": "ok", "ticks": [previous["tick"]], **arrays}, step, now // 1_000_000)
                    for row in rows:
                        self._publish(channel, self._bar(bar_type, row))
            self._current[channel] = data
            return
        kind, name, _ = channel.split(".")
        identity = coinbase_instrument_id(name)
        item = self._provider.find(identity)
        if kind == "ticker":
            if data["instrument_name"] != name:
                raise ValueError("Coinbase ticker instrument mismatch")
            ts = int(data["timestamp"]) * 1_000_000
            if data["best_bid_price"] is not None and data["best_ask_price"] is not None:
                self._handle_data(QuoteTick(identity, item.make_price(data["best_bid_price"]),
                    item.make_price(data["best_ask_price"]), item.make_qty(data["best_bid_amount"]),
                    item.make_qty(data["best_ask_amount"]), ts, now))
                self._quotes[str(identity)] = ts
        elif kind == "trades":
            for row in data:
                if row["instrument_name"] != name:
                    raise ValueError("Coinbase trade instrument mismatch")
                key = (name, str(row["trade_id"]))
                if key in self._trades:
                    continue
                side = {"buy": AggressorSide.BUYER, "sell": AggressorSide.SELLER}[row["direction"]]
                self._handle_data(TradeTick(identity, item.make_price(row["price"]), item.make_qty(row["amount"]),
                    side, TradeId(str(row["trade_id"])), int(row["timestamp"]) * 1_000_000, now))
                self._trades[key] = None
                if len(self._trades) > 8192:
                    self._trades.popitem(last=False)
