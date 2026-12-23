"""Aster 公开行情：仅发布闭合 K 线，推送与限频尾部巡检共同触发 REST 补缺口。"""

from __future__ import annotations

import asyncio
import time

from nautilus_trader.adapters.aster.providers import symbol
from nautilus_trader.adapters.aster.websocket import AsterWebSocketClient
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar, BarType, QuoteTick, TradeTick, MarkPriceUpdate
from nautilus_trader.model.enums import AggressorSide, PriceType, bar_aggregation_to_str
from nautilus_trader.model.identifiers import ClientId, Venue, InstrumentId, TradeId


INTERVALS = {("MINUTE", n): f"{n}m" for n in (1, 3, 5, 15, 30)} | {
    ("HOUR", n): f"{n}h" for n in (1, 2, 4, 6, 8, 12)} | {("DAY", 1): "1d"}
BAR_TAIL_POLL_SECONDS = 1.0
BAR_RECOVERY_RETRY_SECONDS = 5.0


def interval(bar_type) -> str:
    if bar_type.spec.price_type != PriceType.LAST:
        raise ValueError("Aster only provides LAST candles")
    return INTERVALS[(bar_aggregation_to_str(bar_type.spec.aggregation), bar_type.spec.step)]


class AsterDataClient(LiveMarketDataClient):
    def __init__(self, loop, client, msgbus, cache, clock, instrument_provider, config, name=None) -> None:
        super().__init__(loop=loop, client_id=ClientId(name or "ASTER"), venue=Venue("ASTER"),
                         msgbus=msgbus, cache=cache, clock=clock, instrument_provider=instrument_provider, config=config)
        self._http = client
        self._provider = instrument_provider
        self._config = config
        self._bars = {}
        self._last = {}
        self._quotes = {}
        self._bar_lock = asyncio.Lock()
        self._failed = False
        self._catchup = None
        self._tail_watch_task = None
        self._bar_recovery_after = 0.0
        self._ws = AsterWebSocketClient(loop, config.resolved_base_url_ws(), self._message,
            proxy_url=config.proxy_url, recovered=self._recover, lost=self._lost)

    def opening_health_ok(self) -> bool:
        now = time.monotonic()
        return (not self._failed and self._ws.ready and self._ws.is_connected
                and not self._bar_tail_stale()
                and all(now - self._quotes.get(str(i.id), 0) < 30 for i in self._provider.get_all().values()))

    def _bar_tail_stale(self) -> bool:
        """已发布水位必须等于当前应闭合的边界；未来水位也不能证明健康。"""
        now = self._clock.timestamp_ns()
        for bar_type in tuple(self._bars.values()):
            step = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
            expected = now // step * step // 1_000_000
            if self._last.get(str(bar_type), 0) != expected:
                return True
        return False

    def _schedule_bar_recovery(self) -> None:
        """闭合推送和尾部巡检共用一个补查任务，网络失败时至少间隔5秒重试。"""
        if self._catchup is not None and not self._catchup.done():
            return
        now = time.monotonic()
        if now < self._bar_recovery_after:
            return
        self._bar_recovery_after = now + BAR_RECOVERY_RETRY_SECONDS
        self._failed = True
        self._catchup = self.create_task(self._catchup_bars())

    async def _watch_bar_tail(self) -> None:
        """Socket 在线不代表闭合推送完整；只在水位缺失或恢复失败时补查。"""
        while True:
            await asyncio.sleep(BAR_TAIL_POLL_SECONDS)
            if self._ws.ready and self._ws.is_connected and (self._failed or self._bar_tail_stale()):
                self._schedule_bar_recovery()

    def _lost(self) -> None:
        self._quotes.clear()

    async def _connect(self) -> None:
        await self._provider.initialize()
        for currency in self._provider.currencies().values():
            self._cache.add_currency(currency)
        for item in self._provider.get_all().values():
            self._cache.add_instrument(item)
            self._handle_data(item)
            await self._ws.subscribe(symbol(item.id).lower() + "@bookTicker")
        # 策略启动之前预订已确认的底层 K 线；不能等 on_start 才建立开仓所依赖的数据证明。
        for value in self._config.required_bar_types:
            bar_type = BarType.from_str(value)
            key = (symbol(bar_type.instrument_id), interval(bar_type))
            self._bars[key] = bar_type
            await self._ws.subscribe(key[0].lower() + "@kline_" + key[1])
        await self._ws.connect()
        if self._tail_watch_task is None or self._tail_watch_task.done():
            self._tail_watch_task = self.create_task(self._watch_bar_tail())

    async def _disconnect(self) -> None:
        # 先结束本连接拥有的补查任务，防止断开后旧任务继续发布行情。
        tasks = [task for task in (self._tail_watch_task, self._catchup) if task is not None]
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tail_watch_task = self._catchup = None
        await self._ws.disconnect()

    async def _recover(self) -> None:
        async with self._bar_lock:
            for bar_type in tuple(self._bars.values()):
                await self._backfill(bar_type)
        self._failed = False

    async def _subscribe_quote_ticks(self, command) -> None:
        await self._ws.subscribe(symbol(command.instrument_id).lower() + "@bookTicker")

    async def _unsubscribe_quote_ticks(self, command) -> None:
        # 健康门禁也消费报价；客户端存活期间保留每个已加载标的的报价订阅。
        pass

    async def _subscribe_trade_ticks(self, command) -> None:
        await self._ws.subscribe(symbol(command.instrument_id).lower() + "@aggTrade")

    async def _unsubscribe_trade_ticks(self, command) -> None:
        await self._ws.unsubscribe(symbol(command.instrument_id).lower() + "@aggTrade")

    async def _subscribe_mark_prices(self, command) -> None:
        await self._ws.subscribe(symbol(command.instrument_id).lower() + "@markPrice@1s")

    async def _unsubscribe_mark_prices(self, command) -> None:
        await self._ws.unsubscribe(symbol(command.instrument_id).lower() + "@markPrice@1s")

    async def _subscribe_bars(self, command) -> None:
        bar_type = command.bar_type
        resolution = interval(bar_type)
        key = (symbol(bar_type.instrument_id), resolution)
        self._bars[key] = bar_type
        self._failed = True
        try:
            # 在持锁补查期间排队实时事件，防止新收盘事件越过历史缺口。
            async with self._bar_lock:
                await self._ws.subscribe(key[0].lower() + "@kline_" + resolution)
                await self._backfill(bar_type)
            self._failed = False
        except Exception as error:
            self._failed = True
            self._log.warning(f"Aster candle recovery incomplete ({type(error).__name__})")
            raise

    async def _unsubscribe_bars(self, command) -> None:
        key = (symbol(command.bar_type.instrument_id), interval(command.bar_type))
        self._bars.pop(key, None)
        await self._ws.unsubscribe(key[0].lower() + "@kline_" + key[1])

    async def _subscribe_instrument_status(self, command) -> None:
        pass

    async def _unsubscribe_instrument_status(self, command) -> None:
        pass

    async def _request_bars(self, request) -> None:
        end = int(request.end.timestamp() * 1000) if request.end else int(time.time() * 1000)
        step = int(request.bar_type.spec.timedelta.total_seconds() * 1000)
        start = int(request.start.timestamp() * 1000) if request.start else end - step * (request.limit or 1000)
        bars = await self._history(request.bar_type, start, end)
        self._handle_bars(request.bar_type, bars[-request.limit:] if request.limit else bars,
                          request.id, request.start, request.end, request.params)

    async def _history(self, bar_type, start: int, end: int) -> list:
        step = int(bar_type.spec.timedelta.total_seconds() * 1000)
        stop = min(end, int(time.time() * 1000))
        rows = {}
        cursor = start
        for _ in range(20):
            page = await self._http.request("GET", "/fapi/v3/klines", {"symbol": symbol(bar_type.instrument_id),
                "interval": interval(bar_type), "startTime": cursor, "endTime": stop, "limit": 1000})
            if not isinstance(page, list):
                raise ValueError("Invalid Aster candle page")
            for row in page:
                opened = int(row[0])
                if opened >= start and opened + step <= stop:
                    rows[opened] = self._bar(bar_type, row)
            if not page or len(page) < 1000 or int(page[-1][0]) + step >= stop:
                return [rows[key] for key in sorted(rows)]
            following = int(page[-1][0]) + step
            if following <= cursor:
                raise ValueError("Aster candle page did not advance")
            cursor = following
        raise ValueError("Aster candle recovery exceeded bounded page limit")

    async def _backfill(self, bar_type) -> None:
        step = int(bar_type.spec.timedelta.total_seconds() * 1000)
        last = self._last.get(str(bar_type))
        now = int(time.time() * 1000)
        start = last if last is not None else (now // step - 1) * step
        bars = await self._history(bar_type, start, now)
        for bar in bars:
            self._publish_bar(bar)
        if self._last.get(str(bar_type), 0) < (now // step) * step:
            raise ValueError("Aster closed candle tail is incomplete")

    def _bar(self, bar_type, row):
        item = self._provider.find(bar_type.instrument_id)
        step_ns = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)
        return Bar(bar_type, item.make_price(row[1]), item.make_price(row[2]), item.make_price(row[3]),
                   item.make_price(row[4]), item.make_qty(row[5]), int(row[0]) * 1_000_000 + step_ns,
                   self._clock.timestamp_ns())

    def _publish_bar(self, bar) -> None:
        key = str(bar.bar_type)
        end = bar.ts_event // 1_000_000
        previous = self._last.get(key)
        if previous is not None and end <= previous:
            return
        step = int(bar.bar_type.spec.timedelta.total_seconds() * 1000)
        if previous is not None and end != previous + step:
            raise ValueError("Aster closed candle gap")
        self._handle_data(bar)
        self._last[key] = end

    def _message(self, message) -> None:
        try:
            identity = InstrumentId.from_str(f"{message['s']}-PERP.ASTER")
            item = self._provider.find(identity)
            if item is None:
                return
            now = self._clock.timestamp_ns()
            ts = int(message.get("T", message.get("E", now // 1_000_000))) * 1_000_000
            kind = message.get("e")
            if kind == "bookTicker" or {"b", "B", "a", "A"}.issubset(message):
                self._handle_data(QuoteTick(identity, item.make_price(message["b"]), item.make_price(message["a"]),
                    item.make_qty(message["B"]), item.make_qty(message["A"]), ts, now))
                self._quotes[str(identity)] = time.monotonic()
            elif kind == "aggTrade":
                self._handle_data(TradeTick(identity, item.make_price(message["p"]), item.make_qty(message["q"]),
                    AggressorSide.SELLER if message["m"] else AggressorSide.BUYER,
                    TradeId(f"{message['s']}:{message['a']}"), ts, now))
            elif kind == "markPriceUpdate":
                self._handle_data(MarkPriceUpdate(identity, item.make_price(message["p"]), ts, now))
            elif kind == "kline" and message["k"]["x"] is True:
                # 用一个补查任务合并突发推送，队列不能随流量无限增长。
                self._schedule_bar_recovery()
        except (ValueError, KeyError, TypeError):
            self._failed = True

    async def _catchup_bars(self) -> None:
        try:
            await self._recover()
        except Exception:
            self._failed = True
