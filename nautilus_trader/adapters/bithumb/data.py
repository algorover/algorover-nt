"""Bithumb public market data. Candles are REST; the node aggregates live bars from trades."""

from __future__ import annotations

import asyncio
from collections import deque
from datetime import timedelta
from decimal import Decimal

from nautilus_trader.adapters.bithumb.config import BithumbDataClientConfig
from nautilus_trader.adapters.bithumb.constants import BITHUMB_VENUE
from nautilus_trader.adapters.bithumb.history import closed_candles
from nautilus_trader.adapters.bithumb.history import minute_unit
from nautilus_trader.adapters.bithumb.http import BithumbHttpClient
from nautilus_trader.adapters.bithumb.parsing import aggressor
from nautilus_trader.adapters.bithumb.providers import BithumbInstrumentProvider
from nautilus_trader.adapters.bithumb.symbol import market_from_instrument_id
from nautilus_trader.adapters.bithumb.websocket import BithumbWebSocketClient
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.data.messages import RequestBars
from nautilus_trader.data.messages import SubscribeBars
from nautilus_trader.data.messages import SubscribeInstrumentClose
from nautilus_trader.data.messages import SubscribeInstrumentStatus
from nautilus_trader.data.messages import SubscribeMarkPrices
from nautilus_trader.data.messages import SubscribeOrderBook
from nautilus_trader.data.messages import SubscribeQuoteTicks
from nautilus_trader.data.messages import SubscribeTradeTicks
from nautilus_trader.data.messages import UnsubscribeInstrumentClose
from nautilus_trader.data.messages import UnsubscribeInstrumentStatus
from nautilus_trader.data.messages import UnsubscribeMarkPrices
from nautilus_trader.data.messages import UnsubscribeOrderBook
from nautilus_trader.data.messages import UnsubscribeQuoteTicks
from nautilus_trader.data.messages import UnsubscribeTradeTicks
from nautilus_trader.live.data_client import LiveMarketDataClient
from nautilus_trader.model.data import Bar
from nautilus_trader.model.data import BookOrder
from nautilus_trader.model.data import OrderBookDelta
from nautilus_trader.model.data import OrderBookDeltas
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.data import TradeTick
from nautilus_trader.model.enums import BookAction
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import RecordFlag
from nautilus_trader.model.enums import book_type_to_str
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


# Public trade ids remembered per market. The venue does not promise ``sequential_id`` order,
# so a replay is recognised by id, within this many of the market's latest trades.
_SEEN_TRADE_IDS = 10_000


class BithumbDataClient(LiveMarketDataClient):
    """Quotes, trades and L2 books from the public websocket. Spot has no mark price."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: BithumbHttpClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: BithumbInstrumentProvider,
        config: BithumbDataClientConfig,
        name: str | None = None,
        websocket_client: BithumbWebSocketClient | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or BITHUMB_VENUE.value),
            venue=BITHUMB_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
            config=config,
        )
        self._http_client = client
        self._instrument_provider = instrument_provider
        self._seen_trade_ids: dict[InstrumentId, tuple[set[str], deque[str]]] = {}
        self._ws_client = websocket_client or BithumbWebSocketClient(
            loop=loop,
            url=config.resolved_base_url_ws(),
            handler=self._handle_ws_message,
            proxy_url=config.proxy_url,
            logger=self._log,
        )

    @property
    def instrument_provider(self) -> BithumbInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        for item in self._instrument_provider.currencies().values():
            self._cache.add_currency(item)
        for instrument in self._instrument_provider.get_all().values():
            self._cache.add_instrument(instrument)
            self._handle_data(instrument)
        await self._ws_client.connect()

    async def _disconnect(self) -> None:
        await self._ws_client.disconnect()

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        if command.book_type != BookType.L2_MBP:
            raise ValueError(f"Bithumb supports only L2_MBP order books, was {book_type_to_str(command.book_type)}")
        await self._ws_client.subscribe_orderbook(self._market(command.instrument_id))

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        await self._ws_client.subscribe_orderbook(self._market(command.instrument_id))

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        await self._ws_client.subscribe_trades(self._market(command.instrument_id))

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        self._log.error(
            f"Bithumb pushes no candles, cannot subscribe to {command.bar_type}: "
            "use an INTERNAL bar aggregated from trades",
        )

    async def _subscribe_mark_prices(self, command: SubscribeMarkPrices) -> None:
        del command  # Spot has no mark. A no-op avoids treating the missing stream as a fault.

    async def _unsubscribe_mark_prices(self, command: UnsubscribeMarkPrices) -> None:
        del command

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        self._log.debug(f"Bithumb streams no instrument status for {command.instrument_id}")

    async def _subscribe_instrument_close(self, command: SubscribeInstrumentClose) -> None:
        self._log.debug(f"Bithumb spot has no instrument close for {command.instrument_id}")

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        await self._ws_client.unsubscribe_orderbook(self._market(command.instrument_id))

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        await self._ws_client.unsubscribe_orderbook(self._market(command.instrument_id))

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        await self._ws_client.unsubscribe_trades(self._market(command.instrument_id))

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        del command

    async def _unsubscribe_instrument_close(self, command: UnsubscribeInstrumentClose) -> None:
        del command

    async def _request_bars(self, request: RequestBars) -> None:
        try:
            bars = await asyncio.to_thread(self._fetch_bars, request)
        except Exception as exc:
            self._log.error(f"Cannot request Bithumb bars for {request.bar_type}: {exc}")
            bars = []
        self._handle_bars(request.bar_type, bars, request.id, request.start, request.end, request.params)

    def _fetch_bars(self, request: RequestBars) -> list[Bar]:
        bar_type = request.bar_type
        step: timedelta = bar_type.spec.timedelta
        from nautilus_trader.model.enums import bar_aggregation_to_str

        unit = minute_unit(bar_type.spec.step, bar_aggregation_to_str(bar_type.spec.aggregation))
        if unit is None:
            raise ValueError(f"Bithumb does not provide {bar_type.spec} candles")
        instrument = self._instrument_provider.find(bar_type.instrument_id)
        if instrument is None:
            raise ValueError(f"Bithumb instrument {bar_type.instrument_id} is not loaded")
        end_ns = request.end.timestamp() if request.end is not None else self._clock.timestamp()
        if request.start is not None:
            start_ns = request.start.timestamp()
        else:
            start_ns = end_ns - step.total_seconds() * (request.limit or 200)
        rows = closed_candles(
            self._http_client,
            instrument.raw_symbol.value,
            unit,
            int(start_ns * 1000),
            int(end_ns * 1000),
            int(self._clock.timestamp() * 1000),
        )
        bars = [_bar(bar_type, row, instrument.price_precision, instrument.size_precision) for row in rows]
        return bars[-request.limit :] if request.limit else bars

    def _handle_ws_message(self, message: dict) -> None:
        try:
            kind = message.get("type")
            if kind == "trade":
                self._on_trade(message)
            elif kind == "orderbook":
                self._on_book(message)
        except Exception as exc:
            self._log.exception(f"Bithumb websocket message failed: {exc}")

    def _on_trade(self, message: dict) -> None:
        instrument = self._instrument(str(message.get("code") or ""))
        if instrument is None:
            return
        price = instrument.make_price(message["trade_price"])
        size = instrument.make_qty(message["trade_volume"])
        ts_event = int(message.get("trade_timestamp") or message.get("timestamp") or 0) * 1_000_000
        sequential_id = str(message.get("sequential_id") or "")
        # A redelivered trade is the same execution: counting it again doubles the bar volume (EP-509).
        if sequential_id and not self._first_delivery(instrument.id, sequential_id):
            return
        trade_id = sequential_id or f"{message.get('code')}-{ts_event}"
        tick = TradeTick(
            instrument_id=instrument.id,
            price=price,
            size=size,
            aggressor_side=aggressor(str(message.get("ask_bid") or "")),
            trade_id=TradeId(trade_id),
            ts_event=ts_event,
            ts_init=self._clock.timestamp_ns(),
        )
        self._handle_data(tick)

    def _first_delivery(self, instrument_id: InstrumentId, trade_id: str) -> bool:
        seen, order = self._seen_trade_ids.setdefault(instrument_id, (set(), deque()))
        if trade_id in seen:
            return False
        seen.add(trade_id)
        order.append(trade_id)
        if len(order) > _SEEN_TRADE_IDS:
            seen.discard(order.popleft())
        return True

    def _on_book(self, message: dict) -> None:
        instrument = self._instrument(str(message.get("code") or ""))
        units = message.get("orderbook_units")
        if instrument is None or not isinstance(units, list) or not units:
            return
        top = units[0]
        ts_event = int(message.get("timestamp") or 0) * 1_000_000
        ts_init = self._clock.timestamp_ns()
        quote = QuoteTick(
            instrument_id=instrument.id,
            bid_price=instrument.make_price(top["bid_price"]),
            ask_price=instrument.make_price(top["ask_price"]),
            bid_size=instrument.make_qty(top["bid_size"]),
            ask_size=instrument.make_qty(top["ask_size"]),
            ts_event=ts_event,
            ts_init=ts_init,
        )
        self._handle_data(quote)
        rows = []
        for unit in units:
            for side, price_key, size_key in (
                (OrderSide.BUY, "bid_price", "bid_size"),
                (OrderSide.SELL, "ask_price", "ask_size"),
            ):
                rows.append((side, unit[price_key], unit[size_key]))
        deltas = [OrderBookDelta(
            instrument.id, BookAction.CLEAR, None,
            RecordFlag.F_SNAPSHOT if rows else RecordFlag.F_LAST, 0, ts_event, ts_init,
        )]
        for index, (side, price, size) in enumerate(rows):
            flags = RecordFlag.F_LAST if index == len(rows) - 1 else RecordFlag.F_SNAPSHOT
            deltas.append(OrderBookDelta(
                instrument.id, BookAction.ADD,
                BookOrder(side, instrument.make_price(price), instrument.make_qty(size), 0),
                flags, 0, ts_event, ts_init,
            ))
        self._handle_data(OrderBookDeltas(instrument.id, deltas))

    def _market(self, instrument_id: InstrumentId) -> str:
        instrument = self._instrument_provider.find(instrument_id)
        if instrument is None:
            return market_from_instrument_id(instrument_id)
        return instrument.raw_symbol.value

    def _instrument(self, market: str):
        if not market:
            return None
        return self._instrument_provider.find(instrument_id_from_safe(market))


def instrument_id_from_safe(market: str):
    from nautilus_trader.adapters.bithumb.symbol import instrument_id_from_market

    return instrument_id_from_market(market)


def _bar(bar_type, row, price_precision: int, size_precision: int) -> Bar:
    open_ms, open_, high, low, close, volume = row
    step_ns = int(bar_type.spec.timedelta.total_seconds() * 1_000_000_000)

    def fit(value: object, precision: int) -> Decimal:
        return Decimal(f"{Decimal(str(value)):.{precision}f}")

    quantity = fit(volume, size_precision)
    size = Quantity.zero(size_precision) if quantity == 0 else Quantity(quantity, size_precision)
    close_ns = int(open_ms) * 1_000_000 + step_ns
    return Bar(
        bar_type=bar_type,
        open=Price(fit(open_, price_precision), price_precision),
        high=Price(fit(high, price_precision), price_precision),
        low=Price(fit(low, price_precision), price_precision),
        close=Price(fit(close, price_precision), price_precision),
        volume=size,
        ts_event=close_ns,
        ts_init=close_ns,
    )
