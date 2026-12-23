"""Longbridge authenticated live market data client."""

from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from nautilus_trader.adapters.longbridge.config import LongbridgeDataClientConfig
from nautilus_trader.adapters.longbridge.constants import LONGBRIDGE_VENUE
from nautilus_trader.adapters.longbridge.parsing import bar_from_candlestick
from nautilus_trader.adapters.longbridge.parsing import datetime_to_ns
from nautilus_trader.adapters.longbridge.parsing import longbridge_period_from_bar_type
from nautilus_trader.adapters.longbridge.parsing import quote_tick_from_depth
from nautilus_trader.adapters.longbridge.parsing import trade_ticks_from_push
from nautilus_trader.adapters.longbridge.providers import LongbridgeInstrumentProvider
from nautilus_trader.adapters.longbridge.sdk import LongbridgeQuoteClient
from nautilus_trader.adapters.longbridge.symbol import longbridge_instrument_id
from nautilus_trader.adapters.longbridge.symbol import parse_longbridge_instrument_id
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
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Instrument


class LongbridgeDataClient(LiveMarketDataClient):
    """Stream depth-derived quotes, public trades, and confirmed candlesticks."""

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: LongbridgeQuoteClient,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: LongbridgeInstrumentProvider,
        config: LongbridgeDataClientConfig,
        name: str | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or LONGBRIDGE_VENUE.value),
            venue=LONGBRIDGE_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
            config=config,
        )
        self._client = client
        self._instrument_provider = instrument_provider
        self._bar_types: dict[tuple[str, str], BarType] = {}
        self._quote_symbols: set[str] = set()
        self._trade_symbols: set[str] = set()

    async def _connect(self) -> None:
        self._client.set_on_depth(self._handle_depth)
        self._client.set_on_trades(self._handle_trades)
        self._client.set_on_candlestick(self._handle_candlestick)
        await self._instrument_provider.initialize()

    async def _disconnect(self) -> None:
        try:
            for symbol in sorted(self._quote_symbols):
                await self._client.unsubscribe([symbol], ["Depth"])
            for symbol in sorted(self._trade_symbols):
                await self._client.unsubscribe([symbol], ["Trade"])
            for symbol, period in sorted(self._bar_types):
                await self._client.unsubscribe_candlesticks(symbol, period)
        finally:
            self._quote_symbols.clear()
            self._trade_symbols.clear()
            self._bar_types.clear()

    def _instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        return self._cache.instrument(instrument_id) or self._instrument_provider.find(
            instrument_id
        )

    async def _ensure_instrument(self, instrument_id: InstrumentId) -> Instrument:
        instrument = self._instrument(instrument_id)
        if instrument is None:
            await self._instrument_provider.load_async(instrument_id)
            instrument = self._instrument(instrument_id)
        if instrument is None:
            raise RuntimeError(f"Longbridge instrument {instrument_id} is not loaded")
        return instrument

    async def _subscribe_instrument(self, command: SubscribeInstrument) -> None:
        instrument = await self._ensure_instrument(command.instrument_id)
        self._handle_data(instrument)

    async def _subscribe_instruments(self, command: SubscribeInstruments) -> None:
        for instrument in self._instrument_provider.list_all():
            self._handle_data(instrument)

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        self._log.warning("Longbridge order book delta subscriptions are not supported")

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        self._log.warning("Longbridge fixed-depth subscriptions are not supported")

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        await self._ensure_instrument(command.instrument_id)
        native, market = parse_longbridge_instrument_id(command.instrument_id)
        symbol = f"{native}.{market}"
        if symbol not in self._quote_symbols:
            await self._client.subscribe([symbol], ["Depth"])
            self._quote_symbols.add(symbol)

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        await self._ensure_instrument(command.instrument_id)
        native, market = parse_longbridge_instrument_id(command.instrument_id)
        symbol = f"{native}.{market}"
        if symbol not in self._trade_symbols:
            await self._client.subscribe([symbol], ["Trade"])
            self._trade_symbols.add(symbol)

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        await self._ensure_instrument(command.bar_type.instrument_id)
        native, market = parse_longbridge_instrument_id(command.bar_type.instrument_id)
        symbol = f"{native}.{market}"
        period = longbridge_period_from_bar_type(command.bar_type)
        key = (symbol, period)
        if key not in self._bar_types:
            self._bar_types[key] = command.bar_type
            try:
                await self._client.subscribe_candlesticks(symbol, period)
            except Exception:
                self._bar_types.pop(key, None)
                raise

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        self._log.warning("Longbridge instrument status subscriptions are not implemented")

    async def _unsubscribe_instrument(self, command: UnsubscribeInstrument) -> None:
        return None

    async def _unsubscribe_instruments(self, command: UnsubscribeInstruments) -> None:
        return None

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        return None

    async def _unsubscribe_order_book_depth(self, command: UnsubscribeOrderBook) -> None:
        return None

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        native, market = parse_longbridge_instrument_id(command.instrument_id)
        symbol = f"{native}.{market}"
        if symbol in self._quote_symbols:
            await self._client.unsubscribe([symbol], ["Depth"])
            self._quote_symbols.remove(symbol)

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        native, market = parse_longbridge_instrument_id(command.instrument_id)
        symbol = f"{native}.{market}"
        if symbol in self._trade_symbols:
            await self._client.unsubscribe([symbol], ["Trade"])
            self._trade_symbols.remove(symbol)

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        native, market = parse_longbridge_instrument_id(command.bar_type.instrument_id)
        symbol = f"{native}.{market}"
        period = longbridge_period_from_bar_type(command.bar_type)
        key = (symbol, period)
        if key in self._bar_types:
            await self._client.unsubscribe_candlesticks(symbol, period)
            self._bar_types.pop(key, None)

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        return None

    async def _request_instrument(self, request: RequestInstrument) -> None:
        instrument = await self._ensure_instrument(request.instrument_id)
        self._handle_instrument(instrument, request.id, request.start, request.end, request.params)

    async def _request_instruments(self, request: RequestInstruments) -> None:
        self._handle_instruments(
            request.venue,
            self._instrument_provider.list_all(),
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_bars(self, request: RequestBars) -> None:
        bars = await self._fetch_bars(
            request.bar_type,
            start=request.start,
            end=request.end,
            limit=request.limit,
        )
        self._handle_bars(
            request.bar_type,
            bars,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_quote_ticks(self, request: RequestQuoteTicks) -> None:
        self._log.warning(
            f"Longbridge historical quote ticks are not available for {request.instrument_id}"
        )

    async def _request_trade_ticks(self, request: RequestTradeTicks) -> None:
        self._log.warning(
            f"Longbridge historical trade ticks are not implemented for {request.instrument_id}"
        )

    async def _fetch_bars(
        self,
        bar_type: BarType,
        *,
        start: datetime | None,
        end: datetime | None,
        limit: int | None,
    ) -> list[Bar]:
        instrument = await self._ensure_instrument(bar_type.instrument_id)
        native, market = parse_longbridge_instrument_id(bar_type.instrument_id)
        symbol = f"{native}.{market}"
        rows = await self._client.history_candlesticks(
            symbol,
            longbridge_period_from_bar_type(bar_type),
            count=min(limit or 1000, 1000),
            end=end,
        )
        bars = [
            bar_from_candlestick(
                bar_type,
                row,
                instrument=instrument,
                ts_init=self._clock.timestamp_ns(),
            )
            for row in rows
        ]
        start_ns = datetime_to_ns(start, fallback=0) if start is not None else None
        end_ns = datetime_to_ns(end, fallback=0) if end is not None else None
        return [
            bar
            for bar in sorted(bars, key=lambda item: item.ts_event)
            if (start_ns is None or bar.ts_event >= start_ns)
            and (end_ns is None or bar.ts_event <= end_ns)
        ][: limit or None]

    def _handle_depth(self, symbol: str, event: Any) -> None:
        try:
            instrument_id = longbridge_instrument_id(symbol)
            instrument = self._instrument(instrument_id)
            if instrument is None:
                raise ValueError(f"unknown Longbridge depth instrument {instrument_id}")
            self._handle_data(
                quote_tick_from_depth(
                    symbol,
                    event,
                    instrument=instrument,
                    ts_init=self._clock.timestamp_ns(),
                ),
            )
        except Exception as exc:
            self._log.error(f"Failed to handle Longbridge depth push: {exc}")

    def _handle_trades(self, symbol: str, event: Any) -> None:
        try:
            instrument_id = longbridge_instrument_id(symbol)
            instrument = self._instrument(instrument_id)
            if instrument is None:
                raise ValueError(f"unknown Longbridge trade instrument {instrument_id}")
            ts_init = self._clock.timestamp_ns()
            for tick in trade_ticks_from_push(
                symbol,
                event,
                instrument=instrument,
                ts_init=ts_init,
            ):
                self._handle_data(tick)
        except Exception as exc:
            self._log.error(f"Failed to handle Longbridge trade push: {exc}")

    def _handle_candlestick(self, symbol: str, event: Any) -> None:
        try:
            if not bool(getattr(event, "is_confirmed", False)):
                return
            period = str(getattr(event, "period", "")).rsplit(".", 1)[-1]
            bar_type = self._bar_types.get((symbol.upper(), period))
            if bar_type is None:
                return
            instrument = self._instrument(bar_type.instrument_id)
            if instrument is None:
                raise ValueError(f"unknown Longbridge bar instrument {bar_type.instrument_id}")
            self._handle_data(
                bar_from_candlestick(
                    bar_type,
                    event.candlestick,
                    instrument=instrument,
                    ts_init=self._clock.timestamp_ns(),
                ),
            )
        except Exception as exc:
            self._log.error(f"Failed to handle Longbridge candlestick push: {exc}")
