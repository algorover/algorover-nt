"""Bitget live market data client."""

from __future__ import annotations

import asyncio
from typing import Any

from nautilus_trader.adapters.bitget.config import BitgetDataClientConfig
from nautilus_trader.adapters.bitget.constants import BITGET_VENUE
from nautilus_trader.adapters.bitget.constants import bitget_public_ws_url
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.parsing import BitgetCandleTracker
from nautilus_trader.adapters.bitget.parsing import bar_from_bitget
from nautilus_trader.adapters.bitget.parsing import mark_price_from_bitget
from nautilus_trader.adapters.bitget.parsing import order_book_deltas_from_bitget
from nautilus_trader.adapters.bitget.parsing import order_book_depth10_from_bitget
from nautilus_trader.adapters.bitget.parsing import product_type_from_inst_type
from nautilus_trader.adapters.bitget.parsing import quote_tick_from_bitget
from nautilus_trader.adapters.bitget.parsing import trade_ticks_from_bitget
from nautilus_trader.adapters.bitget.providers import BitgetInstrumentProvider
from nautilus_trader.adapters.bitget.symbol import bitget_instrument_id
from nautilus_trader.adapters.bitget.symbol import parse_bitget_instrument_id
from nautilus_trader.adapters.bitget.websocket import TOPIC_BOOKS5
from nautilus_trader.adapters.bitget.websocket import TOPIC_KLINE
from nautilus_trader.adapters.bitget.websocket import TOPIC_PUBLIC_TRADE
from nautilus_trader.adapters.bitget.websocket import TOPIC_TICKER
from nautilus_trader.adapters.bitget.websocket import BitgetPublicWebSocketClient
from nautilus_trader.cache.cache import Cache
from nautilus_trader.cache.transformers import transform_instrument_from_pyo3
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.enums import LogColor
from nautilus_trader.core.datetime import dt_to_unix_nanos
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
from nautilus_trader.model.enums import BookType
from nautilus_trader.model.enums import PriceType
from nautilus_trader.model.enums import bar_aggregation_to_str
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.instruments import Instrument


# Official UTA candle granularities, see
# https://www.bitget.com/api-doc/uta/public/Get-Candle-Data
_BITGET_INTERVALS: dict[BarAggregation, dict[int, str]] = {
    BarAggregation.MINUTE: {1: "1m", 3: "3m", 5: "5m", 15: "15m", 30: "30m"},
    BarAggregation.HOUR: {1: "1H", 4: "4H", 6: "6H", 12: "12H"},
    BarAggregation.DAY: {1: "1D"},
}


def bitget_interval_from_bar_type(bar_type: BarType) -> str:
    """
    Return the Bitget candle interval for the given bar type.

    Parameters
    ----------
    bar_type : BarType
        The bar type to convert.

    Returns
    -------
    str

    Raises
    ------
    ValueError
        If the aggregation or step is not an official Bitget granularity.

    """
    aggregation = bar_type.spec.aggregation
    steps = _BITGET_INTERVALS.get(aggregation)

    if steps is None:
        raise ValueError(
            f"Cannot convert {bar_type}: aggregation "
            f"{bar_aggregation_to_str(aggregation)} is not supported by Bitget",
        )

    interval = steps.get(bar_type.spec.step)
    if interval is None:
        raise ValueError(
            f"Cannot convert {bar_type}: step {bar_type.spec.step} is not supported for "
            f"{bar_aggregation_to_str(aggregation)}; "
            f"valid steps are {sorted(steps)}",
        )

    return interval


_PUBLIC_PRODUCTS = frozenset(
    {
        BitgetProductType.SPOT,
        BitgetProductType.USDT_FUTURES,
        BitgetProductType.USDC_FUTURES,
        BitgetProductType.COIN_FUTURES,
    },
)


class BitgetDataClient(LiveMarketDataClient):
    """
    Provides a data client for the Bitget centralized crypto exchange.

    Instrument definitions and historical bars are served over REST. Live quotes,
    trades, five-level order-book snapshots and closed candlesticks stream from the
    UTA public WebSocket. A candlestick is published when a later window replaces it.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.bitget.BitgetHttpClient
        The Bitget HTTP client.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : BitgetInstrumentProvider
        The instrument provider.
    config : BitgetDataClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.
    websocket_client : BitgetPublicWebSocketClient, optional
        Overrides the public WebSocket client. Used by tests.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: BitgetInstrumentProvider,
        config: BitgetDataClientConfig,
        name: str | None = None,
        websocket_client: BitgetPublicWebSocketClient | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or BITGET_VENUE.value),
            venue=BITGET_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )

        self._instrument_provider: BitgetInstrumentProvider = instrument_provider
        self._config = config
        self._environment = config.resolved_environment()
        self._http_client = client
        self._bar_types: dict[tuple[InstrumentId, str], list[BarType]] = {}
        self._book_modes: dict[InstrumentId, set[str]] = {}
        self._ticker_uses: dict[InstrumentId, set[str]] = {}
        self._candles = BitgetCandleTracker()
        self._ws_client = websocket_client or BitgetPublicWebSocketClient(
            loop=loop,
            url=bitget_public_ws_url(
                demo=self._environment.is_demo,
                override=config.base_url_ws,
            ),
            handler=self._handle_ws_message,
            logger=self._log,
            proxy_url=config.proxy_url,
        )

        self._log.info(f"environment={self._environment.value}", LogColor.BLUE)
        self._log.info(
            f"product_types={[p.value for p in config.product_types]}",
            LogColor.BLUE,
        )
        self._log.info(f"{config.base_url_http=}", LogColor.BLUE)
        self._log.info(f"ws_url={self._ws_client.url}", LogColor.BLUE)
        self._log.info(f"{config.proxy_url=}", LogColor.BLUE)

    @property
    def instrument_provider(self) -> BitgetInstrumentProvider:
        return self._instrument_provider

    async def _connect(self) -> None:
        await self._instrument_provider.initialize()
        self._send_all_instruments_to_data_engine()
        await self._ws_client.connect()

    async def _disconnect(self) -> None:
        await self._ws_client.disconnect()

    def _send_all_instruments_to_data_engine(self) -> None:
        for currency in self._instrument_provider.currencies().values():
            self._cache.add_currency(currency)

        for instrument in self._instrument_provider.get_all().values():
            self._handle_data(instrument)

    # -- SUBSCRIPTIONS ----------------------------------------------------------------------------

    async def _subscribe_instruments(self, command: SubscribeInstruments) -> None:
        pass  # Instruments are published to the data engine on connect

    async def _subscribe_instrument(self, command: SubscribeInstrument) -> None:
        pass  # Instruments are published to the data engine on connect

    async def _subscribe_order_book_deltas(self, command: SubscribeOrderBook) -> None:
        if command.book_type == BookType.L3_MBO:
            self._stream_error(
                f"Cannot subscribe to order book deltas for {command.instrument_id}: "
                "Bitget publishes L2 snapshots, not L3_MBO",
            )
            return
        await self._subscribe_order_book(command.instrument_id, "deltas")

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        await self._subscribe_order_book(command.instrument_id, "depth")

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        await self._subscribe_ticker(command.instrument_id, "quotes")

    async def _subscribe_mark_prices(self, command: SubscribeMarkPrices) -> None:
        await self._subscribe_ticker(command.instrument_id, "mark_prices")

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        arg = self._public_arg(command.instrument_id, TOPIC_PUBLIC_TRADE)
        if arg is None:
            return
        await self._ws_client.subscribe(arg)

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        bar_type = command.bar_type
        if bar_type.spec.price_type != PriceType.LAST:
            self._stream_error(
                f"Cannot subscribe to {bar_type}: Bitget candlesticks are LAST price",
            )
            return

        market = self._public_market(bar_type.instrument_id)
        if market is None:
            return
        raw_symbol, product_type = market
        try:
            interval = bitget_interval_from_bar_type(bar_type)
        except ValueError as exc:
            self._stream_error(str(exc))
            return

        key = (bar_type.instrument_id, interval)
        bar_types = self._bar_types.setdefault(key, [])
        if bar_type in bar_types:
            return
        bar_types.append(bar_type)
        if len(bar_types) > 1:
            return

        try:
            await self._ws_client.subscribe(
                self._channel_arg(raw_symbol, product_type, TOPIC_KLINE, interval),
            )
        except Exception:
            bar_types.remove(bar_type)
            if not bar_types:
                self._bar_types.pop(key, None)
            raise

    async def _subscribe_instrument_status(self, command: SubscribeInstrumentStatus) -> None:
        pass  # Status changes are only detected via instrument reloads

    async def _unsubscribe_instruments(self, command: UnsubscribeInstruments) -> None:
        pass

    async def _unsubscribe_instrument(self, command: UnsubscribeInstrument) -> None:
        pass

    async def _unsubscribe_order_book_deltas(self, command: UnsubscribeOrderBook) -> None:
        await self._unsubscribe_order_book(command.instrument_id, "deltas")

    async def _unsubscribe_order_book_depth(self, command: UnsubscribeOrderBook) -> None:
        await self._unsubscribe_order_book(command.instrument_id, "depth")

    async def _unsubscribe_quote_ticks(self, command: UnsubscribeQuoteTicks) -> None:
        await self._unsubscribe_ticker(command.instrument_id, "quotes")

    async def _unsubscribe_mark_prices(self, command: UnsubscribeMarkPrices) -> None:
        await self._unsubscribe_ticker(command.instrument_id, "mark_prices")

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        arg = self._public_arg(command.instrument_id, TOPIC_PUBLIC_TRADE)
        if arg is None:
            return
        await self._ws_client.unsubscribe(arg)

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        bar_type = command.bar_type
        try:
            interval = bitget_interval_from_bar_type(bar_type)
        except ValueError as exc:
            self._stream_error(str(exc))
            return

        key = (bar_type.instrument_id, interval)
        bar_types = self._bar_types.get(key)
        if not bar_types or bar_type not in bar_types:
            return
        bar_types.remove(bar_type)
        if bar_types:
            return

        market = self._public_market(bar_type.instrument_id)
        if market is None:
            self._bar_types.pop(key, None)
            return
        raw_symbol, product_type = market
        try:
            await self._ws_client.unsubscribe(
                self._channel_arg(raw_symbol, product_type, TOPIC_KLINE, interval),
            )
        except Exception:
            bar_types.append(bar_type)
            raise
        self._bar_types.pop(key, None)

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        pass

    async def _subscribe_order_book(self, instrument_id: InstrumentId, mode: str) -> None:
        market = self._public_market(instrument_id)
        if market is None:
            return
        raw_symbol, product_type = market
        modes = self._book_modes.setdefault(instrument_id, set())
        if mode in modes:
            return
        already_streaming = bool(modes)
        modes.add(mode)
        if already_streaming:
            return
        try:
            await self._ws_client.subscribe(
                self._channel_arg(raw_symbol, product_type, TOPIC_BOOKS5),
            )
        except Exception:
            modes.discard(mode)
            if not modes:
                self._book_modes.pop(instrument_id, None)
            raise

    async def _unsubscribe_order_book(self, instrument_id: InstrumentId, mode: str) -> None:
        modes = self._book_modes.get(instrument_id)
        if not modes or mode not in modes:
            return
        modes.remove(mode)
        if modes:
            return
        market = self._public_market(instrument_id)
        if market is None:
            self._book_modes.pop(instrument_id, None)
            return
        raw_symbol, product_type = market
        try:
            await self._ws_client.unsubscribe(
                self._channel_arg(raw_symbol, product_type, TOPIC_BOOKS5),
            )
        except Exception:
            modes.add(mode)
            raise
        self._book_modes.pop(instrument_id, None)

    def _ticker_users(self) -> dict[InstrumentId, set[str]]:
        users = getattr(self, "_ticker_uses", None)
        if users is None:
            users = {}
            self._ticker_uses = users
        return users

    async def _subscribe_ticker(self, instrument_id: InstrumentId, use: str) -> None:
        """Quotes and mark prices share one ``ticker`` subscription."""
        arg = self._public_arg(instrument_id, TOPIC_TICKER)
        if arg is None:
            return
        uses = self._ticker_users().setdefault(instrument_id, set())
        if use in uses:
            return
        uses.add(use)
        if len(uses) > 1:
            return
        try:
            await self._ws_client.subscribe(arg)
        except Exception:
            uses.discard(use)
            if not uses:
                self._ticker_users().pop(instrument_id, None)
            raise

    async def _unsubscribe_ticker(self, instrument_id: InstrumentId, use: str) -> None:
        arg = self._public_arg(instrument_id, TOPIC_TICKER)
        if arg is None:
            return
        uses = self._ticker_users().get(instrument_id)
        if uses is None or use not in uses:
            return
        uses.discard(use)
        if uses:
            return
        self._ticker_users().pop(instrument_id, None)
        await self._ws_client.unsubscribe(arg)

    def _public_arg(self, instrument_id: InstrumentId, topic: str) -> dict[str, str] | None:
        market = self._public_market(instrument_id)
        if market is None:
            return None
        raw_symbol, product_type = market
        return self._channel_arg(raw_symbol, product_type, topic)

    def _public_market(
        self,
        instrument_id: InstrumentId,
    ) -> tuple[str, BitgetProductType] | None:
        try:
            raw_symbol, product_type = parse_bitget_instrument_id(instrument_id)
        except ValueError as exc:
            self._stream_error(f"Cannot stream {instrument_id}: {exc}")
            return None
        if product_type not in _PUBLIC_PRODUCTS:
            self._stream_error(
                f"Cannot stream {instrument_id}: Bitget {product_type.value} "
                "public channels are not implemented",
            )
            return None
        return raw_symbol, product_type

    @staticmethod
    def _channel_arg(
        raw_symbol: str,
        product_type: BitgetProductType,
        topic: str,
        interval: str | None = None,
    ) -> dict[str, str]:
        arg = {
            "instType": product_type.ws_inst_type,
            "topic": topic,
            "symbol": raw_symbol,
        }
        if interval is not None:
            arg["interval"] = interval
        return arg

    def _stream_error(self, message: str) -> None:
        self._log.error(message)

    def _instrument(self, instrument_id: InstrumentId) -> Instrument | None:
        finder = getattr(self, "_instrument_finder", None)
        if finder is not None:
            return finder(instrument_id)
        instrument = self._cache.instrument(instrument_id)
        if instrument is not None:
            return instrument
        return self._instrument_provider.find(instrument_id)

    def _now_ns(self) -> int:
        timestamp_ns = getattr(self, "_timestamp_ns", None)
        if timestamp_ns is not None:
            return int(timestamp_ns())
        return self._clock.timestamp_ns()

    def _publish(self, data: Any) -> None:
        self._handle_data(data)

    def _handle_ws_message(self, message: dict[str, Any]) -> None:
        try:
            arg = message.get("arg")
            rows = message.get("data")
            if not isinstance(arg, dict) or not isinstance(rows, list):
                raise ValueError("Bitget market-data message has no arg/data")
            topic = str(arg.get("topic") or "")
            ts_init = self._now_ns()
            instrument = self._instrument_for_arg(arg)
            if topic == TOPIC_TICKER:
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    try:
                        self._publish(
                            quote_tick_from_bitget(
                                arg,
                                row,
                                ts_init,
                                ts_ms=message.get("ts"),
                                instrument=instrument,
                            ),
                        )
                    except Exception as exc:
                        self._stream_error(f"Bitget ticker quote {arg.get('symbol')}: {exc}")
                    mark = mark_price_from_bitget(
                        arg,
                        row,
                        ts_init,
                        instrument=instrument,
                    )
                    if mark is not None:
                        self._publish(mark)
            elif topic == TOPIC_PUBLIC_TRADE:
                for tick in trade_ticks_from_bitget(arg, rows, ts_init, instrument):
                    self._publish(tick)
            elif topic == TOPIC_BOOKS5:
                self._handle_order_book(arg, rows, message.get("action"), ts_init, instrument)
            elif topic == TOPIC_KLINE:
                self._handle_candles(arg, rows, message.get("action"), ts_init, instrument)
        except Exception as exc:
            self._stream_error(f"Failed to handle Bitget WebSocket message: {exc}")

    def _handle_order_book(
        self,
        arg: dict[str, Any],
        rows: list[Any],
        action: Any,
        ts_init: int,
        instrument: Instrument | None,
    ) -> None:
        if action not in {None, "snapshot"}:
            return
        instrument_id = bitget_instrument_id(
            str(arg["symbol"]),
            product_type_from_inst_type(str(arg["instType"])),
        )
        modes = self._book_modes.get(instrument_id)
        if not modes or not rows:
            return
        payload = rows[0]
        if not isinstance(payload, dict):
            raise ValueError(f"invalid Bitget order book {payload!r}")
        if "deltas" in modes:
            self._publish(order_book_deltas_from_bitget(arg, payload, ts_init, instrument))
        if "depth" in modes:
            self._publish(order_book_depth10_from_bitget(arg, payload, ts_init, instrument))

    def _handle_candles(
        self,
        arg: dict[str, Any],
        rows: list[Any],
        action: Any,
        ts_init: int,
        instrument: Instrument | None,
    ) -> None:
        interval = str(arg.get("interval") or "")
        instrument_id = bitget_instrument_id(
            str(arg["symbol"]),
            product_type_from_inst_type(str(arg["instType"])),
        )
        bar_types = self._bar_types.get((instrument_id, interval))
        if not bar_types:
            return
        candles = [row for row in rows if isinstance(row, dict)]
        if len(candles) != len(rows):
            raise ValueError(f"invalid Bitget candlestick in {rows!r}")
        # The first push is a snapshot of recent windows. Publishing that
        # backlog would look like hundreds of new bars.
        closed = self._candles.observe(
            str(instrument_id),
            interval,
            candles,
            history=action == "snapshot",
        )
        for candle in closed:
            for bar_type in bar_types:
                self._publish(bar_from_bitget(bar_type, candle, ts_init, instrument))

    def _instrument_for_arg(self, arg: dict[str, Any]) -> Instrument | None:
        symbol = arg.get("symbol")
        inst_type = arg.get("instType")
        if not symbol or not inst_type:
            return None
        return self._instrument(
            bitget_instrument_id(str(symbol), product_type_from_inst_type(str(inst_type))),
        )

    # -- REQUESTS ---------------------------------------------------------------------------------

    async def _request_instrument(self, request: RequestInstrument) -> None:
        try:
            _, product_type = parse_bitget_instrument_id(request.instrument_id)
        except ValueError as e:
            self._log.error(f"Cannot request instrument {request.instrument_id}: {e}")
            return

        pyo3_instruments = await self._instrument_provider.request_instruments((product_type,))
        instrument: Instrument | None = None

        for pyo3_instrument in pyo3_instruments:
            candidate = transform_instrument_from_pyo3(pyo3_instrument)
            if candidate.id == request.instrument_id:
                instrument = candidate
                break

        if instrument is None:
            self._log.error(f"Cannot find instrument {request.instrument_id} on Bitget")
            return

        self._handle_instrument(
            instrument,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_instruments(self, request: RequestInstruments) -> None:
        pyo3_instruments = await self._instrument_provider.request_instruments(
            self._instrument_provider.product_types,
        )
        instruments = [
            transform_instrument_from_pyo3(pyo3_instrument) for pyo3_instrument in pyo3_instruments
        ]

        self._handle_instruments(
            request.venue,
            instruments,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_bars(self, request: RequestBars) -> None:
        bar_type = request.bar_type

        try:
            raw_symbol, product_type = parse_bitget_instrument_id(bar_type.instrument_id)
            interval = bitget_interval_from_bar_type(bar_type)
        except ValueError as e:
            self._log.error(f"Cannot request bars for {bar_type}: {e}")
            return

        pyo3_bars = await self._http_client.request_bars(
            bar_type=str(bar_type),
            product_type=product_type.value,
            symbol=raw_symbol,
            interval=interval,
            limit=request.limit or None,
            start_ms=_to_unix_millis(request.start),
            end_ms=_to_unix_millis(request.end),
        )
        bars = Bar.from_pyo3_list(pyo3_bars)

        self._handle_bars(
            bar_type,
            bars,
            request.id,
            request.start,
            request.end,
            request.params,
        )

    async def _request_quote_ticks(self, request: RequestQuoteTicks) -> None:
        self._log.warning(
            f"Cannot request historical quotes for {request.instrument_id}: "
            "not published by Bitget",
        )

    async def _request_trade_ticks(self, request: RequestTradeTicks) -> None:
        self._log.warning(
            f"Cannot request historical trades for {request.instrument_id}: "
            "not wired for this client yet",
        )


def _to_unix_millis(timestamp: Any) -> int | None:
    if timestamp is None:
        return None

    return dt_to_unix_nanos(timestamp) // 1_000_000
