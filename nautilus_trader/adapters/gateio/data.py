"""Gate.io live market data client."""

from __future__ import annotations

import asyncio
from typing import Any

from nautilus_trader.adapters.gateio.config import GateioDataClientConfig
from nautilus_trader.adapters.gateio.constants import GATEIO_VENUE
from nautilus_trader.adapters.gateio.constants import gateio_futures_ws_url
from nautilus_trader.adapters.gateio.enums import GateioProductType
from nautilus_trader.adapters.gateio.parsing import GateioCandleTracker
from nautilus_trader.adapters.gateio.parsing import bar_from_gateio
from nautilus_trader.adapters.gateio.parsing import mark_price_from_gateio
from nautilus_trader.adapters.gateio.parsing import order_book_deltas_from_gateio
from nautilus_trader.adapters.gateio.parsing import order_book_depth10_from_gateio
from nautilus_trader.adapters.gateio.parsing import quote_tick_from_gateio
from nautilus_trader.adapters.gateio.parsing import split_gateio_candle_name
from nautilus_trader.adapters.gateio.parsing import trade_ticks_from_gateio
from nautilus_trader.adapters.gateio.providers import GateioInstrumentProvider
from nautilus_trader.adapters.gateio.symbol import gateio_instrument_id
from nautilus_trader.adapters.gateio.symbol import parse_gateio_instrument_id
from nautilus_trader.adapters.gateio.websocket import CHANNEL_BOOK_TICKER
from nautilus_trader.adapters.gateio.websocket import CHANNEL_CANDLESTICKS
from nautilus_trader.adapters.gateio.websocket import CHANNEL_ORDER_BOOK
from nautilus_trader.adapters.gateio.websocket import CHANNEL_TICKERS
from nautilus_trader.adapters.gateio.websocket import CHANNEL_TRADES
from nautilus_trader.adapters.gateio.websocket import GateioPublicWebSocketClient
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
from nautilus_trader.data.messages import SubscribeMarkPrices
from nautilus_trader.data.messages import SubscribeInstruments
from nautilus_trader.data.messages import SubscribeInstrumentStatus
from nautilus_trader.data.messages import SubscribeOrderBook
from nautilus_trader.data.messages import SubscribeQuoteTicks
from nautilus_trader.data.messages import SubscribeTradeTicks
from nautilus_trader.data.messages import UnsubscribeBars
from nautilus_trader.data.messages import UnsubscribeInstrument
from nautilus_trader.data.messages import UnsubscribeMarkPrices
from nautilus_trader.data.messages import UnsubscribeInstruments
from nautilus_trader.data.messages import UnsubscribeInstrumentStatus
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


# Official futures candle granularities, see
# https://www.gate.com/docs/developers/apiv4/en/#futures-market-k-line-chart
_GATEIO_INTERVALS: dict[BarAggregation, dict[int, str]] = {
    BarAggregation.SECOND: {10: "10s", 30: "30s"},
    BarAggregation.MINUTE: {1: "1m", 5: "5m", 15: "15m", 30: "30m"},
    BarAggregation.HOUR: {1: "1h", 2: "2h", 4: "4h", 6: "6h", 8: "8h", 12: "12h"},
    BarAggregation.DAY: {1: "1d", 7: "7d", 30: "30d"},
    BarAggregation.WEEK: {1: "7d"},
}

# One snapshot stream is enough for both L2 deltas and the top-of-book depth view.
_ORDER_BOOK_LEVEL = "20"
_ORDER_BOOK_INTERVAL = "0"


def gateio_interval_from_bar_type(bar_type: BarType) -> str:
    """
    Return the Gate.io candle interval for the given bar type.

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
        If the aggregation or step is not an official Gate.io granularity.

    """
    aggregation = bar_type.spec.aggregation
    steps = _GATEIO_INTERVALS.get(aggregation)

    if steps is None:
        raise ValueError(
            f"Cannot convert {bar_type}: aggregation "
            f"{bar_aggregation_to_str(aggregation)} is not supported by Gate.io",
        )

    interval = steps.get(bar_type.spec.step)
    if interval is None:
        raise ValueError(
            f"Cannot convert {bar_type}: step {bar_type.spec.step} is not supported for "
            f"{bar_aggregation_to_str(aggregation)}; "
            f"valid steps are {sorted(steps)}",
        )

    return interval


class GateioDataClient(LiveMarketDataClient):
    """
    Provides a data client for the Gate.io centralized crypto exchange.

    Instrument definitions and historical bars are served over REST. Live quotes,
    trades, order-book snapshots and closed candlesticks stream from the public
    USDT futures WebSocket. A candlestick is published when Gate marks it closed
    (``w=true``), or when a later candle replaces it.

    Parameters
    ----------
    loop : asyncio.AbstractEventLoop
        The event loop for the client.
    client : nautilus_pyo3.gateio.GateioHttpClient
        The Gate.io HTTP client.
    msgbus : MessageBus
        The message bus for the client.
    cache : Cache
        The cache for the client.
    clock : LiveClock
        The clock for the client.
    instrument_provider : GateioInstrumentProvider
        The instrument provider.
    config : GateioDataClientConfig
        The configuration for the client.
    name : str, optional
        The custom client ID.
    websocket_client : GateioPublicWebSocketClient, optional
        Overrides the public WebSocket client. Used by tests.

    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        client: Any,
        msgbus: MessageBus,
        cache: Cache,
        clock: LiveClock,
        instrument_provider: GateioInstrumentProvider,
        config: GateioDataClientConfig,
        name: str | None = None,
        websocket_client: GateioPublicWebSocketClient | None = None,
    ) -> None:
        super().__init__(
            loop=loop,
            client_id=ClientId(name or GATEIO_VENUE.value),
            venue=GATEIO_VENUE,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            instrument_provider=instrument_provider,
        )

        self._instrument_provider: GateioInstrumentProvider = instrument_provider
        self._config = config
        self._environment = config.resolved_environment()
        self._http_client = client
        self._bar_types: dict[tuple[InstrumentId, str], list[BarType]] = {}
        self._book_modes: dict[InstrumentId, set[str]] = {}
        self._candles = GateioCandleTracker()
        self._ws_client = websocket_client or GateioPublicWebSocketClient(
            loop=loop,
            url=gateio_futures_ws_url(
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
    def instrument_provider(self) -> GateioInstrumentProvider:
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
                "Gate.io publishes L2 snapshots, not L3_MBO",
            )
            return
        await self._subscribe_order_book(command.instrument_id, "deltas")

    async def _subscribe_order_book_depth(self, command: SubscribeOrderBook) -> None:
        await self._subscribe_order_book(command.instrument_id, "depth")

    async def _subscribe_quote_ticks(self, command: SubscribeQuoteTicks) -> None:
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.subscribe(CHANNEL_BOOK_TICKER, [contract])

    async def _subscribe_mark_prices(self, command: SubscribeMarkPrices) -> None:
        # Gate's unrealised P&L uses the mark, not the book. ``futures.tickers`` carries it.
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.subscribe(CHANNEL_TICKERS, [contract])

    async def _subscribe_trade_ticks(self, command: SubscribeTradeTicks) -> None:
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.subscribe(CHANNEL_TRADES, [contract])

    async def _subscribe_bars(self, command: SubscribeBars) -> None:
        bar_type = command.bar_type
        if bar_type.spec.price_type != PriceType.LAST:
            self._stream_error(
                f"Cannot subscribe to {bar_type}: Gate.io candlesticks are LAST price",
            )
            return

        contract = self._perp_contract(bar_type.instrument_id)
        if contract is None:
            return

        try:
            interval = gateio_interval_from_bar_type(bar_type)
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
            await self._ws_client.subscribe(CHANNEL_CANDLESTICKS, [interval, contract])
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
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.unsubscribe(CHANNEL_BOOK_TICKER, [contract])

    async def _unsubscribe_mark_prices(self, command: UnsubscribeMarkPrices) -> None:
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.unsubscribe(CHANNEL_TICKERS, [contract])

    async def _unsubscribe_trade_ticks(self, command: UnsubscribeTradeTicks) -> None:
        contract = self._perp_contract(command.instrument_id)
        if contract is None:
            return
        await self._ws_client.unsubscribe(CHANNEL_TRADES, [contract])

    async def _unsubscribe_bars(self, command: UnsubscribeBars) -> None:
        bar_type = command.bar_type
        try:
            interval = gateio_interval_from_bar_type(bar_type)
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

        contract = self._perp_contract(bar_type.instrument_id)
        if contract is None:
            self._bar_types.pop(key, None)
            return
        try:
            await self._ws_client.unsubscribe(CHANNEL_CANDLESTICKS, [interval, contract])
        except Exception:
            bar_types.append(bar_type)
            raise
        self._bar_types.pop(key, None)

    async def _unsubscribe_instrument_status(self, command: UnsubscribeInstrumentStatus) -> None:
        pass

    async def _subscribe_order_book(self, instrument_id: InstrumentId, mode: str) -> None:
        contract = self._perp_contract(instrument_id)
        if contract is None:
            return
        modes = self._book_modes.setdefault(instrument_id, set())
        if mode in modes:
            return
        already_streaming = bool(modes)
        modes.add(mode)
        if already_streaming:
            return
        try:
            await self._ws_client.subscribe(
                CHANNEL_ORDER_BOOK,
                [contract, _ORDER_BOOK_LEVEL, _ORDER_BOOK_INTERVAL],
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
        contract = self._perp_contract(instrument_id)
        if contract is None:
            self._book_modes.pop(instrument_id, None)
            return
        try:
            await self._ws_client.unsubscribe(
                CHANNEL_ORDER_BOOK,
                [contract, _ORDER_BOOK_LEVEL, _ORDER_BOOK_INTERVAL],
            )
        except Exception:
            modes.add(mode)
            raise
        self._book_modes.pop(instrument_id, None)

    def _perp_contract(self, instrument_id: InstrumentId) -> str | None:
        try:
            raw_symbol, product_type = parse_gateio_instrument_id(instrument_id)
        except ValueError as exc:
            self._stream_error(f"Cannot stream {instrument_id}: {exc}")
            return None
        if product_type is not GateioProductType.PERP:
            self._stream_error(
                f"Cannot stream {instrument_id}: Gate.io {product_type.value} "
                "public futures channels are not implemented",
            )
            return None
        return raw_symbol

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

    # -- REQUESTS ---------------------------------------------------------------------------------

    async def _request_instrument(self, request: RequestInstrument) -> None:
        try:
            _, product_type = parse_gateio_instrument_id(request.instrument_id)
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
            self._log.error(f"Cannot find instrument {request.instrument_id} on Gate.io")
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
            raw_symbol, product_type = parse_gateio_instrument_id(bar_type.instrument_id)
            settle = product_type.settle
            if settle is None:
                raise ValueError(f"product type {product_type.value} has no settle currency")

            interval = gateio_interval_from_bar_type(bar_type)
        except ValueError as e:
            self._log.error(f"Cannot request bars for {bar_type}: {e}")
            return

        pyo3_bars = await self._http_client.request_bars(
            bar_type=str(bar_type),
            settle=settle,
            contract=raw_symbol,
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
            "not published by Gate.io",
        )

    async def _request_trade_ticks(self, request: RequestTradeTicks) -> None:
        self._log.warning(
            f"Cannot request historical trades for {request.instrument_id}: "
            "not wired for this client yet",
        )

    # -- WEBSOCKET --------------------------------------------------------------------------------

    def _handle_ws_message(self, message: dict[str, Any]) -> None:
        try:
            channel = str(message.get("channel") or "")
            result = message.get("result")
            ts_init = self._now_ns()
            if channel == CHANNEL_BOOK_TICKER and isinstance(result, dict):
                symbol = result.get("s")
                self._publish(
                    quote_tick_from_gateio(result, ts_init, self._instrument_for_symbol(symbol)),
                )
            elif channel == CHANNEL_TICKERS:
                rows = result if isinstance(result, list) else [result]
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    update = mark_price_from_gateio(
                        row,
                        ts_init,
                        self._instrument_for_symbol(row.get("contract") or row.get("s")),
                    )
                    if update is not None:
                        self._publish(update)
            elif channel == CHANNEL_TRADES and isinstance(result, list):
                contract = result[0].get("contract") if result else None
                instrument = self._instrument_for_symbol(contract)
                for tick in trade_ticks_from_gateio(result, ts_init, instrument):
                    self._publish(tick)
            elif channel == CHANNEL_ORDER_BOOK and isinstance(result, dict):
                self._handle_order_book(result, ts_init)
            elif channel == CHANNEL_CANDLESTICKS and isinstance(result, list):
                self._handle_candles(result, ts_init)
        except Exception as exc:
            self._stream_error(f"Failed to handle Gate.io WebSocket message: {exc}")

    def _handle_order_book(self, result: dict[str, Any], ts_init: int) -> None:
        instrument_id = gateio_instrument_id(str(result["contract"]), GateioProductType.PERP)
        modes = self._book_modes.get(instrument_id)
        if not modes:
            return
        instrument = self._instrument(instrument_id)
        if "deltas" in modes:
            self._publish(order_book_deltas_from_gateio(result, ts_init, instrument))
        if "depth" in modes:
            self._publish(order_book_depth10_from_gateio(result, ts_init, instrument))

    def _handle_candles(self, rows: list[Any], ts_init: int) -> None:
        grouped: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for row in rows:
            if not isinstance(row, dict) or "n" not in row:
                raise ValueError(f"invalid Gate.io candlestick {row!r}")
            interval, contract = split_gateio_candle_name(str(row["n"]))
            grouped.setdefault((contract, interval), []).append(row)

        for (contract, interval), group in grouped.items():
            instrument_id = gateio_instrument_id(contract, GateioProductType.PERP)
            bar_types = self._bar_types.get((instrument_id, interval))
            if not bar_types:
                continue
            closed = self._candles.push(str(instrument_id), interval, group)
            instrument = self._instrument(instrument_id)
            for candle in closed:
                for bar_type in bar_types:
                    self._publish(bar_from_gateio(bar_type, candle, ts_init, instrument))

    def _instrument_for_symbol(self, symbol: Any) -> Instrument | None:
        if not symbol:
            return None
        return self._instrument(gateio_instrument_id(str(symbol), GateioProductType.PERP))


def _to_unix_millis(timestamp: Any) -> int | None:
    if timestamp is None:
        return None

    return dt_to_unix_nanos(timestamp) // 1_000_000
