"""Bitget order and fill queries keep the fields the report parser needs."""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace

from nautilus_trader.adapters.bitget.config import BitgetExecClientConfig
from nautilus_trader.adapters.bitget.enums import BitgetProductType
from nautilus_trader.adapters.bitget.execution import BitgetExecutionClient
from nautilus_trader.adapters.bitget.execution import _fill_time_window
from nautilus_trader.adapters.bitget.providers import BitgetInstrumentProvider
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity


def _instrument() -> SimpleNamespace:
    return SimpleNamespace(
        id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
        quote_currency=Currency.from_str("USDT"),
        make_qty=lambda value: Quantity(float(value), precision=3),
        make_price=lambda value: Price(float(value), precision=1),
    )


def _client() -> BitgetExecutionClient:
    clock = LiveClock()
    execution = BitgetExecutionClient(
        loop=asyncio.new_event_loop(),
        client=object(),
        msgbus=MessageBus(trader_id=TraderId("TESTER-001"), clock=clock),
        cache=Cache(),
        clock=clock,
        instrument_provider=BitgetInstrumentProvider(object(), (BitgetProductType.USDT_FUTURES,)),
        config=BitgetExecClientConfig(),
    )
    execution._find_instrument = lambda _instrument_id: _instrument()  # type: ignore[method-assign]
    return execution


_ORDER_ROW = {
    "orderId": "111",
    "clientOid": "cid-1",
    "symbol": "BTCUSDT",
    "orderStatus": "live",
    "side": "buy",
    "orderType": "limit",
    "timeInForce": "gtc",
    "price": "50000.1",
    "qty": "0.001",
    "cumExecQty": "0",
    "avgPrice": "0",
    "reduceOnly": "YES",
    "createdTime": "1730295766596",
    "updatedTime": "1730295766691",
}


class _Stamp:
    def __init__(self, seconds: float) -> None:
        self._seconds = seconds

    def timestamp(self) -> float:
        return self._seconds


class BitgetOrderReportTests(unittest.IsolatedAsyncioTestCase):
    def test_fill_window_narrows_to_thirty_days(self) -> None:
        start_ms, end_ms, clamped = _fill_time_window(_Stamp(0), _Stamp(40 * 24 * 60 * 60))

        self.assertTrue(clamped)
        self.assertEqual(end_ms, 40 * 24 * 60 * 60 * 1000)
        self.assertEqual(start_ms, end_ms - 30 * 24 * 60 * 60 * 1000)
    def test_complete_order_row_becomes_a_report(self) -> None:
        report = _client()._parse_order_status_report(
            _ORDER_ROW,
            BitgetProductType.USDT_FUTURES,
        )

        assert report is not None
        self.assertEqual(report.order_side, OrderSide.BUY)
        self.assertEqual(report.order_status, OrderStatus.ACCEPTED)
        self.assertEqual(report.client_order_id, ClientOrderId("cid-1"))
        self.assertTrue(report.reduce_only)

    def test_order_row_missing_side_is_skipped(self) -> None:
        row = {
            "orderId": "111",
            "clientOid": "cid-1",
            "symbol": "BTCUSDT",
            "orderStatus": "live",
            "price": "50000.1",
            "qty": "0.001",
        }

        self.assertIsNone(
            _client()._parse_order_status_report(row, BitgetProductType.USDT_FUTURES),
        )

    async def test_client_order_id_query_does_not_require_a_venue_id(self) -> None:
        seen: dict[str, object] = {}

        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                seen.update(
                    product_type=product_type,
                    symbol=symbol,
                    order_id=order_id,
                    client_oid=client_oid,
                )
                return {"code": "00000", "msg": "success", "data": _ORDER_ROW}

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            client_order_id=ClientOrderId("cid-1"),
            venue_order_id=None,
        )

        report = await execution.generate_order_status_report(command)  # type: ignore[arg-type]

        self.assertEqual(seen["order_id"], "")
        self.assertEqual(seen["client_oid"], "cid-1")
        assert report is not None
        self.assertEqual(str(report.venue_order_id), "111")

    async def test_null_order_payload_is_not_found(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                return {"code": "00000", "msg": "success", "data": None}

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            client_order_id=ClientOrderId("cid-missing"),
            venue_order_id=None,
        )

        report = await execution.generate_order_status_report(command)  # type: ignore[arg-type]

        self.assertIsNone(report)

    async def test_order_query_error_is_not_reported_as_missing(self) -> None:
        class _Http:
            async def get_order(self, product_type, symbol, order_id, client_oid):
                raise RuntimeError("order-info unavailable")

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            client_order_id=ClientOrderId("cid-down"),
            venue_order_id=None,
        )

        with self.assertRaises(RuntimeError):
            await execution.generate_order_status_report(command)  # type: ignore[arg-type]

    async def test_open_order_list_keeps_a_complete_row(self) -> None:
        class _Http:
            async def get_open_orders(self, product_type, symbol):
                return {
                    "code": "00000",
                    "msg": "success",
                    "data": {"list": [_ORDER_ROW], "cursor": "111"},
                }

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
        )

        reports = await execution.generate_order_status_reports(command)  # type: ignore[arg-type]

        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0].order_side, OrderSide.BUY)

    async def test_open_only_query_does_not_read_history(self) -> None:
        history_calls = 0

        class _Http:
            async def get_open_orders(self, product_type, symbol):
                return {"code": "00000", "data": {"list": [_ORDER_ROW], "cursor": ""}}

            async def get_history_orders(self, *args, **kwargs):
                nonlocal history_calls
                history_calls += 1
                return {"code": "00000", "data": {"list": [], "cursor": ""}}

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            open_only=True,
            start=None,
            end=None,
        )

        reports = await execution.generate_order_status_reports(command)  # type: ignore[arg-type]

        self.assertEqual(history_calls, 0)
        self.assertEqual(len(reports), 1)

    async def test_closed_orders_are_included_when_open_only_is_false(self) -> None:
        history_calls: list[tuple[object, ...]] = []
        filled = {
            **_ORDER_ROW,
            "orderId": "222",
            "clientOid": "cid-filled",
            "orderType": "market",
            "orderStatus": "filled",
            "price": "",
            "qty": "0.010",
            "cumExecQty": "0.010",
            "avgPrice": "3500.1",
        }

        class _Http:
            async def get_open_orders(self, product_type, symbol):
                return {"code": "00000", "data": {"list": [_ORDER_ROW], "cursor": ""}}

            async def get_history_orders(
                self,
                product_type,
                symbol,
                start_ms,
                end_ms,
                limit,
                cursor,
            ):
                history_calls.append((product_type, symbol, start_ms, end_ms, limit, cursor))
                if cursor is None:
                    return {
                        "code": "00000",
                        "data": {
                            "list": [_ORDER_ROW, filled],
                            "cursor": "222",
                        },
                    }
                return {"code": "00000", "data": {"list": [], "cursor": "222"}}

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            open_only=False,
            start=_Stamp(1_730_000_000),
            end=_Stamp(1_730_086_400),
        )

        reports = await execution.generate_order_status_reports(command)  # type: ignore[arg-type]

        self.assertEqual(len(history_calls), 2)
        self.assertEqual(history_calls[0][0], "USDT-FUTURES")
        self.assertEqual(history_calls[0][1], "BTCUSDT")
        self.assertEqual(history_calls[0][2], 1_730_000_000_000)
        self.assertEqual(history_calls[0][5], None)
        self.assertEqual(history_calls[1][5], "222")
        self.assertEqual(len(reports), 2)
        filled_report = next(report for report in reports if str(report.venue_order_id) == "222")
        self.assertEqual(filled_report.order_status, OrderStatus.FILLED)
        self.assertEqual(filled_report.client_order_id, ClientOrderId("cid-filled"))
        self.assertEqual(filled_report.filled_qty, Quantity(0.01, precision=3))

    async def test_fill_query_pages_and_parses_executions(self) -> None:
        calls: list[str | None] = []

        class _Http:
            async def get_order_fills(
                self,
                product_type,
                order_id,
                start_ms,
                end_ms,
                limit,
                cursor,
            ):
                calls.append(cursor)
                if cursor is None:
                    return {
                        "code": "00000",
                        "data": {
                            "list": [
                                {
                                    "execId": "fill-1",
                                    "orderId": "111",
                                    "clientOid": "cid-1",
                                    "symbol": "BTCUSDT",
                                    "side": "sell",
                                    "execPrice": "50000.1",
                                    "execQty": "0.001",
                                    "tradeScope": "taker",
                                    "feeDetail": [{"feeCoin": "USDT", "fee": "0.03"}],
                                    "createdTime": "1730295766691",
                                },
                            ],
                            "cursor": "fill-1",
                        },
                    }
                return {"code": "00000", "data": {"list": [], "cursor": "fill-1"}}

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(
            instrument_id=InstrumentId.from_str("BTCUSDT-USDT-FUTURES.BITGET"),
            venue_order_id=None,
            start=None,
            end=None,
        )

        reports = await execution.generate_fill_reports(command)  # type: ignore[arg-type]

        self.assertEqual(calls, [None, "fill-1"])
        self.assertEqual(len(reports), 1)
        self.assertEqual(reports[0].order_side, OrderSide.SELL)
        self.assertEqual(reports[0].liquidity_side, LiquiditySide.TAKER)
        self.assertEqual(str(reports[0].commission.currency), "USDT")

    async def test_a_failed_positions_read_is_raised(self) -> None:
        # An empty list would be read as a flat account and the cached position closed.
        class _Http:
            async def get_positions(self, product_type, symbol):
                raise TimeoutError("timed out")

        execution = _client()
        execution._http_client = _Http()
        command = SimpleNamespace(instrument_id=None)

        with self.assertRaises(TimeoutError):
            await execution.generate_position_status_reports(command)  # type: ignore[arg-type]
