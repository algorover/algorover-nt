"""Unit tests for Gate.io futures account balance rounding and order `text` handling."""

from __future__ import annotations

import asyncio
import unittest
from decimal import Decimal
from types import SimpleNamespace

from nautilus_trader.adapters.gateio.conditional import format_size
from nautilus_trader.adapters.gateio.conditional import size_json
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.adapters.gateio.execution import _client_order_id
from nautilus_trader.adapters.gateio.execution import _futures_account_balance
from nautilus_trader.adapters.gateio.execution import _order_status
from nautilus_trader.adapters.gateio.execution import _order_text
from nautilus_trader.adapters.gateio.execution import _quantity_reason
from nautilus_trader.adapters.gateio.execution import _signed_size
from nautilus_trader.adapters.gateio.execution import _text_too_long
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Currency
from nautilus_trader.model.objects import Quantity
from nautilus_trader.test_kit.providers import TestInstrumentProvider


USDT = Currency.from_str("USDT")


class GateioFuturesAccountBalanceTests(unittest.TestCase):
    def test_margin_beyond_currency_precision_keeps_total_locked_free(self) -> None:
        # Independent Money rounding of these values fails total - locked == free by 1e-8.
        balance = _futures_account_balance(
            USDT,
            total=Decimal("10.000000001"),
            unrealised_pnl=Decimal(0),
            locked=Decimal("0.000000006"),
        )

        self.assertEqual(balance.total.as_decimal(), Decimal("10.00000000"))
        self.assertEqual(balance.locked.as_decimal(), Decimal("0.00000001"))
        self.assertEqual(balance.free.as_decimal(), Decimal("9.99999999"))
        self.assertEqual(
            balance.total.as_decimal() - balance.locked.as_decimal(),
            balance.free.as_decimal(),
        )

    def test_locked_above_equity_is_clamped_after_rounding(self) -> None:
        balance = _futures_account_balance(
            USDT,
            total=Decimal("1.000000004"),
            unrealised_pnl=Decimal(0),
            locked=Decimal("2.5"),
        )

        self.assertEqual(balance.total.as_decimal(), Decimal("1.00000000"))
        self.assertEqual(balance.locked.as_decimal(), Decimal("1.00000000"))
        self.assertEqual(balance.free.as_decimal(), Decimal("0.00000000"))

    def test_negative_equity_reports_no_locked_balance(self) -> None:
        balance = _futures_account_balance(
            USDT,
            total=Decimal("-1.259"),
            unrealised_pnl=Decimal("0.009"),
            locked=Decimal("3"),
        )

        self.assertEqual(balance.total.as_decimal(), Decimal("-1.25000000"))
        self.assertEqual(balance.locked.as_decimal(), Decimal("0.00000000"))
        self.assertEqual(balance.free.as_decimal(), Decimal("-1.25000000"))


if __name__ == "__main__":
    unittest.main()


class GateioOrderTextTests(unittest.TestCase):
    """Gate keeps `t-` plus 28 bytes of `text`. An ID that does not fit is refused, never cut:
    the venue would echo the first 28 bytes on every report, an ID no cached order has."""

    def test_an_id_that_fits_is_carried_whole(self) -> None:
        client_order_id = ClientOrderId("O20261103115501001abcdef9999")  # 28 bytes

        self.assertEqual(_order_text(client_order_id), "t-O20261103115501001abcdef9999")
        self.assertIsNone(_text_too_long(client_order_id))

    def test_a_longer_id_is_refused_with_its_length(self) -> None:
        client_order_id = ClientOrderId("O-20261103-115501-001-abcdef-1")  # 30 bytes

        self.assertEqual(_text_too_long(client_order_id), "CLIENT_ORDER_ID_TOO_LONG: 30 > 28 bytes")
        with self.assertRaises(ValueError):
            _order_text(client_order_id)

    def test_illegal_characters_count_after_replacement(self) -> None:
        self.assertEqual(_order_text(ClientOrderId("O:1/2")), "t-O-1-2")

    def test_the_text_is_decoded_only_with_the_t_prefix(self) -> None:
        self.assertEqual(_client_order_id({"text": "t-O-1"}), ClientOrderId("O-1"))
        self.assertIsNone(_client_order_id({"text": "api"}))
        self.assertIsNone(_client_order_id({}))

    def test_a_cached_order_is_reported_under_the_id_it_was_placed_with(self) -> None:
        cached = ClientOrderId("O-20261103-115501-001-abcdef-1")
        client = SimpleNamespace(
            _cache=SimpleNamespace(
                client_order_id=lambda venue_order_id: cached if venue_order_id.value == "123" else None,
            ),
        )
        resolve = GateioExecutionClient._resolve_client_order_id

        self.assertEqual(resolve(client, {"text": "t-O-20261103-115501-001-abcdef"}, VenueOrderId("123")), cached)
        self.assertEqual(
            resolve(client, {"text": "t-O-other"}, VenueOrderId("124")),
            ClientOrderId("O-other"),
        )

    def test_an_id_that_never_fit_is_not_used_as_a_reference(self) -> None:
        warnings: list[str] = []
        client = SimpleNamespace(_log=SimpleNamespace(warning=warnings.append))

        self.assertIsNone(
            GateioExecutionClient._text_or_none(client, ClientOrderId("O-20261103-115501-001-abcdef-1")),
        )
        self.assertEqual(GateioExecutionClient._text_or_none(client, ClientOrderId("O-1")), "t-O-1")
        self.assertEqual(len(warnings), 1)



class GateioOrderSizeTests(unittest.TestCase):
    """Fractional contracts (`enable_decimal`) are carried whole and checked, never truncated."""

    @staticmethod
    def _order(quantity: str, side: OrderSide = OrderSide.BUY) -> SimpleNamespace:
        return SimpleNamespace(quantity=Quantity.from_str(quantity), side=side)

    @staticmethod
    def _instrument(minimum: str = "0.1", maximum: str = "10000000", increment: str = "0.1") -> SimpleNamespace:
        return SimpleNamespace(
            min_quantity=Quantity.from_str(minimum),
            max_quantity=Quantity.from_str(maximum),
            size_increment=Quantity.from_str(increment),
        )

    def test_half_a_contract_is_not_truncated_to_zero(self) -> None:
        self.assertEqual(_signed_size(self._order("0.5")), Decimal("0.5"))
        self.assertEqual(format_size(_signed_size(self._order("0.5"))), "0.5")

    def test_other_fractions_and_whole_sizes_keep_every_digit(self) -> None:
        self.assertEqual(format_size(_signed_size(self._order("1.5"))), "1.5")
        self.assertEqual(format_size(_signed_size(self._order("1.0"))), "1")
        self.assertEqual(format_size(_signed_size(self._order("10"))), "10")

    def test_a_sell_is_negative(self) -> None:
        self.assertEqual(format_size(_signed_size(self._order("0.5", OrderSide.SELL))), "-0.5")

    def test_trigger_order_body_carries_the_fraction(self) -> None:
        self.assertEqual(size_json(Decimal("0.5")), "0.5")
        self.assertEqual(size_json(Decimal("-1.5")), "-1.5")
        self.assertEqual(size_json(Decimal("2.0")), 2)

    def test_a_valid_fractional_size_passes_the_pre_submit_check(self) -> None:
        self.assertIsNone(_quantity_reason(self._instrument(), Decimal("0.5")))

    def test_a_size_below_the_minimum_is_refused(self) -> None:
        self.assertTrue(_quantity_reason(self._instrument(), Decimal("0.05")).startswith("ORDER_SIZE_BELOW_MIN"))

    def test_a_size_above_the_maximum_is_refused(self) -> None:
        reason = _quantity_reason(self._instrument(maximum="10"), Decimal("11"))
        self.assertTrue(reason.startswith("ORDER_SIZE_ABOVE_MAX"))

    def test_a_size_off_the_step_is_refused(self) -> None:
        self.assertTrue(_quantity_reason(self._instrument(), Decimal("0.25")).startswith("ORDER_SIZE_NOT_ON_STEP"))
        self.assertTrue(
            _quantity_reason(self._instrument("1", increment="1"), Decimal("1.5")).startswith("ORDER_SIZE_NOT_ON_STEP"),
        )

    def test_a_non_positive_size_is_refused(self) -> None:
        self.assertTrue(_quantity_reason(self._instrument(), Decimal(0)).startswith("INVALID_ORDER_QUANTITY"))


class GateioPositionReportFailureTests(unittest.TestCase):
    """A failed positions read is raised: an empty list would be read as a flat account."""

    @staticmethod
    def _client(http_client: SimpleNamespace) -> SimpleNamespace:
        return SimpleNamespace(
            _http_client=http_client,
            _log=SimpleNamespace(error=lambda _message: None, info=lambda _message: None),
            _traded_settle_currencies=lambda: ["usdt"],
            _settle_for=lambda _instrument_id: "usdt",
        )

    def test_a_failed_account_wide_read_is_raised(self) -> None:
        async def get_positions(_settle: str) -> list[dict]:
            raise TimeoutError("timed out")

        client = self._client(SimpleNamespace(get_positions=get_positions))
        command = SimpleNamespace(instrument_id=None)

        with self.assertRaises(TimeoutError):
            asyncio.run(GateioExecutionClient.generate_position_status_reports(client, command))

    def test_a_failed_single_instrument_read_is_raised(self) -> None:
        async def get_dual_comp_positions(_settle: str, _contract: str) -> list[dict]:
            raise TimeoutError("timed out")

        client = self._client(SimpleNamespace(get_dual_comp_positions=get_dual_comp_positions))
        command = SimpleNamespace(instrument_id=InstrumentId.from_str("BTC_USDT-PERP.GATEIO"))

        with self.assertRaises(TimeoutError):
            asyncio.run(GateioExecutionClient.generate_position_status_reports(client, command))


class GateioEndedOrderStatusTests(unittest.TestCase):
    """An order Gate has ended is reported ended, whatever it traded before that."""

    def test_a_market_order_partly_filled_then_ioc_cancelled_is_canceled(self) -> None:
        row = {"size": 10, "left": 4, "status": "finished", "finish_as": "ioc"}

        self.assertEqual(_order_status(row), OrderStatus.CANCELED)

    def test_every_other_ending_after_a_partial_fill_is_canceled(self) -> None:
        for finish_as in (
            "cancelled",
            "liquidated",
            "auto_deleveraged",
            "reduce_only",
            "position_close",
            "stp",
            "reduce_out",
        ):
            with self.subTest(finish_as=finish_as):
                row = {"size": 10, "left": 4, "status": "finished", "finish_as": finish_as}
                self.assertEqual(_order_status(row), OrderStatus.CANCELED)

    def test_a_sell_partly_filled_then_cancelled_is_canceled(self) -> None:
        row = {"size": "-10", "left": "-4", "status": "finished", "finish_as": "cancelled"}

        self.assertEqual(_order_status(row), OrderStatus.CANCELED)

    def test_a_cancel_with_nothing_traded_is_canceled(self) -> None:
        row = {"size": 10, "left": 10, "status": "finished", "finish_as": "cancelled"}

        self.assertEqual(_order_status(row), OrderStatus.CANCELED)

    def test_a_filled_order_is_filled(self) -> None:
        row = {"size": 10, "left": 0, "status": "finished", "finish_as": "filled"}

        self.assertEqual(_order_status(row), OrderStatus.FILLED)

    def test_a_working_order_that_traded_part_is_partially_filled(self) -> None:
        for finish_as in (None, "", "_new", "_update"):
            with self.subTest(finish_as=finish_as):
                row = {"size": 10, "left": 4, "status": "open", "finish_as": finish_as}
                self.assertEqual(_order_status(row), OrderStatus.PARTIALLY_FILLED)

    def test_a_working_order_that_traded_nothing_is_accepted(self) -> None:
        row = {"size": 10, "left": 10, "status": "open"}

        self.assertEqual(_order_status(row), OrderStatus.ACCEPTED)

    def test_the_report_of_an_ended_order_keeps_what_it_traded(self) -> None:
        instrument = TestInstrumentProvider.btcusdt_perp_binance()
        client = SimpleNamespace(
            account_id=AccountId("GATEIO-master"),
            _instrument_for_contract=lambda _contract: instrument,
            _resolve_client_order_id=lambda _row, _venue_order_id: ClientOrderId("O-1"),
            _clock=SimpleNamespace(timestamp_ns=lambda: 1),
            _log=SimpleNamespace(warning=lambda _message: None),
        )
        row = {
            "id": 123456,
            "contract": "BTC_USDT",
            "size": 10,
            "left": 4,
            "price": "0",
            "tif": "ioc",
            "fill_price": "65000.5",
            "status": "finished",
            "finish_as": "ioc",
            "create_time": 1700000000.5,
            "update_time": 1700000001.5,
        }

        report = GateioExecutionClient._parse_order_status_report(client, row)

        self.assertEqual(report.order_status, OrderStatus.CANCELED)
        self.assertEqual(report.order_type, OrderType.MARKET)
        self.assertEqual(report.quantity.as_decimal(), Decimal(10))
        self.assertEqual(report.filled_qty.as_decimal(), Decimal(6))
        self.assertEqual(report.avg_px, Decimal("65000.5"))
        self.assertFalse(report.is_open)

    def test_the_client_declares_that_fills_come_from_order_reports(self) -> None:
        # The engine applies the filled quantity of a CANCELED report only for such a client.
        self.assertIs(GateioExecutionClient.fills_from_order_reports, True)
