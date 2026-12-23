from __future__ import annotations

import asyncio
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest

from nautilus_trader.adapters.longbridge.config import LongbridgeDataClientConfig
from nautilus_trader.adapters.longbridge.enums import LongbridgeEnvironment
from nautilus_trader.adapters.longbridge.enums import parse_order_status
from nautilus_trader.adapters.longbridge.parsing import FillDeduplicator
from nautilus_trader.adapters.longbridge.parsing import account_balances_from_response
from nautilus_trader.adapters.longbridge.parsing import bar_from_candlestick
from nautilus_trader.adapters.longbridge.parsing import client_order_id_from_remark
from nautilus_trader.adapters.longbridge.parsing import client_order_remark
from nautilus_trader.adapters.longbridge.parsing import client_request_id
from nautilus_trader.adapters.longbridge.parsing import datetime_to_ns
from nautilus_trader.adapters.longbridge.parsing import fill_report_from_execution
from nautilus_trader.adapters.longbridge.parsing import instrument_from_static_info
from nautilus_trader.adapters.longbridge.parsing import longbridge_period_from_bar_type
from nautilus_trader.adapters.longbridge.parsing import order_status_report_from_order
from nautilus_trader.adapters.longbridge.parsing import position_reports_from_response
from nautilus_trader.adapters.longbridge.parsing import price_increment_for
from nautilus_trader.adapters.longbridge.parsing import price_tiers_from_grid_info
from nautilus_trader.adapters.longbridge.parsing import quote_tick_from_depth
from nautilus_trader.adapters.longbridge.parsing import trade_ticks_from_push
from nautilus_trader.adapters.longbridge.parsing import validate_limit_price
from nautilus_trader.adapters.longbridge.providers import LongbridgeInstrumentProvider
from nautilus_trader.adapters.longbridge.symbol import longbridge_instrument_id
from nautilus_trader.adapters.longbridge.symbol import parse_longbridge_symbol
from nautilus_trader.model.data import BarType
from nautilus_trader.model.enums import AggressorSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.objects import Currency


def _static_info(symbol: str, currency: str, lot_size: int) -> SimpleNamespace:
    return SimpleNamespace(
        symbol=symbol,
        exchange="SEHK" if symbol.endswith(".HK") else "NASDAQ",
        currency=currency,
        lot_size=lot_size,
        name_cn="",
        name_en="Test security",
        name_hk="",
    )


def _hk_grid() -> dict:
    return {
        "bid_sizes": [
            {"str_proceed": "0.010", "end_proceed": "0.250", "bid_size": "0.001"},
            {"str_proceed": "0.250", "end_proceed": "0.500", "bid_size": "0.005"},
            {"str_proceed": "0.500", "end_proceed": "10.000", "bid_size": "0.010"},
            {"str_proceed": "10.000", "end_proceed": "20.000", "bid_size": "0.020"},
        ],
    }


def _hk_instrument():
    return instrument_from_static_info(
        _static_info("700.HK", "HKD", 100),
        grid_info=_hk_grid(),
        ts_init=1,
    )


def test_datetime_to_ns_accepts_sdk_local_naive_response() -> None:
    epoch_seconds = 1_700_000_000
    sdk_value = (
        datetime.fromtimestamp(epoch_seconds, UTC)
        .astimezone()
        .replace(tzinfo=None, microsecond=123_456)
    )

    assert datetime_to_ns(sdk_value, fallback=0) == epoch_seconds * 1_000_000_000 + 123_456_000
    assert datetime_to_ns(None, fallback=42) == 42


def test_symbol_round_trip_and_rejects_out_of_scope_market() -> None:
    assert parse_longbridge_symbol("700.hk") == ("700", "HK")
    assert str(longbridge_instrument_id("AAPL.US")) == "AAPL.US.LONGBRIDGE"
    with pytest.raises(ValueError, match="invalid Longbridge symbol"):
        parse_longbridge_symbol("600519.CN")


def test_config_defaults_to_live_and_accepts_demo() -> None:
    assert LongbridgeDataClientConfig().resolved_environment() == LongbridgeEnvironment.LIVE
    assert (
        LongbridgeDataClientConfig(environment=LongbridgeEnvironment.DEMO).resolved_environment()
        == LongbridgeEnvironment.DEMO
    )


def test_price_tiers_choose_lower_boundary_and_validate_increment() -> None:
    tiers = price_tiers_from_grid_info(_hk_grid())
    assert price_increment_for("0.250", tiers) == Decimal("0.001")
    assert price_increment_for("0.255", tiers) == Decimal("0.005")
    validate_limit_price("10.020", tiers)
    with pytest.raises(ValueError, match="not aligned"):
        validate_limit_price("10.010", tiers)


def test_hk_instrument_preserves_currency_lot_and_complete_price_tiers() -> None:
    instrument = _hk_instrument()
    assert str(instrument.id) == "700.HK.LONGBRIDGE"
    assert instrument.quote_currency.code == "HKD"
    assert instrument.lot_size.as_decimal() == Decimal(100)
    assert instrument.price_increment.as_decimal() == Decimal("0.001")
    assert len(instrument.info["price_tiers"]) == 4


def test_hk_instrument_fails_closed_without_dynamic_price_tiers() -> None:
    with pytest.raises(ValueError, match="requires price tiers"):
        instrument_from_static_info(
            _static_info("700.HK", "HKD", 100),
            grid_info=None,
            ts_init=1,
        )


def test_us_instrument_uses_cent_increment_and_one_share_lot() -> None:
    instrument = instrument_from_static_info(
        _static_info("AAPL.US", "USD", 1),
        grid_info=None,
        ts_init=1,
    )
    assert instrument.quote_currency.code == "USD"
    assert instrument.price_increment.as_decimal() == Decimal("0.01")
    assert instrument.min_quantity.as_decimal() == Decimal(1)


def test_account_balances_keep_currencies_separate_and_lock_settling_cash() -> None:
    response = SimpleNamespace(
        cash_infos=[
            SimpleNamespace(
                currency="USD",
                available_cash="100",
                frozen_cash="5",
                settling_cash="7",
            ),
            SimpleNamespace(
                currency="HKD",
                available_cash="800",
                frozen_cash="20",
                settling_cash="30",
            ),
        ],
    )
    balances = account_balances_from_response(response)
    assert [balance.currency.code for balance in balances] == ["USD", "HKD"]
    assert balances[0].total.as_decimal() == Decimal(112)
    assert balances[0].locked.as_decimal() == Decimal(12)
    assert balances[0].free.as_decimal() == Decimal(100)
    assert balances[1].total.as_decimal() == Decimal(850)


def test_positions_reject_multiple_nonempty_account_channels() -> None:
    response = SimpleNamespace(
        channels=[
            SimpleNamespace(account_channel="lb", positions=[SimpleNamespace(symbol="700.HK")]),
            SimpleNamespace(account_channel="other", positions=[SimpleNamespace(symbol="AAPL.US")]),
        ],
    )
    with pytest.raises(ValueError, match="multiple Longbridge position channels"):
        position_reports_from_response(
            response,
            account_id=AccountId("LONGBRIDGE-test"),
            instruments={},
            ts_init=1,
        )


def test_position_mapping_preserves_long_quantity_and_cost() -> None:
    instrument = _hk_instrument()
    response = SimpleNamespace(
        channels=[
            SimpleNamespace(
                account_channel="lb",
                positions=[SimpleNamespace(symbol="700.HK", quantity="200", cost_price="321.50")],
            ),
        ],
    )
    reports = position_reports_from_response(
        response,
        account_id=AccountId("LONGBRIDGE-test"),
        instruments={"700.HK": instrument},
        ts_init=1,
    )
    assert len(reports) == 1
    assert reports[0].position_side == PositionSide.LONG
    assert reports[0].quantity.as_decimal() == Decimal(200)
    assert reports[0].avg_px_open == Decimal("321.50")


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("OrderStatus.WaitToNew", OrderStatus.SUBMITTED),
        ("OrderStatus.New", OrderStatus.ACCEPTED),
        ("OrderStatus.PendingReplace", OrderStatus.PENDING_UPDATE),
        ("OrderStatus.PartialFilled", OrderStatus.PARTIALLY_FILLED),
        ("OrderStatus.PendingCancel", OrderStatus.PENDING_CANCEL),
        ("OrderStatus.Filled", OrderStatus.FILLED),
        ("OrderStatus.Rejected", OrderStatus.REJECTED),
        ("OrderStatus.Canceled", OrderStatus.CANCELED),
    ],
)
def test_order_status_mapping(source: str, expected: OrderStatus) -> None:
    assert parse_order_status(source) == expected


def test_order_identity_is_stable_recoverable_and_manual_orders_remain_external() -> None:
    client_order_id = ClientOrderId("O-20260830-001")
    assert client_request_id(client_order_id) == client_request_id(client_order_id)
    assert len(client_request_id(client_order_id)) == 36
    remark = client_order_remark(client_order_id)
    assert client_order_id_from_remark(remark) == client_order_id
    assert client_order_id_from_remark("placed manually") is None


def test_fill_deduplicator_defers_unpriced_push_gap_to_history() -> None:
    deduplicator = FillDeduplicator()

    assert deduplicator.push_delta("order-1", "100", last_quantity="20") is None
    assert deduplicator.historical_delta("order-1", "trade-1", "40") == Decimal(40)
    assert deduplicator.historical_delta("order-1", "trade-2", "60") == Decimal(60)


def test_order_snapshot_maps_identity_status_and_timestamps() -> None:
    instrument = _hk_instrument()
    submitted_at = datetime(2026, 8, 30, 1, 2, 3, 456789, tzinfo=UTC)
    order = SimpleNamespace(
        order_id="12345",
        symbol="700.HK",
        side="OrderSide.Buy",
        order_type="OrderType.LO",
        time_in_force="TimeInForceType.Day",
        status="OrderStatus.PartialFilled",
        quantity="200",
        executed_quantity="100",
        price="320.20",
        executed_price="320.10",
        submitted_at=submitted_at,
        updated_at=submitted_at,
        remark="EP:O-20260830-001",
        msg="",
    )
    report = order_status_report_from_order(
        order,
        account_id=AccountId("LONGBRIDGE-test"),
        instrument=instrument,
        ts_init=1,
    )
    assert report.client_order_id == ClientOrderId("O-20260830-001")
    assert report.order_status == OrderStatus.PARTIALLY_FILLED
    assert report.quantity.as_decimal() == Decimal(200)
    assert report.filled_qty.as_decimal() == Decimal(100)
    assert report.ts_accepted == 1_788_051_723_456_789_000


def test_fill_deduplicator_reconciles_pushes_with_ordered_execution_history() -> None:
    deduplicator = FillDeduplicator()
    first = deduplicator.push_delta("order-1", "100")
    assert first is not None
    assert first[1] == Decimal(100)
    assert deduplicator.push_delta("order-1", "100") is None

    assert deduplicator.historical_delta("order-1", "trade-1", "40") is None
    assert deduplicator.historical_delta("order-1", "trade-2", "60") is None
    assert deduplicator.historical_delta("order-1", "trade-2", "60") is None
    assert deduplicator.historical_delta("order-1", "trade-3", "20") == Decimal(20)


def test_execution_maps_to_fill_report_with_venue_trade_identity() -> None:
    instrument = _hk_instrument()
    execution = SimpleNamespace(
        order_id="order-1",
        trade_id="trade-1",
        symbol="700.HK",
        trade_done_at=datetime(2026, 8, 30, 2, 0, tzinfo=UTC),
        quantity="100",
        price="320.20",
    )
    report = fill_report_from_execution(
        execution,
        account_id=AccountId("LONGBRIDGE-test"),
        instrument=instrument,
        order_side="OrderSide.Buy",
        currency=Currency.from_str("HKD"),
        ts_init=1,
        client_order_id=ClientOrderId("O-20260830-001"),
    )
    assert report.trade_id.value == "trade-1"
    assert report.last_qty.as_decimal() == Decimal(100)
    assert report.last_px.as_decimal() == Decimal("320.200")
    assert report.commission.as_decimal() == Decimal(0)


def test_depth_trade_and_candlestick_market_data_mapping() -> None:
    instrument = _hk_instrument()
    now = datetime(2026, 8, 30, 2, 0, tzinfo=UTC)
    depth = SimpleNamespace(
        bids=[
            SimpleNamespace(price="320.000", volume=100),
            SimpleNamespace(price="320.200", volume=200),
        ],
        asks=[
            SimpleNamespace(price="320.600", volume=300),
            SimpleNamespace(price="320.400", volume=400),
        ],
    )
    quote = quote_tick_from_depth("700.HK", depth, instrument=instrument, ts_init=99)
    assert quote.bid_price.as_decimal() == Decimal("320.200")
    assert quote.ask_price.as_decimal() == Decimal("320.400")
    assert quote.bid_size.as_decimal() == Decimal(200)
    assert quote.ts_event == 99

    trades = SimpleNamespace(
        trades=[
            SimpleNamespace(
                price="320.200",
                volume=100,
                timestamp=now,
                direction="TradeDirection.Up",
            ),
        ],
    )
    first = trade_ticks_from_push("700.HK", trades, instrument=instrument, ts_init=100)
    replay = trade_ticks_from_push("700.HK", trades, instrument=instrument, ts_init=101)
    assert first[0].aggressor_side == AggressorSide.BUYER
    assert first[0].trade_id == replay[0].trade_id
    assert first[0].size.as_decimal() == Decimal(100)

    bar_type = BarType.from_str("700.HK.LONGBRIDGE-1-MINUTE-LAST-EXTERNAL")
    assert longbridge_period_from_bar_type(bar_type) == "Min_1"
    candle = SimpleNamespace(
        open="320.000",
        high="320.600",
        low="319.800",
        close="320.400",
        volume=1000,
        timestamp=now,
    )
    bar = bar_from_candlestick(bar_type, candle, instrument=instrument, ts_init=102)
    assert bar.close.as_decimal() == Decimal("320.400")
    assert bar.volume.as_decimal() == Decimal(1000)


def test_instrument_provider_loads_explicit_hk_and_us_symbols() -> None:
    class FakeQuoteClient:
        async def static_info(self, symbols: list[str]):
            rows = {
                "700.HK": _static_info("700.HK", "HKD", 100),
                "AAPL.US": _static_info("AAPL.US", "USD", 1),
            }
            return [rows[symbol] for symbol in symbols]

    async def load_grid(symbol: str):
        assert symbol == "700.HK"
        return _hk_grid()

    provider = LongbridgeInstrumentProvider(FakeQuoteClient(), grid_info_loader=load_grid)
    asyncio.run(
        provider.load_ids_async(
            [
                InstrumentId.from_str("700.HK.LONGBRIDGE"),
                InstrumentId.from_str("AAPL.US.LONGBRIDGE"),
            ],
        ),
    )
    assert provider.find(InstrumentId.from_str("700.HK.LONGBRIDGE")) is not None
    assert provider.find(InstrumentId.from_str("AAPL.US.LONGBRIDGE")) is not None
