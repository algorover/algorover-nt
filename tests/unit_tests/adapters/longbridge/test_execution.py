from __future__ import annotations

import asyncio
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import pytest

from nautilus_trader.adapters.longbridge.config import LongbridgeExecClientConfig
from nautilus_trader.adapters.longbridge.execution import LongbridgeExecutionClient
from nautilus_trader.adapters.longbridge.parsing import client_order_remark
from nautilus_trader.adapters.longbridge.parsing import instrument_from_static_info
from nautilus_trader.adapters.longbridge.providers import LongbridgeInstrumentProvider
from nautilus_trader.adapters.longbridge.sdk import LongbridgeTradeClient
from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import SubmitOrder
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


def _instrument():
    return instrument_from_static_info(
        SimpleNamespace(
            symbol="700.HK",
            exchange="SEHK",
            currency="HKD",
            lot_size=100,
            name_cn="腾讯控股",
            name_en="Tencent",
            name_hk="騰訊控股",
        ),
        grid_info={
            "bid_sizes": [
                {"str_proceed": "0.01", "end_proceed": "500", "bid_size": "0.01"},
            ],
        },
        ts_init=0,
    )


class FakeTradeClient:
    def __init__(self) -> None:
        self.submit_error: Exception | None = None
        self.orders: list[Any] = []
        self.submissions: list[dict[str, Any]] = []

    async def submit_order(self, **kwargs: Any) -> Any:
        self.submissions.append(kwargs)
        if self.submit_error is not None:
            raise self.submit_error
        return SimpleNamespace(order_id="venue-1")

    async def today_orders(self, **kwargs: Any) -> list[Any]:
        return self.orders


@pytest.fixture
def execution_client():
    instrument = _instrument()
    trade_client = FakeTradeClient()
    provider = LongbridgeInstrumentProvider(SimpleNamespace())
    provider.add(instrument)
    clock = LiveClock()
    msgbus = MessageBus(TestIdStubs.trader_id(), clock)
    client = LongbridgeExecutionClient(
        loop=asyncio.get_event_loop_policy().new_event_loop(),
        client=trade_client,  # type: ignore[arg-type]
        msgbus=msgbus,
        cache=TestComponentStubs.cache(),
        clock=clock,
        instrument_provider=provider,
        config=LongbridgeExecClientConfig(app_key="key", app_secret="secret", access_token="token"),
    )
    yield client, trade_client, instrument, msgbus, clock
    client._loop.close()


@pytest.mark.asyncio
async def test_submit_uses_idempotency_and_recovers_lost_response(execution_client) -> None:
    client, trade_client, instrument, msgbus, clock = execution_client
    events: list[Any] = []
    msgbus.register("ExecEngine.process", events.append)
    order = TestExecStubs.limit_order(
        instrument=instrument,
        quantity=instrument.make_qty(100),
        price=instrument.make_price("100.00"),
        time_in_force=TimeInForce.DAY,
    )
    client._cache.add_order(order)
    trade_client.submit_error = TimeoutError("response lost")
    trade_client.orders = [
        SimpleNamespace(order_id="recovered-1", remark=client_order_remark(order.client_order_id)),
    ]

    await client._submit_order(
        SubmitOrder(
            trader_id=order.trader_id,
            strategy_id=order.strategy_id,
            order=order,
            command_id=UUID4(),
            ts_init=clock.timestamp_ns(),
        ),
    )

    assert [type(event).__name__ for event in events] == ["OrderSubmitted", "OrderAccepted"]
    assert events[-1].venue_order_id.value == "recovered-1"
    assert len(trade_client.submissions) == 1
    assert trade_client.submissions[0]["remark"] == client_order_remark(order.client_order_id)
    assert len(trade_client.submissions[0]["request_id"]) == 36


@pytest.mark.asyncio
async def test_uncertain_submit_without_reconciliation_is_not_retried_or_rejected(
    execution_client,
) -> None:
    client, trade_client, instrument, msgbus, clock = execution_client
    events: list[Any] = []
    msgbus.register("ExecEngine.process", events.append)
    order = TestExecStubs.limit_order(
        instrument=instrument,
        quantity=instrument.make_qty(100),
        price=instrument.make_price("100.00"),
        time_in_force=TimeInForce.DAY,
    )
    client._cache.add_order(order)
    trade_client.submit_error = TimeoutError("response lost")

    await client._submit_order(
        SubmitOrder(
            trader_id=order.trader_id,
            strategy_id=order.strategy_id,
            order=order,
            command_id=UUID4(),
            ts_init=clock.timestamp_ns(),
        ),
    )

    assert [type(event).__name__ for event in events] == ["OrderSubmitted"]
    assert len(trade_client.submissions) == 1


@pytest.mark.asyncio
async def test_trade_sdk_wrapper_maps_only_supported_enum_names() -> None:
    calls: list[dict[str, Any]] = []

    class Context:
        async def submit_order(self, **kwargs: Any) -> Any:
            calls.append(kwargs)
            return SimpleNamespace(order_id="1")

    openapi = SimpleNamespace(
        OrderType=SimpleNamespace(LO="sdk-limit"),
        OrderSide=SimpleNamespace(Buy="sdk-buy"),
        TimeInForceType=SimpleNamespace(Day="sdk-day"),
    )
    client = LongbridgeTradeClient(Context(), openapi)

    await client.submit_order(
        symbol="700.HK",
        order_type="LO",
        side="Buy",
        quantity=Decimal(100),
        time_in_force="Day",
        price=Decimal(100),
        remark="EP:test",
        request_id="request-id",
    )

    assert calls == [
        {
            "symbol": "700.HK",
            "order_type": "sdk-limit",
            "side": "sdk-buy",
            "submitted_quantity": Decimal(100),
            "time_in_force": "sdk-day",
            "submitted_price": Decimal(100),
            "remark": "EP:test",
            "client_request_id": "request-id",
        },
    ]
