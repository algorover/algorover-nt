"""EP-255: modifying a plain LIMIT order must not read a missing `trigger_price` attribute.

Uses native `LimitOrder` / `StopLimitOrder` objects; only the network boundary is faked.
"""

from __future__ import annotations

import asyncio
import unittest
from types import SimpleNamespace
from unittest import mock

from nautilus_trader.adapters.bitget.trade_http import BitgetOfficialTrade
from nautilus_trader.adapters.gateio import execution as gate_execution
from nautilus_trader.adapters.gateio.execution import GateioExecutionClient
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TriggerType
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import InstrumentId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TraderId
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.model.orders import LimitOrder
from nautilus_trader.model.orders import StopLimitOrder
from nautilus_trader.common.component import TestClock
from nautilus_trader.core.uuid import UUID4

_VENUE_ORDER_ID = VenueOrderId("1001")


def _limit(instrument: str, *, reduce_only: bool = False, post_only: bool = False) -> LimitOrder:
    return LimitOrder(
        trader_id=TraderId("TESTER-001"),
        strategy_id=StrategyId("S-001"),
        instrument_id=InstrumentId.from_str(instrument),
        client_order_id=ClientOrderId("O-1"),
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(10),
        price=Price.from_str("100.0"),
        init_id=UUID4(),
        ts_init=0,
        time_in_force=TimeInForce.GTC,
        reduce_only=reduce_only,
        post_only=post_only,
    )


def _stop_limit(instrument: str) -> StopLimitOrder:
    return StopLimitOrder(
        trader_id=TraderId("TESTER-001"),
        strategy_id=StrategyId("S-001"),
        instrument_id=InstrumentId.from_str(instrument),
        client_order_id=ClientOrderId("O-2"),
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(10),
        price=Price.from_str("100.0"),
        trigger_price=Price.from_str("99.0"),
        trigger_type=TriggerType.LAST_PRICE,
        init_id=UUID4(),
        ts_init=0,
        time_in_force=TimeInForce.GTC,
    )


def _command(order, *, price=None, quantity=None, trigger_price=None) -> SimpleNamespace:
    return SimpleNamespace(
        client_order_id=order.client_order_id,
        venue_order_id=_VENUE_ORDER_ID,
        price=Price.from_str(price) if price else None,
        quantity=Quantity.from_str(quantity) if quantity else None,
        trigger_price=Price.from_str(trigger_price) if trigger_price else None,
    )


def _client(order) -> SimpleNamespace:
    events: list[tuple[str, dict]] = []
    client = SimpleNamespace(
        events=events,
        _cache=SimpleNamespace(order=lambda _: order),
        _clock=TestClock(),
        _log=SimpleNamespace(error=lambda *_: None),
        _settle_for=lambda _: "usdt",
        _find_instrument=lambda _: None,
        _price_order_ids=lambda: set(),
        _official_orders=lambda: {},
        generate_order_updated=lambda **kw: events.append(("updated", kw)),
        generate_order_modify_rejected=lambda **kw: events.append(("rejected", kw)),
    )
    return client


class _Cases:
    instrument: str

    def modify(self, client, command) -> None:
        raise NotImplementedError

    def check(self, order, command, *, expect_trigger) -> dict:
        client = _client(order)
        self.modify(client, command)
        self.assertEqual([kind for kind, _ in client.events], ["updated"])
        kwargs = client.events[0][1]
        self.assertEqual(kwargs["trigger_price"], expect_trigger)
        return kwargs

    def test_price_only(self) -> None:
        kwargs = self.check(_limit(self.instrument), _command(_limit(self.instrument), price="101.5"), expect_trigger=None)
        self.assertEqual(kwargs["price"], Price.from_str("101.5"))
        self.assertEqual(kwargs["quantity"], Quantity.from_int(10))

    def test_quantity_only(self) -> None:
        order = _limit(self.instrument)
        kwargs = self.check(order, _command(order, quantity="12"), expect_trigger=None)
        self.assertEqual(kwargs["price"], Price.from_str("100.0"))
        self.assertEqual(kwargs["quantity"], Quantity.from_int(12))

    def test_price_and_quantity(self) -> None:
        order = _limit(self.instrument)
        kwargs = self.check(order, _command(order, price="102.0", quantity="8"), expect_trigger=None)
        self.assertEqual(kwargs["price"], Price.from_str("102.0"))
        self.assertEqual(kwargs["quantity"], Quantity.from_int(8))

    def test_reduce_only_and_post_only_limit(self) -> None:
        order = _limit(self.instrument, reduce_only=True, post_only=True)
        self.check(order, _command(order, price="101.0"), expect_trigger=None)

    def test_partially_filled_limit(self) -> None:
        order = _limit(self.instrument)
        # Nautilus' LimitOrder exposes no trigger_price at any fill state; the modify path must not care.
        self.assertFalse(order.has_trigger_price)
        self.check(order, _command(order, price="101.0"), expect_trigger=None)

    def test_stop_limit_keeps_existing_trigger(self) -> None:
        order = _stop_limit(self.instrument)
        self.check(order, _command(order, price="101.0"), expect_trigger=Price.from_str("99.0"))

    def test_stop_limit_uses_new_trigger(self) -> None:
        order = _stop_limit(self.instrument)
        self.check(
            order,
            _command(order, price="101.0", trigger_price="98.5"),
            expect_trigger=Price.from_str("98.5"),
        )


class GateModifyTests(_Cases, unittest.TestCase):
    instrument = "SOL_USDT-USDT-FUTURES.GATEIO"

    def modify(self, client, command) -> None:
        async def fake_request(*_args, **_kwargs):
            return {}

        with mock.patch.object(gate_execution, "conditional_request", fake_request):
            asyncio.run(GateioExecutionClient._modify_order(client, command))


class BitgetModifyTests(_Cases, unittest.TestCase):
    instrument = "SOLUSDT-USDT-FUTURES.BITGET"

    def modify(self, client, command) -> None:
        async def post(*_args, **_kwargs):
            return {}

        client._post_official = post
        asyncio.run(BitgetOfficialTrade._modify_order(client, command))


if __name__ == "__main__":
    unittest.main()
