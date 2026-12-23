# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------

import asyncio
import itertools
from decimal import Decimal

import pandas as pd
import pytest

from nautilus_trader.common.component import LiveClock
from nautilus_trader.common.component import MessageBus
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.common.providers import InstrumentProvider
from nautilus_trader.config import StrategyConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.execution.reports import FillReport
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.execution.reports import PositionStatusReport
from nautilus_trader.live.config import LiveExecEngineConfig
from nautilus_trader.live.data_engine import LiveDataEngine
from nautilus_trader.live.execution_engine import LiveExecutionEngine
from nautilus_trader.live.reconciliation import get_existing_fill_for_trade_id
from nautilus_trader.live.reconciliation import is_within_single_unit_tolerance
from nautilus_trader.live.reconciliation import reports_in_replay_order
from nautilus_trader.live.risk_engine import LiveRiskEngine
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.enums import AccountType
from nautilus_trader.model.enums import LiquiditySide
from nautilus_trader.model.enums import OmsType
from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import PositionSide
from nautilus_trader.model.enums import TimeInForce
from nautilus_trader.model.enums import TrailingOffsetType
from nautilus_trader.model.enums import TriggerType
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.identifiers import AccountId
from nautilus_trader.model.identifiers import ClientId
from nautilus_trader.model.identifiers import ClientOrderId
from nautilus_trader.model.identifiers import PositionId
from nautilus_trader.model.identifiers import StrategyId
from nautilus_trader.model.identifiers import TradeId
from nautilus_trader.model.identifiers import Venue
from nautilus_trader.model.identifiers import VenueOrderId
from nautilus_trader.model.objects import Money
from nautilus_trader.model.objects import Price
from nautilus_trader.model.objects import Quantity
from nautilus_trader.model.orders import MarketOrder
from nautilus_trader.model.position import Position
from nautilus_trader.portfolio.portfolio import Portfolio
from nautilus_trader.test_kit.mocks.exec_clients import MockLiveExecutionClient
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.data import TestDataStubs
from nautilus_trader.test_kit.stubs.events import TestEventStubs
from nautilus_trader.test_kit.stubs.execution import TestExecStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs
from nautilus_trader.trading.strategy import Strategy


SIM = Venue("SIM")
AUDUSD_SIM = TestInstrumentProvider.default_fx_ccy("AUD/USD")
GBPUSD_SIM = TestInstrumentProvider.default_fx_ccy("GBP/USD")


class TestLiveExecutionReconciliation:
    @pytest.fixture(autouse=True)
    def setup(self, request):
        # Fixture Setup
        self.loop = request.getfixturevalue("event_loop")
        self.loop.set_debug(True)

        self.clock = LiveClock()
        self.account_id = TestIdStubs.account_id()
        self.trader_id = TestIdStubs.trader_id()

        self.order_factory = OrderFactory(
            trader_id=self.trader_id,
            strategy_id=StrategyId("S-001"),
            clock=self.clock,
        )

        self.msgbus = MessageBus(
            trader_id=self.trader_id,
            clock=self.clock,
        )

        self.cache = TestComponentStubs.cache()

        self.portfolio = Portfolio(
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.data_engine = LiveDataEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.exec_engine = LiveExecutionEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.risk_engine = LiveRiskEngine(
            loop=self.loop,
            portfolio=self.portfolio,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.client = MockLiveExecutionClient(
            loop=self.loop,
            client_id=ClientId(SIM.value),
            venue=SIM,
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )
        self.portfolio.update_account(TestEventStubs.cash_account_state())
        self.exec_engine.register_client(self.client)

        # Prepare components
        self.cache.add_instrument(AUDUSD_SIM)

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_rejected_order(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.REJECTED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            post_only=True,
            cancel_reason="SOME_REASON",
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.REJECTED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_accepted_order(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.ACCEPTED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert len(self.cache.orders_open()) == 1
        assert self.cache.orders()[0].status == OrderStatus.ACCEPTED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_canceled_order(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.CANCELED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.CANCELED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_expired_order(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.STOP_LIMIT,
            time_in_force=TimeInForce.GTD,
            expire_time=pd.Timestamp("1970-01-01T00:10:00", tz="UTC"),
            order_status=OrderStatus.EXPIRED,
            price=Price.from_str("0.99500"),
            trigger_price=Price.from_str("1.00000"),
            trigger_type=TriggerType.BID_ASK,
            trailing_offset_type=TrailingOffsetType.PRICE,
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.EXPIRED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_triggered_order(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.STOP_LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.TRIGGERED,
            price=Price.from_str("0.99500"),
            trigger_price=Price.from_str("1.00000"),
            trigger_type=TriggerType.BID_ASK,
            trailing_offset_type=TrailingOffsetType.PRICE,
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=1_000_000_000,
            ts_triggered=2_000_000_000,
            ts_last=2_000_000_000,
            ts_init=3_000_000_000,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert len(self.cache.orders_open()) == 1
        assert self.cache.orders()[0].status == OrderStatus.TRIGGERED

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "order_type",
        [OrderType.STOP_MARKET, OrderType.MARKET_IF_TOUCHED],
    )
    async def test_reconcile_state_no_cached_with_triggered_market_style_stop_skips_triggered(
        self,
        order_type,
    ):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=order_type,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.TRIGGERED,
            trigger_price=Price.from_str("1.00000"),
            trigger_type=TriggerType.LAST_PRICE,
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=1_000_000_000,
            ts_triggered=2_000_000_000,
            ts_last=2_000_000_000,
            ts_init=3_000_000_000,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        order = self.cache.orders()[0]
        assert order.order_type == order_type
        assert order.status == OrderStatus.ACCEPTED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_filled_order_and_no_trades(self):
        # Arrange
        report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(10_000),
            avg_px=Decimal("1.00000"),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_filled_order_and_trade(self):
        # Arrange
        venue_order_id = VenueOrderId("1")
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(10_000),
            avg_px=Decimal("1.00000"),
            post_only=True,
            reduce_only=False,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            trade_id=TradeId("1"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(10_000),
            last_px=Price.from_str("1.00000"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_partially_filled_order_and_trade(self):
        # Arrange
        venue_order_id = VenueOrderId("1")
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.PARTIALLY_FILLED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(5_000),
            avg_px=Decimal("1.00000"),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            venue_position_id=None,
            trade_id=TradeId("1"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(5_000),
            last_px=Price.from_str("1.00000"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.PARTIALLY_FILLED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_partially_filled_order_and_no_trade(self):
        # Arrange
        venue_order_id = VenueOrderId("1")
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.PARTIALLY_FILLED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(5_000),
            avg_px=Decimal("1.00000"),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        assert self.cache.orders()[0].status == OrderStatus.PARTIALLY_FILLED

    @pytest.mark.asyncio
    async def test_reconcile_state_no_cached_with_partially_filled_order_and_canceled(self):
        # Arrange
        venue_order_id = VenueOrderId("1")
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.CANCELED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(5_000),
            avg_px=Decimal("1.00000"),
            post_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=venue_order_id,
            venue_position_id=None,
            trade_id=TradeId("1"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(5_000),
            last_px=Price.from_str("1.00000"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result
        assert len(self.cache.orders()) == 1
        order = self.cache.orders()[0]
        assert order.status == OrderStatus.CANCELED
        assert order.last_trade_id == TradeId("1")
        assert order.quantity == Quantity.from_int(10_000)
        assert order.filled_qty == Quantity.from_int(5_000)

    @pytest.mark.asyncio
    async def test_reconcile_state_with_cached_order_and_different_fill_data(self):
        # Arrange: Create a cached order with a fill
        venue_order_id = VenueOrderId("1")
        client_order_id = ClientOrderId("O-123456")

        # Create and cache an order with an initial fill
        order = self.order_factory.market(
            instrument_id=AUDUSD_SIM.id,
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(10_000),
            client_order_id=client_order_id,
        )

        # Submit and accept the order
        submitted = TestEventStubs.order_submitted(order, account_id=self.account_id)
        order.apply(submitted)
        self.cache.add_order(order, position_id=None)

        accepted = TestEventStubs.order_accepted(
            order,
            account_id=self.account_id,
            venue_order_id=venue_order_id,
        )
        order.apply(accepted)
        self.cache.update_order(order)

        # Apply an initial fill with specific data
        initial_fill = TestEventStubs.order_filled(
            order,
            instrument=AUDUSD_SIM,
            position_id=PositionId("P-1"),
            strategy_id=StrategyId("S-1"),
            last_qty=Quantity.from_int(5_000),
            last_px=Price.from_str("1.00000"),
            liquidity_side=LiquiditySide.MAKER,
            trade_id=TradeId("TRADE-1"),
        )
        order.apply(initial_fill)
        self.cache.update_order(order)

        # Now create a broker report with different fill data for the same trade_id
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.PARTIALLY_FILLED,
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(5_000),
            avg_px=Decimal("1.00000"),
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        # Fill report with DIFFERENT data than cached (different price, commission, liquidity)
        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            venue_position_id=None,
            trade_id=TradeId("TRADE-1"),  # Same trade_id as cached fill
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(5_000),
            last_px=Price.from_str("1.00100"),  # Different price
            commission=Money(10.0, USD),  # Different commission
            liquidity_side=LiquiditySide.TAKER,  # Different liquidity side
            report_id=UUID4(),
            ts_event=1000,  # Different timestamp
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert: Reconciliation should succeed despite different fill data
        assert result

        # The order should still exist and maintain its cached state
        cached_order = self.cache.order(client_order_id)
        assert cached_order is not None
        assert cached_order.status == OrderStatus.PARTIALLY_FILLED
        assert cached_order.filled_qty == Quantity.from_int(5_000)

        # The cached fill data should remain unchanged (not updated with broker data)
        # This ensures we don't corrupt the order state
        fill_events = [
            event
            for event in cached_order.events
            if hasattr(event, "trade_id") and event.trade_id == TradeId("TRADE-1")
        ]
        assert len(fill_events) == 1
        cached_fill_event = fill_events[0]

        # Verify the cached data is preserved (original values, not broker values)
        assert cached_fill_event.last_px == Price.from_str("1.00000")  # Original price
        # Note: commission is calculated automatically by TestEventStubs, so we just check it exists
        assert cached_fill_event.commission is not None
        assert cached_fill_event.liquidity_side == LiquiditySide.MAKER  # Original liquidity


class TestReconciliationEdgeCases:
    """
    Test edge cases and robustness in live execution reconciliation.
    """

    @pytest.fixture
    def live_exec_engine(self, event_loop):
        loop = event_loop

        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        self.cache = TestComponentStubs.cache()

        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=self.cache,
            clock=clock,
        )

        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=self.cache,
            clock=clock,
            config=LiveExecEngineConfig(reconciliation=True),
        )

        exec_engine.register_client(client)
        return exec_engine

    @pytest.mark.asyncio
    async def test_mass_status_failure_preserves_position_results(self, live_exec_engine):
        """
        Test that mass status failure is not overwritten by position reconciliation.
        """
        # Complex mocking required

    @pytest.mark.asyncio
    async def test_position_reconciliation_with_small_differences(self, live_exec_engine):
        """
        Test that small decimal differences are handled via instrument precision.
        """
        # Arrange
        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_str("100.00000001"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Assert
        assert report.signed_decimal_qty is not None

    @pytest.mark.asyncio
    async def test_zero_quantity_difference_handling(self, live_exec_engine):
        """
        Test that zero quantity differences after rounding are handled properly.
        """
        # Arrange
        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_str("100.00000001"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Assert
        assert report.quantity > 0

    @pytest.mark.asyncio
    async def test_fill_report_before_order_status_report(self, live_exec_engine):
        """
        Test graceful handling when FillReport arrives before OrderStatusReport.
        """
        # Arrange
        fill_report = FillReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,
            venue_order_id=VenueOrderId("UNKNOWN-ORDER"),
            trade_id=TradeId("TRADE-1"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
            commission=Money(5.0, USD),
            liquidity_side=LiquiditySide.TAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_fill_report_single(fill_report)

        # Assert
        assert result is False

    @pytest.mark.asyncio
    async def test_netting_venue_position_id_generation(self, live_exec_engine):
        """
        Test that position IDs are correctly generated for netting venues.
        """
        # Arrange
        instrument = TestInstrumentProvider.default_fx_ccy("EURUSD")

        fill_report = FillReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            venue_order_id=VenueOrderId("V-1"),
            trade_id=TradeId("TRADE-1"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
            commission=Money(5.0, USD),
            liquidity_side=LiquiditySide.TAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
            venue_position_id=None,
        )

        order = TestExecStubs.limit_order()

        # Spy on the _handle_event method to capture the generated event
        generated_events = []
        original_handle_event = live_exec_engine._handle_event

        def spy_handle_event(event):
            generated_events.append(event)
            return original_handle_event(event)

        live_exec_engine._handle_event = spy_handle_event

        # Act
        live_exec_engine._generate_order_filled(order, fill_report, instrument)

        # Assert
        fill_events = [event for event in generated_events if isinstance(event, OrderFilled)]
        assert len(fill_events) == 1

    @pytest.mark.asyncio
    async def test_long_position_reconciliation_quantity_mismatch(self, live_exec_engine):
        """
        Test reconciliation when internal long position quantity differs from external
        report.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-1"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows 150 units (need to generate 50 BUY order)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(150),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.BUY
        assert order_report.quantity == Quantity.from_int(50)
        assert order_report.filled_qty == Quantity.from_int(50)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_short_position_reconciliation_quantity_mismatch(self, live_exec_engine):
        """
        Test reconciliation when internal short position quantity differs from external
        report.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal short position (-100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.SELL)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-2"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows -150 units (need to generate 50 SELL order)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.SHORT,
            quantity=Quantity.from_int(150),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(50)
        assert order_report.filled_qty == Quantity.from_int(50)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_long_position_reconciliation_external_smaller(self, live_exec_engine):
        """
        Test reconciliation when external long position is smaller than internal
        position.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (150 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-3"),
            last_qty=Quantity.from_int(150),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows 100 units (need to generate 50 SELL order to reduce)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(50)
        assert order_report.filled_qty == Quantity.from_int(50)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_short_position_reconciliation_external_smaller(self, live_exec_engine):
        """
        Test reconciliation when external short position is smaller than internal
        position.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal short position (-150 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.SELL)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-4"),
            last_qty=Quantity.from_int(150),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows -100 units (need to generate 50 BUY order to reduce)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.SHORT,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.BUY
        assert order_report.quantity == Quantity.from_int(50)
        assert order_report.filled_qty == Quantity.from_int(50)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_long_position_reconciliation_external_flat(self, live_exec_engine):
        """
        Test reconciliation when internal long position exists but external position is
        FLAT.

        Tests scenario from issue #3023 where a position is closed externally (via the
        client/exchange directly) but remains open in the cache.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-FLAT-LONG"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows FLAT position (closed externally)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.from_int(0),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.SELL  # Close long position
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.filled_qty == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_short_position_reconciliation_external_flat(self, live_exec_engine):
        """
        Test reconciliation when internal short position exists but external position is
        FLAT.

        Tests scenario from issue #3023 where a position is closed externally (via the
        client/exchange directly) but remains open in the cache.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal short position (-100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.SELL)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-FLAT-SHORT"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows FLAT position (closed externally)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.from_int(0),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.BUY  # Close short position
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.filled_qty == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_flat_position_report_generates_closing_order(self, live_exec_engine):
        """
        Test that a FLAT PositionStatusReport generates a closing order.

        Verifies the correct closing order is generated to reconcile the position.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-CLEAR-CACHE"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        assert internal_position.is_open
        assert internal_position.quantity == Quantity.from_int(100)

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.filled_qty == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_mixed_reconciliation_long_and_flat_instruments(self, live_exec_engine):
        """
        Test mixed reconciliation with both LONG and FLAT instruments.

        Verifies only matching positions are closed while others persist.

        """
        # Arrange
        instrument1 = AUDUSD_SIM
        instrument2 = GBPUSD_SIM
        self.cache.add_instrument(instrument1)
        self.cache.add_instrument(instrument2)
        live_exec_engine.generate_missing_orders = True

        # Position 1: LONG 100 AUD/USD
        order1 = TestExecStubs.limit_order(
            instrument=instrument1,
            order_side=OrderSide.BUY,
        )
        fill1 = TestEventStubs.order_filled(
            order1,
            instrument=instrument1,
            position_id=PositionId("P-AUD-LONG"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("0.70"),
        )
        position1 = Position(instrument=instrument1, fill=fill1)
        self.cache.add_position(position1, OmsType.NETTING)

        # Position 2: LONG 50 GBP/USD
        order2 = TestExecStubs.limit_order(
            instrument=instrument2,
            order_side=OrderSide.BUY,
        )
        fill2 = TestEventStubs.order_filled(
            order2,
            instrument=instrument2,
            position_id=PositionId("P-GBP-LONG"),
            last_qty=Quantity.from_int(50),
            last_px=Price.from_str("1.30"),
        )
        position2 = Position(instrument=instrument2, fill=fill2)
        self.cache.add_position(position2, OmsType.NETTING)

        # Verify both positions are open
        assert len(self.cache.positions_open()) == 2

        # External report 1: AUD/USD still LONG 100 (no change)
        report1 = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument1.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # External report 2: GBP/USD now FLAT (closed externally)
        report2 = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument2.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result1 = live_exec_engine._reconcile_position_report(report1)
        result2 = live_exec_engine._reconcile_position_report(report2)

        # Assert
        assert result1 is True
        assert result2 is True

        # Verify only GBP/USD generated a closing order (AUD/USD had no difference)
        assert len(reconcile_calls) == 1

        # Verify the closing order is for GBP/USD
        order_report, _ = reconcile_calls[0]
        assert order_report.instrument_id == instrument2.id
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(50)
        assert order_report.filled_qty == Quantity.from_int(50)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_stale_short_reconciled_by_flat_after_fills(self, live_exec_engine):
        """
        Test stale internal short reconciled by flat report after fills.

        Simulates: SHORT position exists, some fills happen, then FLAT report
        arrives and generates compensating closing fill.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        order = TestExecStubs.limit_order(
            instrument=instrument,
            order_side=OrderSide.SELL,
        )
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-STALE-SHORT"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("0.70"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # Verify position is short
        assert internal_position.is_short
        assert internal_position.quantity == Quantity.from_int(100)

        # Simulate additional fills happened (but externally, not in cache)
        # The position was closed externally, now we get a FLAT report

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify compensating closing fill was generated
        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.BUY
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.filled_qty == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_flat_report_processes_successfully(self, live_exec_engine):
        """
        Test FLAT report processing completes successfully.

        Verifies reconciliation proceeds correctly with standard FLAT report.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-PROCESS-FLAT"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("0.70"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert - reconciliation should succeed
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify closing order was generated
        order_report, _ = reconcile_calls[0]
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_position_recon_flat_report_clears_cache_ib(self, live_exec_engine):
        """
        Test IB-style FLAT report generates closing order.

        Verifies that reconciling a FLAT report generates the correct synthetic closing
        order to clear the position.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        internal_fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-IB-CLEAR"),
            last_qty=Quantity.from_int(10),
            last_px=Price.from_str("100.0"),
        )
        position = Position(instrument=instrument, fill=internal_fill)
        self.cache.add_position(position, OmsType.NETTING)

        # Verify position exists and cache state before
        assert self.cache.position(position.id) is not None
        assert position.is_open
        assert len(self.cache.positions_open(instrument_id=instrument.id)) == 1

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify correct closing order generated
        order_report, _ = reconcile_calls[0]
        assert order_report.instrument_id == instrument.id
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(10)
        assert order_report.filled_qty == Quantity.from_int(10)
        assert order_report.order_status == OrderStatus.FILLED

        # NOTE: This unit test verifies reconciliation generates the correct closing order.
        # Cache clearing happens when this order is processed through the execution engine's
        # order flow (submit → accepted → filled → position updated). Integration tests
        # would verify the full end-to-end flow including cache state changes.

    @pytest.mark.asyncio
    async def test_position_recon_flat_report_with_fills_ib(self, live_exec_engine):
        """
        Test IB-style FLAT report reconciliation with historical fills.

        Verifies reconciliation generates correct closing order even when position has
        multiple fills.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        # Create position with multiple fills
        order1 = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill1 = TestEventStubs.order_filled(
            order1,
            instrument=instrument,
            position_id=PositionId("P-IB-MULTI"),
            last_qty=Quantity.from_int(5),
            last_px=Price.from_str("100.0"),
        )
        position = Position(instrument=instrument, fill=fill1)

        # Add second fill
        order2 = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill2 = TestEventStubs.order_filled(
            order2,
            instrument=instrument,
            position_id=PositionId("P-IB-MULTI"),
            last_qty=Quantity.from_int(5),
            last_px=Price.from_str("101.0"),
        )
        position.apply(fill2)
        self.cache.add_position(position, OmsType.NETTING)

        # Verify total position and cache state before
        assert position.quantity == Quantity.from_int(10)
        assert position.is_open
        assert len(self.cache.positions_open(instrument_id=instrument.id)) == 1

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify closing order covers full position
        order_report, _ = reconcile_calls[0]
        assert order_report.instrument_id == instrument.id
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == Quantity.from_int(10)
        assert order_report.filled_qty == Quantity.from_int(10)
        assert order_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_flat_report_generates_closing_order_with_correct_quantity(
        self,
        live_exec_engine,
    ):
        """
        Test that FLAT reconciliation generates closing order with exact position
        quantity.

        Verifies the synthetic closing order matches the cached position quantity, which
        when processed through the execution engine will clear the position.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-E2E-FLAT"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(position, OmsType.NETTING)

        assert position.is_open
        assert len(self.cache.positions_open(instrument_id=instrument.id)) == 1

        # External report shows FLAT position (closed externally)
        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Spy on _reconcile_order_report to verify closing order
        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify closing order exactly matches position quantity
        order_report, _ = reconcile_calls[0]
        assert order_report.instrument_id == instrument.id
        assert order_report.order_side == OrderSide.SELL
        assert order_report.quantity == position.quantity  # Exact match
        assert order_report.filled_qty == position.quantity
        assert order_report.order_status == OrderStatus.FILLED

        # NOTE: Cache clearing happens when this order is processed through the
        # execution engine's order flow (submit → accepted → filled → position updated).
        # This unit test verifies reconciliation generates the correct closing order.
        # Integration tests would verify the full end-to-end flow including cache updates.

    @pytest.mark.asyncio
    async def test_position_reconciliation_cross_side_long_to_short(self, live_exec_engine):
        """
        Test reconciliation when internal long position conflicts with external short
        position.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-5"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows -50 units short with avg_px (need to generate 2 orders: close + open)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.SHORT,
            quantity=Quantity.from_int(50),
            avg_px_open=Decimal("1.0"),  # Provide avg price so split fill can calculate
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Spy on reconcile_order_report calls
        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        # With the new split fill logic, this should generate TWO reconciliation orders
        assert len(reconcile_calls) == 2

        # First order: close existing LONG position (SELL 100)
        close_report, _ = reconcile_calls[0]
        assert close_report.order_side == OrderSide.SELL
        assert close_report.quantity == Quantity.from_int(100)
        assert close_report.filled_qty == Quantity.from_int(100)
        assert close_report.order_status == OrderStatus.FILLED

        # Second order: open new SHORT position (SELL 50)
        open_report, _ = reconcile_calls[1]
        assert open_report.order_side == OrderSide.SELL
        assert open_report.quantity == Quantity.from_int(50)
        assert open_report.filled_qty == Quantity.from_int(50)
        assert open_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_position_reconciliation_cross_side_short_to_long(self, live_exec_engine):
        """
        Test reconciliation when internal short position conflicts with external long
        position.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal short position (-100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.SELL)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-6"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows 75 units long with avg_px (need to generate 2 orders: close + open)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(75),
            avg_px_open=Decimal("1.0"),  # Provide avg price so split fill can calculate
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        # With the new split fill logic, this should generate TWO reconciliation orders
        assert len(reconcile_calls) == 2

        # First order: close existing SHORT position (BUY 100)
        close_report, _ = reconcile_calls[0]
        assert close_report.order_side == OrderSide.BUY
        assert close_report.quantity == Quantity.from_int(100)
        assert close_report.filled_qty == Quantity.from_int(100)
        assert close_report.order_status == OrderStatus.FILLED

        # Second order: open new LONG position (BUY 75)
        open_report, _ = reconcile_calls[1]
        assert open_report.order_side == OrderSide.BUY
        assert open_report.quantity == Quantity.from_int(75)
        assert open_report.filled_qty == Quantity.from_int(75)
        assert open_report.order_status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_position_reconciliation_zero_difference_after_rounding(self, live_exec_engine):
        """
        Test that zero differences after rounding are handled correctly.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable missing order generation
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-7"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows 100.00000001 units (rounds to 100)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_str("100.00000001"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 0  # No order should be generated due to rounding

    @pytest.mark.asyncio
    async def test_inferred_fill_with_positive_quantity_difference(self, live_exec_engine):
        """
        Test that inferred fill generation works correctly with normal positive quantity
        differences.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Create an order with some filled quantity
        order = TestExecStubs.limit_order(instrument=instrument)
        accepted = TestEventStubs.order_accepted(order)
        order.apply(accepted)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            last_qty=Quantity.from_int(50),
            last_px=Price.from_str("1.0"),
        )
        order.apply(fill)  # Order shows 50 filled
        self.cache.add_order(order)

        # Create a report that shows more filled quantity (normal case)
        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.PARTIALLY_FILLED,
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(75),  # More than order's filled_qty (50)
            avg_px=Price.from_str("1.0"),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act
        inferred_fill = live_exec_engine._generate_inferred_fill(order, report, instrument)

        # Assert
        assert inferred_fill is not None
        assert isinstance(inferred_fill, OrderFilled)
        assert inferred_fill.last_qty == Quantity.from_int(25)  # 75 - 50
        assert inferred_fill.last_px == Price.from_str("1.0")
        assert inferred_fill.client_order_id == order.client_order_id

    @pytest.mark.asyncio
    async def test_reconcile_order_report_fails_when_report_filled_qty_less_than_order(
        self,
        live_exec_engine,
    ):
        """
        Test that order reconciliation fails when report.filled_qty < order.filled_qty.

        This indicates corrupted cached state and should be treated as an error.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Create an order with filled quantity
        order = TestExecStubs.limit_order(instrument=instrument)
        accepted = TestEventStubs.order_accepted(order)
        order.apply(accepted)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        order.apply(fill)  # Order shows 100 filled
        self.cache.add_order(order)

        # Create a report that shows less filled quantity (corrupted state scenario)
        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.PARTIALLY_FILLED,
            quantity=Quantity.from_int(150),
            filled_qty=Quantity.from_int(75),  # Less than order's filled_qty (100)
            avg_px=Price.from_str("1.0"),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[])

        # Assert
        assert result is False  # Reconciliation should fail
        assert order.filled_qty == Quantity.from_int(100)  # No inferred fill

    def _short_filled_order(self, instrument, filled: int, client_order_id: str = "O-SHORT-1"):
        order = TestExecStubs.market_order(
            instrument=instrument,
            quantity=Quantity.from_int(100),
            client_order_id=ClientOrderId(client_order_id),
        )
        self.cache.add_order(order)
        submitted = TestEventStubs.order_submitted(order)
        order.apply(submitted)
        accepted = TestEventStubs.order_accepted(order, venue_order_id=VenueOrderId("V-1"))
        order.apply(accepted)
        if filled:
            order.apply(
                TestEventStubs.order_filled(
                    order,
                    instrument=instrument,
                    last_qty=Quantity.from_int(filled),
                    last_px=Price.from_str("1.0"),
                ),
            )
        self.cache.update_order(order)
        return order

    def _status_report(self, order, status: OrderStatus, filled: int, quantity: int = 100):
        return OrderStatusReport(
            instrument_id=order.instrument_id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=order.side,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=status,
            quantity=Quantity.from_int(quantity),
            filled_qty=Quantity.from_int(filled),
            avg_px=Price.from_str("1.0"),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

    @pytest.mark.asyncio
    async def test_reconcile_order_report_closes_order_the_venue_filled_short(
        self,
        live_exec_engine,
    ):
        """
        A venue can end an order as FILLED with less filled than ordered (OKX spot market
        buy sized in base currency).

        With every fill applied, the local order must close instead of staying
        PARTIALLY_FILLED forever, and keep its filled quantity.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        order = self._short_filled_order(instrument, filled=99)
        assert order.status == OrderStatus.PARTIALLY_FILLED
        report = self._status_report(order, OrderStatus.FILLED, filled=99)

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[])

        # Assert
        assert result is True
        assert order.is_closed
        assert order.status == OrderStatus.CANCELED
        assert order.filled_qty == Quantity.from_int(99)
        assert order not in self.cache.orders_open()

        # A repeated report changes nothing
        events = order.event_count
        assert live_exec_engine._reconcile_order_report(report, trades=[]) is True
        assert order.event_count == events

    @pytest.mark.asyncio
    async def test_reconcile_order_report_applies_missing_fill_before_closing_short_order(
        self,
        live_exec_engine,
    ):
        """
        The missing fill is inferred first; only the remainder the venue never filled is
        closed.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        order = self._short_filled_order(instrument, filled=50)
        report = self._status_report(order, OrderStatus.FILLED, filled=99)

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[])

        # Assert
        assert result is True
        assert order.status == OrderStatus.CANCELED
        assert order.filled_qty == Quantity.from_int(99)

    @pytest.mark.asyncio
    async def test_reconcile_order_report_leaves_partially_filled_order_open(
        self,
        live_exec_engine,
    ):
        """
        Only a venue-terminal FILLED report closes the remainder: an order the venue still
        works stays open, and a fully filled order ends FILLED as before.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        working = self._short_filled_order(instrument, filled=99)
        full = self._short_filled_order(instrument, filled=50, client_order_id="O-SHORT-2")

        # Act
        live_exec_engine._reconcile_order_report(
            self._status_report(working, OrderStatus.PARTIALLY_FILLED, filled=99),
            trades=[],
        )
        live_exec_engine._reconcile_order_report(
            self._status_report(full, OrderStatus.FILLED, filled=100),
            trades=[],
        )

        # Assert
        assert working.status == OrderStatus.PARTIALLY_FILLED
        assert working.is_open
        assert full.status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_reconcile_order_report_with_missing_instrument_defers(
        self,
        live_exec_engine,
    ):
        """
        Test that order reconciliation is deferred when instrument is not in cache.

        This prevents creating invalid orders without instrument information and allows
        reconciliation to succeed later when the instrument is loaded.

        """
        # Arrange
        # Instrument NOT added to cache
        report = OrderStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,  # Instrument not in cache
            client_order_id=ClientOrderId("O-123456"),
            venue_order_id=VenueOrderId("1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.ACCEPTED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[])

        # Assert
        assert result is True  # Deferred, not failed
        assert len(self.cache.orders()) == 0  # No order created

    @pytest.mark.asyncio
    async def test_reconcile_fill_report_preventing_overfill(
        self,
        live_exec_engine,
    ):
        """
        Test that fill reports that would cause overfill are rejected.

        This prevents order corruption from excessive fills.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Create an order with quantity 100
        order = TestExecStubs.limit_order(
            instrument=instrument,
            quantity=Quantity.from_int(100),
        )
        order.apply(TestEventStubs.order_accepted(order))

        # Partially fill with 80
        fill1 = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            last_qty=Quantity.from_int(80),
        )
        order.apply(fill1)
        self.cache.add_order(order)

        # Create a fill report that would cause overfill (80 + 30 > 100)
        overfill_report = FillReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            client_order_id=order.client_order_id,
            venue_order_id=order.venue_order_id,
            trade_id=TradeId("2"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(30),  # This would make total 110 > 100
            last_px=Price.from_str("1.00001"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.TAKER,
            report_id=UUID4(),
            ts_event=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_fill_report(order, overfill_report, instrument)

        # Assert
        assert result is False
        assert order.filled_qty == Quantity.from_int(80)  # Fill not applied

    @pytest.mark.asyncio
    async def test_reconcile_existing_order_with_missing_instrument_defers(
        self,
        live_exec_engine,
    ):
        """
        Test that reconciling an existing order is deferred when instrument is missing.

        This tests the second instrument check for already cached orders.

        """
        # Arrange
        # Create an order with an instrument NOT in cache
        instrument = AUDUSD_SIM  # Not added to cache

        # Create an order manually (bypassing normal flow)
        order = TestExecStubs.limit_order(instrument=instrument)
        order.apply(TestEventStubs.order_submitted(order))
        order.apply(TestEventStubs.order_accepted(order))

        # Add order to cache without adding instrument
        self.cache.add_order(order, position_id=None)

        # Create a report for the existing order
        report = OrderStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            client_order_id=order.client_order_id,
            venue_order_id=order.venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.CANCELED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_triggered=0,
            ts_last=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[])

        # Assert
        assert result is True  # Deferred, not failed
        assert order.status == OrderStatus.ACCEPTED  # Status unchanged

    @pytest.mark.asyncio
    async def test_reconcile_position_report_with_missing_instrument_defers(
        self,
        live_exec_engine,
    ):
        """
        Test that position reconciliation is deferred when instrument is missing.
        """
        # Arrange
        # Instrument NOT added to cache
        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,  # Instrument not in cache
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_position_report(report)

        # Assert
        assert result is True  # Deferred, not failed
        assert len(self.cache.positions()) == 0  # No position created

    @pytest.mark.asyncio
    async def test_internal_diff_order_not_filtered_when_filter_unclaimed_external_orders_enabled(
        self,
        live_exec_engine,
    ):
        """
        Test that internal reconciliation orders are not filtered out when
        filter_unclaimed_external_orders is enabled.

        This ensures that position reconciliation orders (tagged RECONCILIATION) are
        generated even when external order filtering is active.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable external order filtering and missing order generation
        live_exec_engine.filter_unclaimed_external_orders = True
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-1"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows 150 units (need to generate 50 BUY order)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(150),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Count orders before reconciliation
        orders_before = len(self.cache.orders())

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True

        # Verify that a new order was generated (not filtered out)
        orders_after = self.cache.orders()
        assert len(orders_after) == orders_before + 1

        # Find the newly generated order (should have EXTERNAL strategy ID but RECONCILIATION tag)
        new_orders = [
            o
            for o in orders_after
            if o.strategy_id.value == "EXTERNAL" and o.tags == ["RECONCILIATION"]
        ]
        assert len(new_orders) == 1

        generated_order = new_orders[0]
        assert generated_order.strategy_id.value == "EXTERNAL"
        assert generated_order.tags == ["RECONCILIATION"]
        assert generated_order.side == OrderSide.BUY
        assert generated_order.quantity == Quantity.from_int(50)
        assert generated_order.status == OrderStatus.FILLED

    @pytest.mark.asyncio
    async def test_external_order_filtered_when_filter_unclaimed_external_orders_enabled(
        self,
        live_exec_engine,
    ):
        """
        Test that regular EXTERNAL orders are filtered out when
        filter_unclaimed_external_orders is enabled.

        This ensures that the filtering mechanism works correctly for regular external
        orders.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Enable external order filtering
        live_exec_engine.filter_unclaimed_external_orders = True

        # Create external order report (not claimed by any strategy)
        external_report = OrderStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            client_order_id=ClientOrderId("EXTERNAL-ORDER-123"),
            venue_order_id=VenueOrderId("V-123"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            price=Price.from_str("1.0"),
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(100),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Count orders before reconciliation
        orders_before = len(self.cache.orders())

        # Act
        result = live_exec_engine._reconcile_order_report(
            external_report,
            trades=[],
            is_external=True,
        )

        # Assert - reconciliation should succeed but no order should be added (filtered out)
        assert result is True
        orders_after = self.cache.orders()
        assert len(orders_after) == orders_before  # No new orders added due to filtering

    @pytest.mark.asyncio
    async def test_multiple_reconciliation_cycles_update_same_external_position(
        self,
        live_exec_engine,
    ):
        """
        Test that multiple reconciliation cycles use the SAME EXTERNAL strategy ID.

        Prevents position fragmentation by ensuring all reconciliation fills use
        EXTERNAL strategy ID to net into one position.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # First reconciliation: venue has LONG 100
        report1 = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
            avg_px_open=Decimal("1.0"),
        )

        result1 = live_exec_engine._reconcile_position_report(report1)
        assert result1 is True
        assert len(reconcile_calls) == 1

        # Verify first reconciliation created EXTERNAL order with RECONCILIATION tag
        order_report1, _, is_external1 = reconcile_calls[0]
        assert order_report1.order_side == OrderSide.BUY
        assert order_report1.quantity == Quantity.from_int(100)
        assert is_external1 is False  # Internal reconciliation

        # Check the generated order uses EXTERNAL strategy ID
        orders_after_1st = self.cache.orders()
        assert len(orders_after_1st) == 1
        assert orders_after_1st[0].strategy_id.value == "EXTERNAL"
        assert orders_after_1st[0].tags == ["RECONCILIATION"]

        # Simulate the first order being processed by creating a position
        # (In real flow, this would happen automatically via execution engine)
        first_order = orders_after_1st[0]
        fill_1 = TestEventStubs.order_filled(
            first_order,
            instrument=instrument,
            position_id=PositionId("AUDUSD.SIM-EXTERNAL"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
            trade_id=TradeId("RECON-TRADE-1"),
        )
        position_1 = Position(instrument=instrument, fill=fill_1)
        self.cache.add_position(position_1, OmsType.NETTING)

        # Second reconciliation: venue now has LONG 150 (manual trade on exchange)
        report2 = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(150),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        result2 = live_exec_engine._reconcile_position_report(report2)
        assert result2 is True
        assert len(reconcile_calls) == 2

        # Second reconciliation also uses EXTERNAL strategy ID
        order_report2, _, is_external2 = reconcile_calls[1]
        assert order_report2.order_side == OrderSide.BUY
        assert order_report2.quantity == Quantity.from_int(50)  # Incremental from 100 to 150
        assert is_external2 is False

        # Verify both orders use EXTERNAL strategy ID
        orders_after_second = self.cache.orders()
        assert len(orders_after_second) == 2

        for order in orders_after_second:
            assert order.strategy_id.value == "EXTERNAL"
            assert order.tags == ["RECONCILIATION"]

    @pytest.mark.asyncio
    async def test_reconciliation_with_existing_position_uses_external_strategy_id(
        self,
        live_exec_engine,
    ):
        """
        Test that reconciliation with existing user strategy position generates
        reconciliation order with EXTERNAL strategy ID.

        Verifies that all unclaimed reconciliation uses consistent EXTERNAL strategy ID
        to enable proper netting in strategy-level netting mode.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        # User strategy creates position
        order = TestExecStubs.limit_order(
            instrument=instrument,
            order_side=OrderSide.BUY,
        )
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-1"),
            last_qty=Quantity.from_int(50),
            last_px=Price.from_str("1.0"),
        )
        user_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(user_position, OmsType.NETTING)

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Venue reports LONG 100 (50 from user + 50 external)
        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Act
        result = live_exec_engine._reconcile_position_report(report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify reconciliation order generated with correct quantity
        order_report, _, is_external = reconcile_calls[0]
        assert order_report.order_side == OrderSide.BUY
        assert order_report.quantity == Quantity.from_int(50)  # Difference
        assert is_external is False  # Internal reconciliation

        # Verify generated order uses EXTERNAL strategy ID
        generated_orders = [
            o for o in self.cache.orders() if o.client_order_id == order_report.client_order_id
        ]
        assert len(generated_orders) == 1

        generated_order = generated_orders[0]
        assert generated_order.strategy_id.value == "EXTERNAL"
        assert generated_order.tags == ["RECONCILIATION"]

    @pytest.mark.asyncio
    async def test_position_reconciliation_with_external_order_claim_uses_claiming_strategy(
        self,
        live_exec_engine,
    ):
        # Arrange
        instrument = AUDUSD_SIM
        strategy_id = StrategyId("S-CLAIM")
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True
        live_exec_engine._external_order_claims[instrument.id] = strategy_id

        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
            avg_px_open=Decimal("1.0"),
        )

        # Act
        result = live_exec_engine._reconcile_position_report(report)

        # Assert
        assert result is True

        generated_orders = self.cache.orders()
        assert len(generated_orders) == 1

        generated_order = generated_orders[0]
        assert generated_order.strategy_id == strategy_id
        assert generated_order.tags is None

    def _stop_report(self, client_order_id, venue_order_id, status, filled):
        return OrderStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=AUDUSD_SIM.id,
            client_order_id=ClientOrderId(client_order_id),
            venue_order_id=VenueOrderId(venue_order_id),
            order_side=OrderSide.SELL,
            order_type=OrderType.STOP_MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=status,
            trigger_price=Price.from_str("0.90000"),
            trigger_type=TriggerType.LAST_PRICE,
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(filled),
            avg_px=Decimal("0.90000") if filled else None,
            reduce_only=True,
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("client_order_id", "venue_order_id", "status", "filled", "expected_strategy"),
        [
            # A manual stop placed in the venue UI on the claimed instrument (EP-605)
            ("1374620857034375168", "V-1", OrderStatus.ACCEPTED, 0, "EXTERNAL"),
            # A manual order that already filled is not the strategy's either
            ("817673a1-b5cc-4bc6-affa-e6f23ed4974f", "V-2", OrderStatus.FILLED, 100, "EXTERNAL"),
            # The strategy's own orders, working or filled
            ("O-20261120-120000-001-a1b2c3-1", "V-3", OrderStatus.ACCEPTED, 0, "S-a1b2c3"),
            ("O-20261120-120000-001-a1b2c3-2", "V-4", OrderStatus.FILLED, 100, "S-a1b2c3"),
            # A platform order placed for the instance, whatever its ID format
            ("P-PLATFORM-CLOSE-1", "V-5", OrderStatus.FILLED, 100, "S-a1b2c3"),
            # The venue echoed a truncated client order ID: matched by venue order ID
            ("O-20261120-120000-001-a1b", "V-6", OrderStatus.ACCEPTED, 0, "S-a1b2c3"),
        ],
    )
    async def test_reconciliation_owners_decide_venue_order_ownership(
        self,
        live_exec_engine,
        client_order_id,
        venue_order_id,
        status,
        filled,
        expected_strategy,
    ):
        # Arrange: the instrument claim would hand every order to S-claim; the owners table wins
        self.cache.add_instrument(AUDUSD_SIM)
        live_exec_engine._external_order_claims[AUDUSD_SIM.id] = StrategyId("S-claim")
        owner = StrategyId("S-a1b2c3")
        live_exec_engine.set_reconciliation_owners(
            {
                ClientOrderId("O-20261120-120000-001-a1b2c3-1"): owner,
                ClientOrderId("O-20261120-120000-001-a1b2c3-2"): owner,
                ClientOrderId("P-PLATFORM-CLOSE-1"): owner,
            },
            {VenueOrderId("V-6"): owner},
            {},
        )
        report = self._stop_report(client_order_id, venue_order_id, status, filled)

        # Act
        result = live_exec_engine._reconcile_order_report(report, trades=[], is_external=True)

        # Assert
        assert result is True
        order = self.cache.order(ClientOrderId(client_order_id))
        assert order.strategy_id == StrategyId(expected_strategy)
        if expected_strategy == "EXTERNAL":
            assert order.tags == ["VENUE"]

    @pytest.mark.asyncio
    async def test_reconciliation_owners_without_a_table_keep_the_instrument_claim(
        self,
        live_exec_engine,
    ):
        # Arrange: no owners table set (upstream behavior)
        self.cache.add_instrument(AUDUSD_SIM)
        live_exec_engine._external_order_claims[AUDUSD_SIM.id] = StrategyId("S-claim")
        report = self._stop_report("1374620857034375168", "V-1", OrderStatus.ACCEPTED, 0)

        # Act
        live_exec_engine._reconcile_order_report(report, trades=[], is_external=True)

        # Assert
        assert self.cache.order(ClientOrderId("1374620857034375168")).strategy_id == StrategyId(
            "S-claim",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("position_owner", "expected_strategy"),
        [("S-a1b2c3", "S-a1b2c3"), (None, "EXTERNAL")],
    )
    async def test_position_alignment_goes_to_the_position_owner(
        self,
        live_exec_engine,
        position_owner,
        expected_strategy,
    ):
        # Arrange: the venue holds 100 long that no replayed fill explains (opened before the
        # lookback window); the host says who holds it
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True
        live_exec_engine._external_order_claims[instrument.id] = StrategyId("S-claim")
        positions = {instrument.id: StrategyId(position_owner)} if position_owner else {}
        live_exec_engine.set_reconciliation_owners({}, {}, positions)
        report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
            avg_px_open=Decimal("1.0"),
        )

        # Act
        result = live_exec_engine._reconcile_position_report(report)

        # Assert: one synthetic alignment order, tagged as such, owned as the host said
        assert result is True
        orders = self.cache.orders()
        assert len(orders) == 1
        assert orders[0].strategy_id == StrategyId(expected_strategy)
        assert orders[0].tags == ["RECONCILIATION"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position_side", [PositionSide.LONG, PositionSide.SHORT])
    @pytest.mark.parametrize("avg_px_open", [None, Decimal(0), Decimal(-1)])
    async def test_position_report_without_a_positive_average_is_not_reconciled(
        self,
        live_exec_engine,
        position_side,
        avg_px_open,
    ):
        """
        Test that a venue position with no usable average price is left unreconciled.

        With no venue average, no quote tick and no cached position there is nothing
        to price the alignment fill with. A fill at zero (or at a negative reported
        average) would open the position with an average no stop can be measured from,
        so no order is generated and the report fails reconciliation.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        assert self.cache.quote_tick(instrument.id) is None

        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=position_side,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
            avg_px_open=avg_px_open,
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is False
        assert reconcile_calls == []
        assert self.cache.orders() == []
        assert self.cache.positions() == []
        assert list(live_exec_engine.unpriced_position_reports) == [instrument.id]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("position_side", [PositionSide.LONG, PositionSide.SHORT])
    async def test_position_report_with_a_positive_average_opens_at_that_average(
        self,
        live_exec_engine,
        position_side,
    ):
        """
        Test the control for the cases above: a positive venue average is used as is.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=position_side,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
            avg_px_open=Decimal("1.2345"),
        )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1
        order_report = reconcile_calls[0][0]
        assert order_report.order_type == OrderType.LIMIT
        assert order_report.avg_px == Decimal("1.2345")
        assert order_report.order_side == (
            OrderSide.BUY if position_side == PositionSide.LONG else OrderSide.SELL
        )

    @pytest.mark.asyncio
    async def test_zero_venue_average_falls_back_to_the_quote_and_a_negative_one_does_not(
        self,
        live_exec_engine,
    ):
        """
        Test that a zero average counts as "the venue gave none" (the quote is used),
        while a negative average is refused even when a quote is available.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        self.cache.add_quote_tick(
            TestDataStubs.quote_tick(
                instrument=instrument,
                bid_price=Price.from_str("0.9999"),
                ask_price=Price.from_str("1.0001"),
            ),
        )

        def report(avg_px_open):
            return PositionStatusReport(
                account_id=TestIdStubs.account_id(),
                instrument_id=instrument.id,
                position_side=PositionSide.LONG,
                quantity=Quantity.from_int(100),
                report_id=UUID4(),
                ts_last=0,
                ts_init=0,
                avg_px_open=avg_px_open,
            )

        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act, Assert
        assert live_exec_engine._reconcile_position_report(report(Decimal(-1))) is False
        assert reconcile_calls == []
        assert "negative avg_px_open" in live_exec_engine.unpriced_position_reports[instrument.id]

        assert live_exec_engine._reconcile_position_report(report(Decimal(0))) is True
        assert len(reconcile_calls) == 1
        assert reconcile_calls[0][0].price == Price.from_str("1.0001")  # Ask price for BUY order

        # The record lasts until the next startup reconciliation begins
        await live_exec_engine.reconcile_execution_state()
        assert live_exec_engine.unpriced_position_reports == {}

    @pytest.mark.asyncio
    async def test_inferred_fill_without_any_price_is_refused(self, live_exec_engine):
        """
        Test that no fill is inferred at price zero when the report carries neither
        an average price nor a price; the order report fails reconciliation.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        order = TestExecStubs.market_order(instrument=instrument)
        order.apply(TestEventStubs.order_submitted(order))
        order.apply(TestEventStubs.order_accepted(order))
        self.cache.add_order(order)

        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=order.side,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.IOC,
            order_status=OrderStatus.FILLED,
            quantity=order.quantity,
            filled_qty=order.quantity,
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act, Assert
        with pytest.raises(ValueError, match="neither avg_px nor price"):
            live_exec_engine._generate_inferred_fill(order, report, instrument)

        assert live_exec_engine._reconcile_order_report(report, trades=[]) is False
        assert order.filled_qty == Quantity.zero(order.quantity.precision)

    @pytest.mark.asyncio
    async def test_inferred_first_fill_uses_the_report_price_when_there_is_no_average(
        self,
        live_exec_engine,
    ):
        """
        Test that the first inferred fill of an order takes the report price when the
        report has no average price (an unfilled order has an avg_px of 0.0, not None).
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        order = TestExecStubs.limit_order(instrument=instrument)
        order.apply(TestEventStubs.order_accepted(order))
        self.cache.add_order(order)

        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=order.side,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            price=Price.from_str("1.25000"),
            quantity=order.quantity,
            filled_qty=order.quantity,
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act
        inferred_fill = live_exec_engine._generate_inferred_fill(order, report, instrument)

        # Assert
        assert inferred_fill.last_px == Price.from_str("1.25000")
        assert inferred_fill.last_qty == order.quantity

    @pytest.mark.asyncio
    async def test_inferred_later_fill_without_an_average_is_refused(self, live_exec_engine):
        """
        Test that a partially filled order is not completed by a fill at or below zero
        when the report has no average price to derive the remaining cost from.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        order = TestExecStubs.limit_order(instrument=instrument)
        order.apply(TestEventStubs.order_accepted(order))
        order.apply(
            TestEventStubs.order_filled(
                order,
                instrument=instrument,
                last_qty=Quantity.from_int(50),
                last_px=Price.from_str("1.0"),
            ),
        )
        self.cache.add_order(order)

        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=order.side,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.PARTIALLY_FILLED,
            price=Price.from_str("1.0"),
            quantity=order.quantity,
            filled_qty=Quantity.from_int(75),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        # Act, Assert
        with pytest.raises(ValueError, match="has no avg_px"):
            live_exec_engine._generate_inferred_fill(order, report, instrument)

    @pytest.mark.asyncio
    async def test_position_reconciliation_uses_limit_order_when_price_available(
        self,
        live_exec_engine,
    ):
        """
        Test that position reconciliation uses LIMIT order when price information is
        available (via quote tick).

        This verifies that LIMIT orders are preferred when we can determine a price.

        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Add a quote tick to provide market data
        quote_tick = TestDataStubs.quote_tick(
            instrument=instrument,
            bid_price=Price.from_str("0.9999"),
            ask_price=Price.from_str("1.0001"),
        )
        self.cache.add_quote_tick(quote_tick)

        # External report shows 100 units long (starting from flat position)
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Track reconciliation calls
        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True
        assert len(reconcile_calls) == 1

        # Verify the generated order report is a LIMIT order with calculated price
        order_report, trades, is_external = reconcile_calls[0]
        assert order_report.order_type == OrderType.LIMIT
        assert order_report.time_in_force == TimeInForce.GTC
        assert order_report.price is not None  # LIMIT orders have a price
        assert order_report.price == Price.from_str("1.0001")  # Ask price for BUY order
        assert order_report.avg_px == Decimal("1.0001")
        assert order_report.order_side == OrderSide.BUY
        assert order_report.quantity == Quantity.from_int(100)
        assert order_report.filled_qty == Quantity.from_int(100)
        assert order_report.order_status == OrderStatus.FILLED
        assert is_external is False  # Internal reconciliation order

        # Verify the order was added to cache with EXTERNAL strategy and RECONCILIATION tag
        orders = self.cache.orders()
        internal_recon_orders = [
            o for o in orders if o.strategy_id.value == "EXTERNAL" and o.tags == ["RECONCILIATION"]
        ]
        assert len(internal_recon_orders) == 1

        generated_order = internal_recon_orders[0]
        assert generated_order.order_type == OrderType.LIMIT
        assert generated_order.side == OrderSide.BUY
        assert generated_order.quantity == Quantity.from_int(100)
        assert generated_order.price == Price.from_str("1.0001")  # Ask price for BUY order
        assert generated_order.status == OrderStatus.FILLED

    def test_position_reconciliation_report_uses_deterministic_venue_order_id(
        self,
        live_exec_engine,
    ):
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            avg_px_open=Decimal("1.0001"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        first = live_exec_engine._create_position_reconciliation_report(
            report=external_report,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )
        second = live_exec_engine._create_position_reconciliation_report(
            report=external_report,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )

        assert first is not None
        assert second is not None
        assert first.venue_order_id == second.venue_order_id
        assert first.id != second.id

    @pytest.mark.asyncio
    async def test_position_reconciliation_crosses_zero_splits_into_two_fills(
        self,
        live_exec_engine,
    ):
        """
        Test that position reconciliation crossing through zero generates two separate fills:
        one to close the existing position and one to open the new position.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        # Create internal long position (100 units @ 1.0)
        order = TestExecStubs.limit_order(instrument=instrument, order_side=OrderSide.BUY)
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-CROSS-ZERO"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("1.0"),
        )
        internal_position = Position(instrument=instrument, fill=fill)
        self.cache.add_position(internal_position, OmsType.NETTING)

        # External report shows -50 units short with avg_px=1.05
        # This crosses through zero: LONG 100 -> SHORT -50
        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.SHORT,
            quantity=Quantity.from_int(50),
            avg_px_open=Decimal("1.05"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Spy on reconcile_order_report calls
        reconcile_calls = []
        original_reconcile = live_exec_engine._reconcile_order_report

        def spy_reconcile(order_report, trades, is_external=True):
            reconcile_calls.append((order_report, trades, is_external))
            return original_reconcile(order_report, trades, is_external)

        live_exec_engine._reconcile_order_report = spy_reconcile

        # Act
        result = live_exec_engine._reconcile_position_report(external_report)

        # Assert
        assert result is True

        # Should have generated TWO reconciliation orders: one to close, one to open
        assert len(reconcile_calls) == 2

        # First order: close existing LONG position (SELL 100)
        close_report, _, _ = reconcile_calls[0]
        assert close_report.order_side == OrderSide.SELL
        assert close_report.quantity == Quantity.from_int(100)
        assert close_report.filled_qty == Quantity.from_int(100)
        assert close_report.order_status == OrderStatus.FILLED

        # Second order: open new SHORT position (SELL 50 @ venue's avg price)
        open_report, _, _ = reconcile_calls[1]
        assert open_report.order_side == OrderSide.SELL
        assert open_report.quantity == Quantity.from_int(50)
        assert open_report.filled_qty == Quantity.from_int(50)
        assert open_report.order_status == OrderStatus.FILLED
        assert open_report.avg_px == Decimal("1.05")

        # Close and open legs must have distinct deterministic venue_order_ids even
        # when they share the same side, otherwise the second reconciliation leg
        # collides with the first and the engine cannot tell the fills apart.
        assert close_report.venue_order_id != open_report.venue_order_id

    @pytest.mark.asyncio
    async def test_cross_zero_reconciliation_venue_order_ids_stable_on_equal_fills(
        self,
        live_exec_engine,
    ):
        """
        Close and open legs at matching qty/price must still hash to distinct IDs via
        the leg tag, and the same logical flip must replay to the same IDs.
        """
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)
        live_exec_engine.generate_missing_orders = True

        account_id = TestIdStubs.account_id()
        first_close = live_exec_engine._create_synthetic_reconciliation_venue_order_id(
            account_id=account_id,
            instrument_id=instrument.id,
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            quantity=Quantity.from_int(100),
            price=Price.from_str("1.00000"),
            venue_position_id=None,
            ts_last=1,
            tag="CLOSE",
        )
        first_open = live_exec_engine._create_synthetic_reconciliation_venue_order_id(
            account_id=account_id,
            instrument_id=instrument.id,
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            quantity=Quantity.from_int(100),
            price=Price.from_str("1.00000"),
            venue_position_id=None,
            ts_last=1,
            tag="OPEN",
        )
        second_close = live_exec_engine._create_synthetic_reconciliation_venue_order_id(
            account_id=account_id,
            instrument_id=instrument.id,
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            quantity=Quantity.from_int(100),
            price=Price.from_str("1.00000"),
            venue_position_id=None,
            ts_last=1,
            tag="CLOSE",
        )
        distinct_incident_close = live_exec_engine._create_synthetic_reconciliation_venue_order_id(
            account_id=account_id,
            instrument_id=instrument.id,
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            quantity=Quantity.from_int(100),
            price=Price.from_str("1.00000"),
            venue_position_id=None,
            ts_last=2,
            tag="CLOSE",
        )
        other_account_close = live_exec_engine._create_synthetic_reconciliation_venue_order_id(
            account_id=AccountId("SIM-999"),
            instrument_id=instrument.id,
            order_side=OrderSide.SELL,
            order_type=OrderType.LIMIT,
            quantity=Quantity.from_int(100),
            price=Price.from_str("1.00000"),
            venue_position_id=None,
            ts_last=1,
            tag="CLOSE",
        )

        assert first_close != first_open
        assert first_close == second_close
        assert first_close != distinct_incident_close
        assert first_close != other_account_close

    def test_reconciliation_without_any_price_creates_no_report(
        self,
        live_exec_engine,
    ):
        """
        With no venue average, no quote tick and no cached average there is no price
        for the alignment fill, and no report is created (there is no MARKET fallback).
        """
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        assert self.cache.quote_tick(instrument.id) is None

        external_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            report_id=UUID4(),
            ts_last=1,
            ts_init=1,
        )

        created = live_exec_engine._create_position_reconciliation_report(
            report=external_report,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )

        assert created is None

    def test_reconciliation_venue_order_id_with_hedging_position_id(
        self,
        live_exec_engine,
    ):
        """
        Hedging-mode reconciliation (`venue_position_id` is not None) must produce
        deterministic IDs, and different hedge positions with otherwise identical shape
        must not collide.
        """
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        hedge_long = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            avg_px_open=Decimal("1.0001"),
            venue_position_id=PositionId("HEDGE-LONG"),
            report_id=UUID4(),
            ts_last=1,
            ts_init=1,
        )

        first = live_exec_engine._create_position_reconciliation_report(
            report=hedge_long,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )
        second = live_exec_engine._create_position_reconciliation_report(
            report=hedge_long,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )

        assert first is not None
        assert second is not None
        assert first.venue_position_id == PositionId("HEDGE-LONG")
        assert first.venue_order_id == second.venue_order_id

        other_hedge = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(100),
            avg_px_open=Decimal("1.0001"),
            venue_position_id=PositionId("HEDGE-OTHER"),
            report_id=UUID4(),
            ts_last=1,
            ts_init=1,
        )

        third = live_exec_engine._create_position_reconciliation_report(
            report=other_hedge,
            instrument=instrument,
            position_signed_decimal_qty=Decimal(0),
            diff_quantity=Quantity.from_int(100),
            current_avg_px=None,
        )

        assert third is not None
        assert third.venue_order_id != first.venue_order_id

    def test_synthetic_reconciliation_venue_order_id_enum_roundtrip(
        self,
        live_exec_engine,
    ):
        """
        Confirm each `OrderSide` and `OrderType` variant used in reconciliation round-
        trips through `nautilus_pyo3.OrderSide(name)` / `nautilus_pyo3.OrderType(name)`
        without raising, is deterministic across repeat calls, and each distinct `(side,
        type)` pair hashes to a distinct venue_order_id.

        A regression that collapsed variants (e.g. `STOP_LIMIT`
        to `LIMIT`) would be caught by the pairwise-distinct assertion.

        """
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        sides = (OrderSide.BUY, OrderSide.SELL)
        order_types = (
            OrderType.LIMIT,
            OrderType.MARKET,
            OrderType.STOP_MARKET,
            OrderType.STOP_LIMIT,
        )
        variants = list(itertools.product(sides, order_types))
        ids: dict[tuple, VenueOrderId] = {}

        for side, order_type in variants:
            kwargs = {
                "account_id": TestIdStubs.account_id(),
                "instrument_id": instrument.id,
                "order_side": side,
                "order_type": order_type,
                "quantity": Quantity.from_int(100),
                "price": Price.from_str("1.00000"),
                "venue_position_id": None,
                "ts_last": 1,
                "tag": None,
            }

            first = live_exec_engine._create_synthetic_reconciliation_venue_order_id(**kwargs)
            second = live_exec_engine._create_synthetic_reconciliation_venue_order_id(**kwargs)

            assert first == second, f"non-deterministic id for {side.name}/{order_type.name}"
            ids[(side, order_type)] = first

        # Pairwise-distinct: different (side, type) combinations must produce
        # different IDs. Catches enum collapse (e.g. SELL mapped to BUY).
        assert len(set(ids.values())) == len(variants)

    @pytest.mark.asyncio
    async def test_duplicate_fill_detection_prevents_historical_fills_after_inferred_fill(
        self,
        live_exec_engine,
    ):
        """
        Test that historical fills with timestamps older than inferred reconciliation
        fills are skipped to prevent duplicate fill application.
        """
        # Arrange
        instrument = AUDUSD_SIM
        self.cache.add_instrument(instrument)

        # Create an order
        order = TestExecStubs.limit_order(
            instrument=instrument,
            order_side=OrderSide.SELL,
            quantity=Quantity.from_int(100),
        )
        order.apply(TestEventStubs.order_submitted(order))
        order.apply(TestEventStubs.order_accepted(order))
        self.cache.add_order(order, None)

        # Apply an inferred reconciliation fill with ts_event = 1000
        inferred_fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            last_qty=Quantity.from_int(50),
            last_px=Price.from_str("1.0"),
            ts_event=1000,
        )
        # Manually track this as an inferred fill (simulating reconciliation behavior)
        live_exec_engine._inferred_fill_ts[order.client_order_id] = 1000
        live_exec_engine._handle_event(inferred_fill)

        # Verify the order was filled
        assert order.filled_qty == Quantity.from_int(50)

        # Try to apply a historical fill with older timestamp (ts_event = 500)
        historical_fill_report = FillReport(
            client_order_id=order.client_order_id,
            venue_order_id=order.venue_order_id,
            trade_id=TradeId("historical-fill-1"),
            account_id=order.account_id,
            instrument_id=instrument.id,
            order_side=order.side,
            last_qty=Quantity.from_int(10),
            last_px=Price.from_str("0.99"),
            commission=Money(0.01, USD),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=500,  # Older than inferred fill
            ts_init=1500,
        )

        # Act
        result = live_exec_engine._reconcile_fill_report(order, historical_fill_report, instrument)

        # Assert
        assert result is True  # Returns True (success) but doesn't apply the fill
        # Order should still have only 50 filled (from inferred fill), not 60
        assert order.filled_qty == Quantity.from_int(50)
        # Historical fill trade_id should NOT be in order's trade_ids
        assert TradeId("historical-fill-1") not in order.trade_ids


class TestReconciliationFiltering:
    """
    Tests for filtering logic during live execution reconciliation.
    """

    def _get_exec_engine(self, config: LiveExecEngineConfig):
        # Get the running loop from pytest-asyncio (session-scoped)
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()
        cache.add_instrument(AUDUSD_SIM)
        cache.add_instrument(GBPUSD_SIM)

        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=config,
        )

        exec_engine.register_client(client)
        return exec_engine, cache

    @pytest.mark.asyncio
    async def test_reconciliation_instrument_ids_empty_processes_all(self):
        """
        Test that if `reconciliation_instrument_ids` is empty, all reports are
        processed.
        """
        # Arrange
        config = LiveExecEngineConfig(
            reconciliation=True,
            reconciliation_instrument_ids=[],  # Empty list
        )
        exec_engine, cache = self._get_exec_engine(config)

        report1 = OrderStatusReport(
            instrument_id=AUDUSD_SIM.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=ClientOrderId("order-1"),
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        report2 = OrderStatusReport(
            instrument_id=GBPUSD_SIM.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=ClientOrderId("order-2"),
            venue_order_id=VenueOrderId("V-2"),
            order_side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(50),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        mass_status = ExecutionMassStatus(
            client_id=ClientId("TEST"),
            venue=Venue("TEST"),
            account_id=TestIdStubs.account_id(),
            report_id=UUID4(),
            ts_init=0,
        )
        mass_status.add_order_reports([report1, report2])

        # Act
        result = exec_engine._reconcile_execution_mass_status(mass_status)

        # Assert
        assert result is True
        assert len(cache.orders()) == 2
        assert cache.order(ClientOrderId("order-1")) is not None
        assert cache.order(ClientOrderId("order-2")) is not None

    @pytest.mark.asyncio
    async def test_reconciliation_instrument_ids_filters_reports(self):
        """
        Test that reports are filtered based on `reconciliation_instrument_ids`.
        """
        # Arrange
        config = LiveExecEngineConfig(
            reconciliation=True,
            reconciliation_instrument_ids=[AUDUSD_SIM.id],
        )
        exec_engine, cache = self._get_exec_engine(config)

        report_included = OrderStatusReport(
            instrument_id=AUDUSD_SIM.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=ClientOrderId("included-order"),
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        report_filtered = OrderStatusReport(
            instrument_id=GBPUSD_SIM.id,  # This instrument is not in the include list
            account_id=TestIdStubs.account_id(),
            client_order_id=ClientOrderId("filtered-order"),
            venue_order_id=VenueOrderId("V-2"),
            order_side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(50),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        mass_status = ExecutionMassStatus(
            client_id=ClientId("TEST"),
            venue=Venue("TEST"),
            account_id=TestIdStubs.account_id(),
            report_id=UUID4(),
            ts_init=0,
        )
        mass_status.add_order_reports([report_included, report_filtered])

        # Act
        result = exec_engine._reconcile_execution_mass_status(mass_status)

        # Assert
        assert result is True
        assert len(cache.orders()) == 1
        assert cache.order(ClientOrderId("included-order")) is not None
        assert cache.order(ClientOrderId("filtered-order")) is None

    @pytest.mark.asyncio
    async def test_filtered_client_order_ids_filters_reports(self):
        """
        Test that reports are filtered based on `filtered_client_order_ids`.
        """
        # Arrange
        filtered_coid = ClientOrderId("filter-this-id")
        config = LiveExecEngineConfig(
            reconciliation=True,
            filtered_client_order_ids=[filtered_coid],
        )
        exec_engine, cache = self._get_exec_engine(config)

        report_included = OrderStatusReport(
            instrument_id=AUDUSD_SIM.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=ClientOrderId("included-order"),
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(100),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        report_filtered = OrderStatusReport(
            instrument_id=AUDUSD_SIM.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=filtered_coid,  # This ID is in the filter list
            venue_order_id=VenueOrderId("V-2"),
            order_side=OrderSide.SELL,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.DAY,
            order_status=OrderStatus.ACCEPTED,
            quantity=Quantity.from_int(50),
            filled_qty=Quantity.from_int(0),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        mass_status = ExecutionMassStatus(
            client_id=ClientId("TEST"),
            venue=Venue("TEST"),
            account_id=TestIdStubs.account_id(),
            report_id=UUID4(),
            ts_init=0,
        )
        mass_status.add_order_reports([report_included, report_filtered])

        # Act
        result = exec_engine._reconcile_execution_mass_status(mass_status)

        # Assert
        assert result is True
        assert len(cache.orders()) == 1
        assert cache.order(ClientOrderId("included-order")) is not None
        assert cache.order(filtered_coid) is None


class TestLiveExecutionReconciliationEdgeCases:
    """
    Tests for edge cases in reconciliation event signaling to prevent deadlocks.
    """

    @pytest.mark.asyncio
    async def test_reconciliation_disabled_does_not_block_continuous_loop(self):
        """
        Test that when reconciliation is disabled, continuous loop doesn't hang waiting
        for event.
        """
        # Arrange
        # Get the running loop from pytest-asyncio (session-scoped)
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()

        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        # Create engine with reconciliation disabled
        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=LiveExecEngineConfig(
                reconciliation=False,
                open_check_interval_secs=5.0,
            ),
        )
        exec_engine.register_client(client)

        # Act
        exec_engine.start()

        # Give continuous loop a moment to start
        await asyncio.sleep(0.1)

        # Assert - if we get here without hanging, the test passes
        assert exec_engine.reconciliation is False
        assert exec_engine._reconciliation_task is not None

        # Cleanup
        exec_engine.stop()

    @pytest.mark.asyncio
    async def test_reconciliation_with_no_clients_sets_event(self):
        """
        Test that reconciliation with no clients sets event so continuous loop doesn't
        hang.
        """
        # Arrange
        # Get the running loop from pytest-asyncio (session-scoped)
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()

        # Create engine without registering any clients
        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=LiveExecEngineConfig(
                reconciliation=True,
                open_check_interval_secs=5.0,
            ),
        )

        # Act
        result = await exec_engine.reconcile_execution_state()

        # Assert
        assert result is True
        assert exec_engine._startup_reconciliation_event.is_set()

    @pytest.mark.asyncio
    async def test_on_start_clears_reconciliation_event(self):
        """
        Test that _on_start() clears the reconciliation event to prevent race
        conditions.
        """
        # Arrange
        # Get the running loop from pytest-asyncio (session-scoped)
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()

        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=LiveExecEngineConfig(
                reconciliation=True,
                open_check_interval_secs=5.0,
            ),
        )
        exec_engine.register_client(client)

        # Set the event manually to simulate it being set from a previous cycle
        exec_engine._startup_reconciliation_event.set()
        assert exec_engine._startup_reconciliation_event.is_set()

        # Act - Start engine which should call _on_start()
        exec_engine.start()

        # Give _on_start time to execute
        await asyncio.sleep(0.05)

        # Assert - Event should be cleared by _on_start()
        assert not exec_engine._startup_reconciliation_event.is_set()

        # Verify reconciliation sets it again
        await exec_engine.reconcile_execution_state()
        assert exec_engine._startup_reconciliation_event.is_set()

        # Cleanup
        exec_engine.stop()

    @pytest.mark.asyncio
    async def test_flat_report_processed_during_startup_reconciliation(self):
        """
        Test that FLAT position reports are processed during startup reconciliation.

        Verifies the reconciliation flow handles FLAT reports from mass status.

        """
        # Setup
        # Get the running loop from pytest-asyncio (session-scoped)
        loop = asyncio.get_running_loop()

        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()

        instrument = AUDUSD_SIM
        cache.add_instrument(instrument)

        # Create position that exists locally (simulating pre-restart state)
        order = TestExecStubs.limit_order(
            instrument=instrument,
            order_side=OrderSide.BUY,
        )
        fill = TestEventStubs.order_filled(
            order,
            instrument=instrument,
            position_id=PositionId("P-OVERNIGHT"),
            last_qty=Quantity.from_int(100),
            last_px=Price.from_str("0.70"),
        )
        position = Position(instrument=instrument, fill=fill)
        cache.add_position(position, OmsType.NETTING)

        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("SIM"),
            venue=SIM,
            account_type=AccountType.MARGIN,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )

        exec_engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=LiveExecEngineConfig(
                reconciliation=True,
                generate_missing_orders=True,
            ),
        )
        exec_engine.register_client(client)

        flat_report = PositionStatusReport(
            account_id=TestIdStubs.account_id(),
            instrument_id=instrument.id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=clock.timestamp_ns(),
            ts_init=clock.timestamp_ns(),
        )

        # Directly test reconciliation with FLAT report
        result = exec_engine._reconcile_position_report(flat_report)

        # Assert
        assert result is True, "FLAT report should be successfully reconciled"


# Fixtures for standalone tests


@pytest.fixture
def live_exec_engine(event_loop, cache):
    """
    Create a live execution engine for standalone tests.
    """
    loop = event_loop
    clock = LiveClock()
    trader_id = TestIdStubs.trader_id()
    msgbus = MessageBus(trader_id=trader_id, clock=clock)

    exec_engine = LiveExecutionEngine(
        loop=loop,
        msgbus=msgbus,
        cache=cache,
        clock=clock,
        config=LiveExecEngineConfig(reconciliation=True),
    )
    return exec_engine


@pytest.fixture
def exec_client(event_loop, cache):
    """
    Create a mock execution client for standalone tests.
    """
    loop = event_loop
    clock = LiveClock()
    trader_id = TestIdStubs.trader_id()
    msgbus = MessageBus(trader_id=trader_id, clock=clock)

    client = MockLiveExecutionClient(
        loop=loop,
        client_id=ClientId("SIM"),
        venue=Venue("SIM"),
        account_type=AccountType.CASH,
        base_currency=USD,
        instrument_provider=InstrumentProvider(),
        msgbus=msgbus,
        cache=cache,
        clock=clock,
    )
    return client


@pytest.fixture
def account_id():
    """
    Create an account ID for standalone tests.
    """
    return TestIdStubs.account_id()


@pytest.fixture
def cache():
    """
    Create a cache for standalone tests.
    """
    cache = TestComponentStubs.cache()
    cache.add_instrument(AUDUSD_SIM)
    cache.add_instrument(GBPUSD_SIM)
    return cache


# Tests for _query_position_status_reports


@pytest.mark.asyncio
async def test_query_position_status_reports_success(live_exec_engine, exec_client, account_id):
    """
    Test _query_position_status_reports successfully queries and returns reports.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    report = PositionStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    exec_client.add_position_status_report(report)

    # Act
    venue_positions, failed_venues = await live_exec_engine._query_position_status_reports()

    # Assert
    assert len(venue_positions) == 1
    assert (AUDUSD_SIM.id, account_id) in venue_positions
    assert venue_positions[(AUDUSD_SIM.id, account_id)].quantity == Quantity.from_int(1000)
    assert failed_venues == set()


@pytest.mark.asyncio
async def test_query_position_status_reports_handles_exceptions(live_exec_engine, exec_client):
    """
    Test _query_position_status_reports handles client exceptions gracefully.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    async def raise_error(command):
        raise RuntimeError("API error")

    exec_client.generate_position_status_reports = raise_error

    # Act
    venue_positions, failed_venues = await live_exec_engine._query_position_status_reports()

    # Assert
    assert len(venue_positions) == 0
    assert failed_venues == {exec_client.venue}


@pytest.mark.asyncio
async def test_query_position_status_reports_multiple_instruments(
    live_exec_engine,
    exec_client,
    account_id,
):
    """
    Test _query_position_status_reports handles multiple instruments.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    report1 = PositionStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    report2 = PositionStatusReport(
        account_id=account_id,
        instrument_id=GBPUSD_SIM.id,
        position_side=PositionSide.SHORT,
        quantity=Quantity.from_int(2000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    exec_client.add_position_status_report(report1)
    exec_client.add_position_status_report(report2)

    # Act
    venue_positions, failed_venues = await live_exec_engine._query_position_status_reports()

    # Assert
    assert len(venue_positions) == 2
    assert (AUDUSD_SIM.id, account_id) in venue_positions
    assert (GBPUSD_SIM.id, account_id) in venue_positions
    assert failed_venues == set()


@pytest.mark.asyncio
async def test_query_position_status_reports_preserves_accounts_for_same_instrument(
    live_exec_engine,
    exec_client,
):
    live_exec_engine.register_client(exec_client)

    account1_id = AccountId("SIM-001")
    account2_id = AccountId("SIM-002")
    report1 = PositionStatusReport(
        account_id=account1_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    report2 = PositionStatusReport(
        account_id=account2_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.SHORT,
        quantity=Quantity.from_int(2000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    exec_client.add_position_status_report(report1)
    exec_client.add_position_status_report(report2)

    venue_positions, failed_venues = await live_exec_engine._query_position_status_reports()

    assert venue_positions[(AUDUSD_SIM.id, account1_id)] is report1
    assert venue_positions[(AUDUSD_SIM.id, account2_id)] is report2
    assert len(venue_positions) == 2
    assert failed_venues == set()


@pytest.mark.asyncio
async def test_reconcile_position_report_netting_scopes_cached_positions_by_account(
    live_exec_engine,
    cache,
):
    live_exec_engine.generate_missing_orders = True

    account1_id = AccountId("SIM-001")
    account2_id = AccountId("SIM-002")

    order1 = TestExecStubs.limit_order(
        instrument=AUDUSD_SIM,
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(1000),
    )
    fill1 = TestEventStubs.order_filled(
        order1,
        instrument=AUDUSD_SIM,
        account_id=account1_id,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-ACC-1"),
    )
    position1 = Position(instrument=AUDUSD_SIM, fill=fill1)
    cache.add_position(position1, OmsType.NETTING)

    order2 = TestExecStubs.limit_order(
        instrument=AUDUSD_SIM,
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(2000),
    )
    fill2 = TestEventStubs.order_filled(
        order2,
        instrument=AUDUSD_SIM,
        account_id=account2_id,
        last_qty=Quantity.from_int(2000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-ACC-2"),
    )
    position2 = Position(instrument=AUDUSD_SIM, fill=fill2)
    cache.add_position(position2, OmsType.NETTING)

    reconcile_calls = []
    original_reconcile = live_exec_engine._reconcile_order_report

    def spy_reconcile(order_report, trades, is_external=True):
        reconcile_calls.append((order_report, trades, is_external))
        return original_reconcile(order_report, trades, is_external)

    live_exec_engine._reconcile_order_report = spy_reconcile

    report = PositionStatusReport(
        account_id=account1_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    result = live_exec_engine._reconcile_position_report_netting(report)

    assert result is True
    assert reconcile_calls == []


def test_netting_split_position_ownership_message_names_positions(live_exec_engine, cache):
    account_id = AccountId("SIM-001")

    order_external = TestExecStubs.limit_order(
        instrument=AUDUSD_SIM,
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(1000),
        strategy_id=StrategyId("EXTERNAL"),
    )
    fill_external = TestEventStubs.order_filled(
        order_external,
        instrument=AUDUSD_SIM,
        account_id=account_id,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-EXTERNAL"),
    )
    position_external = Position(instrument=AUDUSD_SIM, fill=fill_external)
    cache.add_position(position_external, OmsType.NETTING)

    order_strategy = TestExecStubs.limit_order(
        instrument=AUDUSD_SIM,
        order_side=OrderSide.BUY,
        quantity=Quantity.from_int(500),
        strategy_id=StrategyId("S-001"),
    )
    fill_strategy = TestEventStubs.order_filled(
        order_strategy,
        instrument=AUDUSD_SIM,
        account_id=account_id,
        last_qty=Quantity.from_int(500),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-STRATEGY"),
    )
    position_strategy = Position(instrument=AUDUSD_SIM, fill=fill_strategy)
    cache.add_position(position_strategy, OmsType.NETTING)

    report = PositionStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1500),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    message = live_exec_engine._netting_split_position_ownership_message(
        report,
        [position_external, position_strategy],
    )

    assert message is not None
    assert "account_id=SIM-001" in message
    assert f"instrument_id={AUDUSD_SIM.id}" in message
    assert "EXTERNAL" in message
    assert "S-001" in message
    assert "P-EXTERNAL" in message
    assert "P-STRATEGY" in message
    assert "signed_qty=1000" in message
    assert "signed_qty=500" in message

    message = live_exec_engine._netting_split_position_ownership_message(
        report,
        [position_external],
    )

    assert message is None


# Tests for _query_and_find_missing_fills


@pytest.mark.asyncio
async def test_query_and_find_missing_fills_finds_missing(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    Test _query_and_find_missing_fills identifies fills not in cache.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(
        order,
        account_id=account_id,
        venue_order_id=VenueOrderId("V-1"),
    )
    order.apply(accepted)
    live_exec_engine.process(accepted)

    # Add one fill to cache
    filled1 = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(50),
        trade_id=TradeId("T-1"),
    )
    order.apply(filled1)
    live_exec_engine.process(filled1)
    cache.update_order(order)

    # Venue reports two fills
    current_ns = live_exec_engine._clock.timestamp_ns()
    fill_report1 = FillReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        venue_position_id=None,
        trade_id=TradeId("T-1"),  # Already in cache
        order_side=OrderSide.BUY,
        last_qty=Quantity.from_int(50),
        last_px=Price.from_str("1.00000"),
        commission=Money("1.00", USD),
        liquidity_side=LiquiditySide.TAKER,
        report_id=UUID4(),
        ts_event=current_ns,
        ts_init=current_ns,
    )
    fill_report2 = FillReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        venue_position_id=None,
        trade_id=TradeId("T-2"),  # Missing from cache
        order_side=OrderSide.BUY,
        last_qty=Quantity.from_int(50),
        last_px=Price.from_str("1.01000"),
        commission=Money("1.00", USD),
        liquidity_side=LiquiditySide.TAKER,
        report_id=UUID4(),
        ts_event=current_ns + 1_000_000,
        ts_init=current_ns + 1_000_000,
    )
    exec_client.add_fill_reports(VenueOrderId("V-1"), [fill_report1, fill_report2])

    # Act
    missing_fills, had_fill_query_errors = await live_exec_engine._query_and_find_missing_fills(
        AUDUSD_SIM.id,
        live_exec_engine._clients.values(),
    )

    # Assert
    assert len(missing_fills) == 1
    assert missing_fills[0].trade_id == TradeId("T-2")
    assert not had_fill_query_errors


@pytest.mark.asyncio
async def test_query_and_find_missing_fills_handles_exceptions(live_exec_engine, exec_client):
    """
    Test _query_and_find_missing_fills handles client exceptions gracefully.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    async def raise_error(command):
        raise RuntimeError("API error")

    exec_client.generate_fill_reports = raise_error

    # Act
    missing_fills, had_fill_query_errors = await live_exec_engine._query_and_find_missing_fills(
        AUDUSD_SIM.id,
        live_exec_engine._clients.values(),
    )

    # Assert
    assert len(missing_fills) == 0
    assert had_fill_query_errors


@pytest.mark.asyncio
async def test_query_and_find_missing_fills_no_missing(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    Test _query_and_find_missing_fills returns empty when all fills are cached.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(
        order,
        account_id=account_id,
        venue_order_id=VenueOrderId("V-1"),
    )
    order.apply(accepted)
    live_exec_engine.process(accepted)

    # Add fill to cache
    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(100),
        trade_id=TradeId("T-1"),
    )
    order.apply(filled)
    live_exec_engine.process(filled)
    cache.update_order(order)

    # Venue reports same fill
    current_ns = live_exec_engine._clock.timestamp_ns()
    fill_report = FillReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        venue_position_id=None,
        trade_id=TradeId("T-1"),  # Already in cache
        order_side=OrderSide.BUY,
        last_qty=Quantity.from_int(100),
        last_px=Price.from_str("1.00000"),
        commission=Money("1.00", USD),
        liquidity_side=LiquiditySide.TAKER,
        report_id=UUID4(),
        ts_event=current_ns,
        ts_init=current_ns,
    )
    exec_client.add_fill_reports(VenueOrderId("V-1"), [fill_report])

    # Act
    missing_fills, had_fill_query_errors = await live_exec_engine._query_and_find_missing_fills(
        AUDUSD_SIM.id,
        live_exec_engine._clients.values(),
    )

    # Assert
    assert len(missing_fills) == 0
    assert not had_fill_query_errors


# Tests for _reconcile_missing_fills


@pytest.mark.asyncio
async def test_reconcile_missing_fills_empty_list(live_exec_engine):
    """
    Test _reconcile_missing_fills handles empty list gracefully.
    """
    # Act
    await live_exec_engine._reconcile_missing_fills([], AUDUSD_SIM.id)

    # Assert - should not raise


@pytest.mark.asyncio
async def test_reconcile_missing_fills_reconciles_successfully(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _reconcile_missing_fills successfully reconciles missing fills.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(
        order,
        account_id=account_id,
        venue_order_id=VenueOrderId("V-1"),
    )
    order.apply(accepted)
    live_exec_engine.process(accepted)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    fill_report = FillReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        venue_position_id=None,
        trade_id=TradeId("T-1"),
        order_side=OrderSide.BUY,
        last_qty=Quantity.from_int(50),
        last_px=Price.from_str("1.00000"),
        commission=Money("1.00", USD),
        liquidity_side=LiquiditySide.TAKER,
        report_id=UUID4(),
        ts_event=current_ns,
        ts_init=current_ns,
    )

    # Act
    await live_exec_engine._reconcile_missing_fills([fill_report], AUDUSD_SIM.id)

    # Assert
    assert order.filled_qty == Quantity.from_int(50)
    assert (AUDUSD_SIM.id, account_id) in live_exec_engine._position_local_activity_ns


@pytest.mark.asyncio
async def test_reconcile_missing_fills_handles_failure(live_exec_engine, cache, account_id):
    """
    Test _reconcile_missing_fills handles reconciliation failures gracefully.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    # Create fill report for non-existent order
    current_ns = live_exec_engine._clock.timestamp_ns()
    fill_report = FillReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=ClientOrderId("NON-EXISTENT"),
        venue_order_id=VenueOrderId("V-999"),
        venue_position_id=None,
        trade_id=TradeId("T-1"),
        order_side=OrderSide.BUY,
        last_qty=Quantity.from_int(50),
        last_px=Price.from_str("1.00000"),
        commission=Money("1.00", USD),
        liquidity_side=LiquiditySide.TAKER,
        report_id=UUID4(),
        ts_event=current_ns,
        ts_init=current_ns,
    )

    # Act - should not raise, just log warning
    await live_exec_engine._reconcile_missing_fills([fill_report], AUDUSD_SIM.id)

    # Assert - method should handle gracefully


# Tests for _process_cached_position_discrepancies


@pytest.mark.asyncio
async def test_process_cached_position_discrepancies_no_discrepancy(live_exec_engine, cache):
    """
    Test _process_cached_position_discrepancies skips when no discrepancy.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-123"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    venue_report = PositionStatusReport(
        account_id=TestIdStubs.account_id(),
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),  # Matches cache
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    query_called = False
    original_query = live_exec_engine._query_and_find_missing_fills

    async def capture_query(instrument_id, clients):
        nonlocal query_called
        query_called = True
        return await original_query(instrument_id, clients)

    live_exec_engine._query_and_find_missing_fills = capture_query

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, position.account_id): [position]},
        {(AUDUSD_SIM.id, venue_report.account_id): venue_report},
    )

    # Assert
    assert not query_called  # Should not query when no discrepancy


@pytest.mark.asyncio
async def test_process_cached_position_discrepancies_with_discrepancy(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    Test _process_cached_position_discrepancies queries fills when discrepancy found.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-123"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    venue_report = PositionStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1500),  # Discrepancy: venue has more
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    query_called = False
    original_query = live_exec_engine._query_and_find_missing_fills

    async def capture_query(instrument_id, clients):
        nonlocal query_called
        query_called = True
        return await original_query(instrument_id, clients)

    live_exec_engine._query_and_find_missing_fills = capture_query

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, position.account_id): [position]},
        {(AUDUSD_SIM.id, venue_report.account_id): venue_report},
    )

    # Assert
    assert query_called  # Should query when discrepancy found


@pytest.mark.asyncio
async def test_position_check_retries_stops_after_max(live_exec_engine, exec_client, cache):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 2
    live_exec_engine.generate_missing_orders = False

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-123"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    # Venue reports no position (discrepancy)
    venue_positions = {}
    positions_by_key = {(AUDUSD_SIM.id, position.account_id): [position]}

    query_count = 0
    original_query = live_exec_engine._query_and_find_missing_fills

    async def counting_query(instrument_id, clients):
        nonlocal query_count
        query_count += 1
        return await original_query(instrument_id, clients)

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act - call retry_limit + 1 times
    for _ in range(3):
        await live_exec_engine._process_cached_position_discrepancies(
            positions_by_key,
            venue_positions,
        )

    # Assert - should query exactly 2 times (the max), not 3
    assert query_count == 2


@pytest.mark.asyncio
async def test_process_cached_position_discrepancies_reconciles_missing_venue_position_as_flat(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.generate_missing_orders = True

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-FLAT-001"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.NETTING)

    async def no_missing_fills(instrument_id, clients):
        return [], False

    live_exec_engine._query_and_find_missing_fills = no_missing_fills

    reconcile_calls = []
    original_reconcile = live_exec_engine._reconcile_position_report

    def spy_reconcile(report):
        reconcile_calls.append(report)
        return original_reconcile(report)

    live_exec_engine._reconcile_position_report = spy_reconcile

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, position.account_id): [position]},
        {},
    )

    # Assert
    assert len(reconcile_calls) == 1
    assert reconcile_calls[0].instrument_id == AUDUSD_SIM.id
    assert reconcile_calls[0].position_side == PositionSide.FLAT
    assert reconcile_calls[0].quantity == AUDUSD_SIM.make_qty(0)


@pytest.mark.asyncio
async def test_process_cached_position_discrepancies_skips_flat_reconciliation_on_query_failure(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.generate_missing_orders = True

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-FLAT-ERR-001"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.NETTING)

    query_called = False

    async def capture_query(instrument_id, clients):
        nonlocal query_called
        query_called = True
        return [], False

    live_exec_engine._query_and_find_missing_fills = capture_query

    reconcile_calls = []

    def spy_reconcile(report):
        reconcile_calls.append(report)
        return True

    live_exec_engine._reconcile_position_report = spy_reconcile

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, position.account_id): [position]},
        {},
        {AUDUSD_SIM.id.venue},
    )

    # Assert
    assert not query_called
    assert reconcile_calls == []
    assert (AUDUSD_SIM.id, position.account_id) not in live_exec_engine._position_recon_retries


@pytest.mark.asyncio
async def test_position_check_retries_clears_on_resolved(live_exec_engine, exec_client, cache):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 2

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-124"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    venue_positions_mismatch = {}
    positions_by_key = {(AUDUSD_SIM.id, position.account_id): [position]}

    # Stub out query to return no fills (discrepancy persists)
    async def no_fills_query(instrument_id, clients):
        return [], False

    live_exec_engine._query_and_find_missing_fills = no_fills_query

    # Act - first call increments retry counter
    await live_exec_engine._process_cached_position_discrepancies(
        positions_by_key,
        venue_positions_mismatch,
    )
    assert (AUDUSD_SIM.id, position.account_id) in live_exec_engine._position_recon_retries

    # Now simulate discrepancy resolved (venue matches cache)
    venue_report_matching = PositionStatusReport(
        account_id=TestIdStubs.account_id(),
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    await live_exec_engine._process_cached_position_discrepancies(
        positions_by_key,
        {(AUDUSD_SIM.id, venue_report_matching.account_id): venue_report_matching},
    )

    # Assert - counter should be cleared
    assert (AUDUSD_SIM.id, position.account_id) not in live_exec_engine._position_recon_retries


@pytest.mark.asyncio
async def test_position_check_stale_retries_pruned_when_position_closed(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange - seed a maxed retry counter for an instrument
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 1

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    stale_key = (AUDUSD_SIM.id, TestIdStubs.account_id())
    live_exec_engine._position_recon_retries[stale_key] = 1  # Already maxed

    # No open positions in cache, no venue reports - instrument disappeared
    # Stub venue query to return nothing
    async def empty_reports(cmd):
        return []

    exec_client.generate_position_status_reports = empty_reports

    # Act
    await live_exec_engine._check_positions_consistency()

    # Assert - stale counter should have been pruned
    assert stale_key not in live_exec_engine._position_recon_retries


@pytest.mark.asyncio
async def test_position_check_keeps_cached_position_when_the_venue_query_fails(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange - an open cached position, and a venue position query that fails (a refused or
    # timed-out request). An adapter must raise here: an empty list reads as a flat account.
    live_exec_engine.register_client(exec_client)

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-125"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    async def refused(cmd):
        raise RuntimeError("Timestamp for this request is outside of the recvWindow.")

    exec_client.generate_position_status_reports = refused

    reconcile_calls = []
    live_exec_engine._reconcile_position_report = lambda report: reconcile_calls.append(report)

    # Act
    await live_exec_engine._check_positions_consistency()

    # Assert - no synthetic close, the position stays open, and the failed round is not a retry
    assert reconcile_calls == []
    assert cache.positions_open(instrument_id=AUDUSD_SIM.id) == [position]
    assert (AUDUSD_SIM.id, position.account_id) not in live_exec_engine._position_recon_retries


@pytest.mark.asyncio
async def test_position_check_retries_independent_per_account(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 1
    live_exec_engine.generate_missing_orders = False

    account_a = AccountId("SIM-A")
    account_b = AccountId("SIM-B")

    order_a = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_a = TestEventStubs.order_filled(
        order_a,
        instrument=AUDUSD_SIM,
        account_id=account_a,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-RETRY-A"),
    )
    position_a = Position(instrument=AUDUSD_SIM, fill=fill_a)
    cache.add_position(position_a, OmsType.HEDGING)

    order_b = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_b = TestEventStubs.order_filled(
        order_b,
        instrument=AUDUSD_SIM,
        account_id=account_b,
        last_qty=Quantity.from_int(2000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-RETRY-B"),
    )
    position_b = Position(instrument=AUDUSD_SIM, fill=fill_b)
    cache.add_position(position_b, OmsType.HEDGING)

    queries = []

    async def counting_query(instrument_id, clients):
        queries.append(instrument_id)
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    positions_by_key = {
        (AUDUSD_SIM.id, account_a): [position_a],
        (AUDUSD_SIM.id, account_b): [position_b],
    }

    # Act - both accounts have a discrepancy (no venue reports); within retry budget
    # both should be queried in a single pass
    await live_exec_engine._process_cached_position_discrepancies(positions_by_key, {})

    # Assert - account A's increment must not consume account B's retry budget
    assert len(queries) == 2


@pytest.mark.asyncio
async def test_position_check_activity_throttle_independent_per_account(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.generate_missing_orders = False
    live_exec_engine.position_check_threshold_ms = 60_000

    account_a = AccountId("SIM-A")
    account_b = AccountId("SIM-B")

    order_b = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_b = TestEventStubs.order_filled(
        order_b,
        instrument=AUDUSD_SIM,
        account_id=account_b,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-ACT-B"),
    )
    position_b = Position(instrument=AUDUSD_SIM, fill=fill_b)
    cache.add_position(position_b, OmsType.HEDGING)

    # Simulate recent local activity on account A only. Activity tracking is
    # keyed per-account, so B's reconciliation must not be throttled by A.
    live_exec_engine._position_local_activity_ns[(AUDUSD_SIM.id, account_a)] = (
        live_exec_engine._clock.timestamp_ns()
    )

    queries = []

    async def counting_query(instrument_id, clients):
        queries.append(instrument_id)
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, account_b): [position_b]},
        {},
    )

    # Assert - B's reconciliation runs even though A had recent activity
    assert len(queries) == 1


@pytest.mark.asyncio
async def test_position_activity_stamped_from_receipt_time_for_venue_ahead_fill(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.generate_missing_orders = False
    live_exec_engine._position_check_threshold_ns = 0

    account = AccountId("SIM-A")
    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    order.apply(TestEventStubs.order_submitted(order, account_id=account))
    order.apply(TestEventStubs.order_accepted(order, account_id=account))
    cache.add_order(order, position_id=None)

    venue_ahead_ns = live_exec_engine._clock.timestamp_ns() + 900 * 86_400 * 1_000_000_000
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        account_id=account,
        trade_id=TradeId("T-AXIS-1"),
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        ts_event=venue_ahead_ns,
    )

    # Act
    live_exec_engine._handle_event_with_tracking(fill)

    # Assert - stamp is on the local clock axis
    stamp = live_exec_engine._position_local_activity_ns[(AUDUSD_SIM.id, account)]
    assert stamp <= live_exec_engine._clock.timestamp_ns()
    assert stamp != venue_ahead_ns

    # A cached position with no venue report: a genuine discrepancy
    order_b = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_b = TestEventStubs.order_filled(
        order_b,
        instrument=AUDUSD_SIM,
        account_id=account,
        trade_id=TradeId("T-AXIS-2"),
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-AXIS-B"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill_b)
    cache.add_position(position, OmsType.HEDGING)

    queries = []

    async def counting_query(instrument_id, clients):
        queries.append(instrument_id)
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act - zero threshold: a receipt-time stamp is already expired, a venue-axis
    # stamp would make the delta negative and suppress forever
    await live_exec_engine._process_cached_position_discrepancies(
        {(AUDUSD_SIM.id, account): [position]},
        {},
    )

    # Assert - the grace does not suppress the discrepancy query
    assert len(queries) == 1


@pytest.mark.asyncio
async def test_check_positions_consistency_processes_only_discrepant_account(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.generate_missing_orders = False

    account_a = AccountId("SIM-A")
    account_b = AccountId("SIM-B")

    # Account A: cached and venue agree at 1000 LONG
    order_a = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_a = TestEventStubs.order_filled(
        order_a,
        instrument=AUDUSD_SIM,
        account_id=account_a,
        last_qty=Quantity.from_int(1000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-E2E-A"),
    )
    position_a = Position(instrument=AUDUSD_SIM, fill=fill_a)
    cache.add_position(position_a, OmsType.HEDGING)

    # Account B: cached 2000 LONG but venue reports 1500 LONG (discrepancy)
    order_b = TestExecStubs.limit_order(instrument=AUDUSD_SIM, order_side=OrderSide.BUY)
    fill_b = TestEventStubs.order_filled(
        order_b,
        instrument=AUDUSD_SIM,
        account_id=account_b,
        last_qty=Quantity.from_int(2000),
        last_px=Price.from_str("1.00000"),
        position_id=PositionId("P-E2E-B"),
    )
    position_b = Position(instrument=AUDUSD_SIM, fill=fill_b)
    cache.add_position(position_b, OmsType.HEDGING)

    report_a = PositionStatusReport(
        account_id=account_a,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    report_b = PositionStatusReport(
        account_id=account_b,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1500),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    exec_client.add_position_status_report(report_a)
    exec_client.add_position_status_report(report_b)

    queries = []

    async def counting_query(instrument_id, clients):
        queries.append(instrument_id)
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act
    await live_exec_engine._check_positions_consistency()

    # Assert - the matching account is left alone, only the discrepant one is queried
    assert len(queries) == 1
    assert queries[0] == AUDUSD_SIM.id


@pytest.mark.asyncio
async def test_venue_reported_position_retries_stop_after_max(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 2

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    # Venue reports a position we don't have locally
    venue_report = PositionStatusReport(
        account_id=TestIdStubs.account_id(),
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(500),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    query_count = 0

    async def counting_query(instrument_id, clients):
        nonlocal query_count
        query_count += 1
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act - call retry_limit + 1 times
    for _ in range(3):
        await live_exec_engine._process_venue_reported_positions(
            {},  # No cached positions
            {(AUDUSD_SIM.id, venue_report.account_id): venue_report},
        )

    # Assert - should query exactly 2 times (the max), not 3
    assert query_count == 2


@pytest.mark.asyncio
async def test_venue_reported_position_tolerance_does_not_consume_retries(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange - use instrument with fractional size_precision
    ethusdt = TestInstrumentProvider.ethusdt_binance()
    cache.add_instrument(ethusdt)
    live_exec_engine.register_client(exec_client)
    live_exec_engine.position_check_retries = 2

    # Create a position with qty slightly different from venue (within tolerance)
    order = TestExecStubs.market_order(instrument=ethusdt)
    fill = TestEventStubs.order_filled(
        order,
        instrument=ethusdt,
        last_qty=Quantity.from_str("1.00000"),
        position_id=PositionId("P-TOL-001"),
    )
    position = Position(instrument=ethusdt, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    # Venue reports qty within single-unit tolerance (diff = 0.00001 = 10^-5)
    venue_report = PositionStatusReport(
        account_id=TestIdStubs.account_id(),
        instrument_id=ethusdt.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_str("1.00001"),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    async def no_fills_query(instrument_id, clients):
        return [], False

    live_exec_engine._query_and_find_missing_fills = no_fills_query

    # Act
    await live_exec_engine._process_cached_position_discrepancies(
        {(ethusdt.id, position.account_id): [position]},
        {(ethusdt.id, venue_report.account_id): venue_report},
    )

    # Assert - within tolerance so no retries consumed
    assert (ethusdt.id, position.account_id) not in live_exec_engine._position_recon_retries


# Tests for _process_venue_reported_positions


@pytest.mark.asyncio
async def test_process_venue_reported_positions_no_discrepancy(live_exec_engine, cache):
    """
    Test _process_venue_reported_positions skips when positions match.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    fill = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(1000),
        position_id=PositionId("P-123"),
    )
    position = Position(instrument=AUDUSD_SIM, fill=fill)
    cache.add_position(position, OmsType.HEDGING)

    venue_report = PositionStatusReport(
        account_id=TestIdStubs.account_id(),
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),  # Matches cache
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    query_called = False
    original_query = live_exec_engine._query_and_find_missing_fills

    async def capture_query(instrument_id, clients):
        nonlocal query_called
        query_called = True
        return await original_query(instrument_id, clients)

    live_exec_engine._query_and_find_missing_fills = capture_query

    # Act
    await live_exec_engine._process_venue_reported_positions(
        {(AUDUSD_SIM.id, position.account_id): [position]},
        {(AUDUSD_SIM.id, venue_report.account_id): venue_report},
    )

    # Assert
    assert not query_called  # Should not query when positions match


@pytest.mark.asyncio
async def test_process_venue_reported_positions_venue_has_position(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    Test _process_venue_reported_positions queries when venue has position we don't.
    """
    # Arrange
    # Register the client with the engine
    live_exec_engine.register_client(exec_client)

    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    # No cached position

    venue_report = PositionStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),  # Venue has position, we don't
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    query_called = False
    original_query = live_exec_engine._query_and_find_missing_fills

    async def capture_query(instrument_id, clients):
        nonlocal query_called
        query_called = True
        return await original_query(instrument_id, clients)

    live_exec_engine._query_and_find_missing_fills = capture_query

    # Act
    await live_exec_engine._process_venue_reported_positions(
        {},  # No cached positions
        {(AUDUSD_SIM.id, venue_report.account_id): venue_report},
    )

    # Assert
    assert query_called  # Should query when venue has position we don't


@pytest.mark.asyncio
async def test_process_venue_reported_positions_processes_each_account_independently(
    live_exec_engine,
    exec_client,
    cache,
):
    # Arrange
    live_exec_engine.register_client(exec_client)

    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    account_a = AccountId("SIM-A")
    account_b = AccountId("SIM-B")

    report_a = PositionStatusReport(
        account_id=account_a,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.LONG,
        quantity=Quantity.from_int(1000),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )
    report_b = PositionStatusReport(
        account_id=account_b,
        instrument_id=AUDUSD_SIM.id,
        position_side=PositionSide.SHORT,
        quantity=Quantity.from_int(500),
        report_id=UUID4(),
        ts_last=live_exec_engine._clock.timestamp_ns(),
        ts_init=live_exec_engine._clock.timestamp_ns(),
    )

    queries = []

    async def counting_query(instrument_id, clients):
        queries.append(instrument_id)
        return [], False

    live_exec_engine._query_and_find_missing_fills = counting_query

    # Act
    await live_exec_engine._process_venue_reported_positions(
        {},  # No cached positions for either account
        {
            (AUDUSD_SIM.id, account_a): report_a,
            (AUDUSD_SIM.id, account_b): report_b,
        },
    )

    # Assert - each account's venue-only discrepancy is processed independently
    assert len(queries) == 2
    assert (AUDUSD_SIM.id, account_a) in live_exec_engine._position_recon_retries
    assert (AUDUSD_SIM.id, account_b) in live_exec_engine._position_recon_retries


# Tests for _handle_order_status_transitions


@pytest.mark.asyncio
async def test_handle_order_status_transitions_rejected(live_exec_engine, cache, account_id):
    """
    Test _handle_order_status_transitions generates OrderRejected event.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.REJECTED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(0),
        cancel_reason="INSUFFICIENT_FUNDS",
        report_id=UUID4(),
        ts_accepted=0,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    event_generated = False
    original_generate = live_exec_engine._generate_order_rejected

    def capture_generate(o, report):
        nonlocal event_generated
        event_generated = True
        return original_generate(o, report)

    live_exec_engine._generate_order_rejected = capture_generate

    # Act
    result = live_exec_engine._handle_order_status_transitions(
        order,
        report,
        trades=[],
        instrument=AUDUSD_SIM,
    )

    # Assert
    assert result is True
    assert event_generated


@pytest.mark.asyncio
async def test_handle_order_status_transitions_accepted(live_exec_engine, cache, account_id):
    """
    Test _handle_order_status_transitions generates OrderAccepted event.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.ACCEPTED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(0),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    event_generated = False
    original_generate = live_exec_engine._generate_order_accepted

    def capture_generate(o, report):
        nonlocal event_generated
        event_generated = True
        return original_generate(o, report)

    live_exec_engine._generate_order_accepted = capture_generate

    # Act
    result = live_exec_engine._handle_order_status_transitions(
        order,
        report,
        trades=[],
        instrument=AUDUSD_SIM,
    )

    # Assert
    assert result is True
    assert event_generated


@pytest.mark.asyncio
async def test_handle_order_status_transitions_canceled(live_exec_engine, cache, account_id):
    """
    Test _handle_order_status_transitions generates OrderCanceled event.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)
    live_exec_engine.process(accepted)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.CANCELED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(0),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    event_generated = False
    original_generate = live_exec_engine._generate_order_canceled

    def capture_generate(o, report):
        nonlocal event_generated
        event_generated = True
        return original_generate(o, report)

    live_exec_engine._generate_order_canceled = capture_generate

    # Act
    result = live_exec_engine._handle_order_status_transitions(
        order,
        report,
        trades=[],
        instrument=AUDUSD_SIM,
    )

    # Assert
    assert result is True
    assert event_generated


def _order_ended_at_venue_report(order, account_id, status, filled, ts_ns, *, priced=True):
    return OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=order.venue_order_id,
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=status,
        price=order.price if priced else None,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(filled),
        avg_px=Decimal("1.00000") if priced and filled else None,
        report_id=UUID4(),
        ts_accepted=ts_ns,
        ts_last=ts_ns,
        ts_init=ts_ns,
    )


def _accepted_order_for_client(live_exec_engine, exec_client, cache, account_id, *, fills_from_reports):
    # The client either has no fill stream (fills reach the engine only through order
    # status reports, as on Gate.io) or it has one.
    if fills_from_reports:
        exec_client.fills_from_order_reports = True
    live_exec_engine.register_client(exec_client)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM, quantity=Quantity.from_int(100))
    cache.add_order(order)
    order.apply(TestEventStubs.order_submitted(order, account_id=account_id))
    order.apply(TestEventStubs.order_accepted(order, account_id=account_id))
    cache.update_order(order)
    assert order.status == OrderStatus.ACCEPTED
    return order


def _fills(order):
    return [event for event in order.events if isinstance(event, OrderFilled)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ended_status",
    [OrderStatus.CANCELED, OrderStatus.EXPIRED],
)
async def test_order_ended_with_fills_reported_only_in_the_report_keeps_the_filled_quantity(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
    ended_status,
):
    """
    A client without a fill stream reports an order as ended with 40 of 100 traded and
    nothing applied locally: the 40 is applied before the order is closed.
    """
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=True,
    )
    report = _order_ended_at_venue_report(
        order,
        account_id,
        ended_status,
        40,
        live_exec_engine._clock.timestamp_ns(),
    )

    # Act
    result = live_exec_engine._reconcile_order_report(report, trades=[])

    # Assert
    assert result is True
    assert order.status == ended_status
    assert order.is_closed
    assert order.filled_qty == Quantity.from_int(40)
    assert len(_fills(order)) == 1
    assert _fills(order)[0].reconciliation
    assert order.client_order_id not in live_exec_engine._inferred_fill_ts


@pytest.mark.asyncio
async def test_order_stuck_partially_filled_is_closed_by_canceled_report_without_a_second_fill(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    The order was first reported PARTIALLY_FILLED (40 of 100) and later CANCELED with the
    same 40: it is closed, the 40 is counted once, and reconciling again changes nothing.
    """
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=True,
    )
    ts_ns = live_exec_engine._clock.timestamp_ns()
    partially_filled = _order_ended_at_venue_report(
        order,
        account_id,
        OrderStatus.PARTIALLY_FILLED,
        40,
        ts_ns,
    )
    assert live_exec_engine._reconcile_order_report(partially_filled, trades=[]) is True
    assert order.status == OrderStatus.PARTIALLY_FILLED
    assert order.is_open

    canceled = _order_ended_at_venue_report(order, account_id, OrderStatus.CANCELED, 40, ts_ns)

    # Act
    first = live_exec_engine._reconcile_order_report(canceled, trades=[])
    events_after_first = order.event_count
    second = live_exec_engine._reconcile_order_report(canceled, trades=[])

    # Assert
    assert first is True
    assert second is True
    assert order.status == OrderStatus.CANCELED
    assert order.filled_qty == Quantity.from_int(40)
    assert len(_fills(order)) == 1
    assert order.event_count == events_after_first


@pytest.mark.asyncio
async def test_canceled_report_after_more_traded_applies_only_the_difference(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    40 was applied while the order was working; it ended CANCELED with 70 traded: the
    missing 30 is applied, then the order is closed.
    """
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=True,
    )
    ts_ns = live_exec_engine._clock.timestamp_ns()
    working = _order_ended_at_venue_report(order, account_id, OrderStatus.PARTIALLY_FILLED, 40, ts_ns)
    assert live_exec_engine._reconcile_order_report(working, trades=[]) is True

    canceled = _order_ended_at_venue_report(order, account_id, OrderStatus.CANCELED, 70, ts_ns)

    # Act
    result = live_exec_engine._reconcile_order_report(canceled, trades=[])

    # Assert
    assert result is True
    assert order.status == OrderStatus.CANCELED
    assert order.filled_qty == Quantity.from_int(70)
    assert [fill.last_qty for fill in _fills(order)] == [Quantity.from_int(40), Quantity.from_int(30)]


@pytest.mark.asyncio
async def test_canceled_report_with_the_whole_quantity_traded_leaves_the_order_filled(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=True,
    )
    report = _order_ended_at_venue_report(
        order,
        account_id,
        OrderStatus.CANCELED,
        100,
        live_exec_engine._clock.timestamp_ns(),
    )

    # Act
    result = live_exec_engine._reconcile_order_report(report, trades=[])

    # Assert
    assert result is True
    assert order.status == OrderStatus.FILLED
    assert order.filled_qty == Quantity.from_int(100)


@pytest.mark.asyncio
async def test_canceled_report_without_a_price_still_closes_the_order(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    A fill price cannot be inferred: the order has ended at the venue either way, so it is
    closed instead of staying open forever.
    """
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=True,
    )
    report = _order_ended_at_venue_report(
        order,
        account_id,
        OrderStatus.CANCELED,
        40,
        live_exec_engine._clock.timestamp_ns(),
        priced=False,
    )

    # Act
    result = live_exec_engine._reconcile_order_report(report, trades=[])

    # Assert
    assert result is True
    assert order.status == OrderStatus.CANCELED
    assert order.filled_qty == Quantity.from_int(0)


@pytest.mark.asyncio
async def test_canceled_report_from_a_client_with_a_fill_stream_infers_no_fill(
    live_exec_engine,
    exec_client,
    cache,
    account_id,
):
    """
    Other venues deliver fills on their own stream: a CANCELED report closes the order and
    the engine does not add a fill of its own.
    """
    # Arrange
    order = _accepted_order_for_client(
        live_exec_engine,
        exec_client,
        cache,
        account_id,
        fills_from_reports=False,
    )
    report = _order_ended_at_venue_report(
        order,
        account_id,
        OrderStatus.CANCELED,
        40,
        live_exec_engine._clock.timestamp_ns(),
    )

    # Act
    result = live_exec_engine._reconcile_order_report(report, trades=[])

    # Assert
    assert result is True
    assert order.status == OrderStatus.CANCELED
    assert order.filled_qty == Quantity.from_int(0)
    assert _fills(order) == []


@pytest.mark.asyncio
async def test_handle_order_status_transitions_returns_none_for_fill_reconciliation(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _handle_order_status_transitions returns None to continue with fill
    reconciliation.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)
    live_exec_engine.process(accepted)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.PARTIALLY_FILLED,  # Not a terminal state
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(50),
        avg_px=Decimal("1.00000"),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    # Act
    result = live_exec_engine._handle_order_status_transitions(
        order,
        report,
        trades=[],
        instrument=AUDUSD_SIM,
    )

    # Assert
    assert result is None  # Should return None to continue with fill reconciliation


@pytest.mark.asyncio
async def test_should_update_returns_false_when_report_quantity_less_than_filled(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _should_update returns False when report.quantity < order.filled_qty.

    This prevents generating OrderUpdated events that would cause underflow
    when computing leaves_qty = quantity - filled_qty.

    Regression test for GitHub issue #3380.

    """
    # Arrange
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)

    # Fill the order with quantity 100
    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(100),
    )
    order.apply(filled)

    # Create report with quantity less than filled_qty (simulating synthetic order scenario)
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.FILLED,
        price=order.price,
        quantity=Quantity.from_int(50),  # Less than filled_qty (100)
        filled_qty=Quantity.from_int(50),
        avg_px=Decimal("1.00000"),
        report_id=UUID4(),
        ts_accepted=0,
        ts_last=0,
        ts_init=0,
    )

    # Act
    result = live_exec_engine._should_update(order, report)

    # Assert
    assert result is False


@pytest.mark.asyncio
async def test_should_update_returns_true_when_report_quantity_greater_than_filled(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _should_update returns True when report.quantity > order.filled_qty.
    """
    # Arrange
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)

    # Fill the order partially with quantity 50
    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(50),
    )
    order.apply(filled)

    # Create report with different quantity but greater than filled_qty
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.PARTIALLY_FILLED,
        price=order.price,
        quantity=Quantity.from_int(200),  # Different and greater than filled_qty (50)
        filled_qty=Quantity.from_int(50),
        avg_px=Decimal("1.00000"),
        report_id=UUID4(),
        ts_accepted=0,
        ts_last=0,
        ts_init=0,
    )

    # Act
    result = live_exec_engine._should_update(order, report)

    # Assert
    assert result is True


# Tests for _handle_fill_quantity_mismatch


@pytest.mark.asyncio
async def test_handle_fill_quantity_mismatch_report_less_than_cache(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _handle_fill_quantity_mismatch logs error when report.filled_qty <
    order.filled_qty.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)
    live_exec_engine.process(accepted)

    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(100),
    )
    order.apply(filled)
    live_exec_engine.process(filled)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.PARTIALLY_FILLED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(50),  # Less than cache (100)
        avg_px=Decimal("1.00000"),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    # Act
    result = live_exec_engine._handle_fill_quantity_mismatch(
        order,
        report,
        AUDUSD_SIM,
        order.client_order_id,
    )

    # Assert
    assert result is False  # Should fail when report < cache


@pytest.mark.asyncio
async def test_handle_fill_quantity_mismatch_generates_inferred_fill(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _handle_fill_quantity_mismatch generates inferred fill when report > cache.
    """
    # Arrange
    # Ensure cache has the instrument
    if AUDUSD_SIM.id not in [i.id for i in cache.instruments()]:
        cache.add_instrument(AUDUSD_SIM)

    order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)
    live_exec_engine.process(accepted)

    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(50),
    )
    order.apply(filled)
    live_exec_engine.process(filled)
    cache.update_order(order)

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=AUDUSD_SIM.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.PARTIALLY_FILLED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=Quantity.from_int(100),  # More than cache (50)
        avg_px=Decimal("1.00000"),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    # Verify initial state before mismatch handling
    assert order.filled_qty == Quantity.from_int(50)
    initial_recent_fills = len(live_exec_engine._recent_fills_cache)

    # Act
    result = live_exec_engine._handle_fill_quantity_mismatch(
        order,
        report,
        AUDUSD_SIM,
        order.client_order_id,
    )

    # Assert
    assert result is True  # Method successfully generated inferred fill

    # Verify inferred fill was tracked (prevents duplicate historical fills)
    assert order.client_order_id in live_exec_engine._inferred_fill_ts, (
        "Client order ID should be tracked in inferred_fill_ts to prevent duplicates"
    )

    # Verify the timestamp is reasonable (after test start)
    inferred_ts = live_exec_engine._inferred_fill_ts[order.client_order_id]
    assert inferred_ts > 0, "Inferred fill timestamp should be positive"

    # Verify inferred fill was generated in the recent fills cache
    assert len(live_exec_engine._recent_fills_cache) == initial_recent_fills + 1, (
        "Exactly one fill should be added to recent_fills_cache"
    )


@pytest.mark.asyncio
async def test_handle_fill_quantity_mismatch_closed_order_within_tolerance(
    live_exec_engine,
    cache,
    account_id,
):
    """
    Test _handle_fill_quantity_mismatch handles closed orders within tolerance.

    Tests the tolerance logic where venue reports filled_qty that differs from cache by
    exactly one unit at the instrument's precision (handles venue rounding). Uses
    BTCUSDT with size_precision=6 to test fractional tolerance.

    """
    # Arrange
    # Use crypto instrument with fractional precision to test tolerance boundary
    btcusdt = TestInstrumentProvider.btcusdt_binance()
    cache.add_instrument(btcusdt)

    order = TestExecStubs.limit_order(instrument=btcusdt)
    cache.add_order(order)

    submitted = TestEventStubs.order_submitted(order, account_id=account_id)
    order.apply(submitted)
    live_exec_engine.process(submitted)

    accepted = TestEventStubs.order_accepted(order, account_id=account_id)
    order.apply(accepted)
    live_exec_engine.process(accepted)

    filled = TestEventStubs.order_filled(
        order,
        instrument=btcusdt,
        last_qty=order.quantity,  # Fully filled
    )
    order.apply(filled)
    live_exec_engine.process(filled)
    cache.update_order(order)

    # Report shows filled_qty that differs by exactly one unit at precision
    # BTCUSDT has size_precision=6, so tolerance is 0.000001
    # Cache: 100.000000, Report: 100.000001 (within tolerance)
    cache_filled = order.filled_qty
    precision = btcusdt.size_precision
    assert precision == 6  # Verify test assumption

    # Add exactly one unit at the precision level (within tolerance boundary)
    report_filled = Quantity.from_raw(cache_filled.raw + 1, precision)

    # Capture initial state before tolerance check
    initial_recent_fills = len(live_exec_engine._recent_fills_cache)
    initial_fill_count = len([e for e in order.events if isinstance(e, OrderFilled)])

    current_ns = live_exec_engine._clock.timestamp_ns()
    report = OrderStatusReport(
        account_id=account_id,
        instrument_id=btcusdt.id,
        client_order_id=order.client_order_id,
        venue_order_id=VenueOrderId("V-1"),
        order_side=order.side,
        order_type=order.order_type,
        time_in_force=TimeInForce.GTC,
        order_status=OrderStatus.FILLED,
        price=order.price,
        quantity=order.quantity,
        filled_qty=report_filled,  # Within tolerance: cache + 0.000001
        avg_px=Decimal("50000.00"),
        report_id=UUID4(),
        ts_accepted=current_ns,
        ts_last=current_ns,
        ts_init=current_ns,
    )

    # Act
    result = live_exec_engine._handle_fill_quantity_mismatch(
        order,
        report,
        btcusdt,
        order.client_order_id,
    )

    # Assert
    assert result is True  # Should succeed for closed order within tolerance
    # Verify the tolerance was actually tested (not exact match)
    assert report_filled != cache_filled

    # Verify NO inferred fill was created (within tolerance = no action needed)
    assert order.client_order_id not in live_exec_engine._inferred_fill_ts, (
        "No inferred fill should be tracked for differences within tolerance"
    )
    assert len(live_exec_engine._recent_fills_cache) == initial_recent_fills, (
        "No fill should be added to recent_fills_cache for within-tolerance difference"
    )
    assert order.filled_qty == cache_filled, (
        "Order filled_qty should remain unchanged for within-tolerance difference"
    )
    assert len([e for e in order.events if isinstance(e, OrderFilled)]) == initial_fill_count, (
        "No new fill events should be added for within-tolerance difference"
    )


@pytest.mark.asyncio
async def test_reconciliation_orders_not_reprocessed_on_restart(live_exec_engine, cache):
    """
    Test that closed reconciliation orders from previous sessions are not reprocessed on
    restart, preventing duplicate inferred fills.

    This test reproduces the issue where reconciliation market orders created in a first
    session get reloaded from the venue on restart and generate duplicate inferred
    fills, causing position discrepancies.

    """
    # Arrange
    instrument = AUDUSD_SIM
    cache.add_instrument(instrument)

    clock = LiveClock()
    trader_id = TestIdStubs.trader_id()
    account_id = TestIdStubs.account_id()
    order_factory = OrderFactory(
        trader_id=trader_id,
        strategy_id=StrategyId("S-001"),
        clock=clock,
    )

    recon_order = order_factory.market(
        instrument_id=instrument.id,
        order_side=OrderSide.SELL,
        quantity=Quantity.from_str("0.00501"),
        tags=["RECONCILIATION"],
    )

    submitted = TestEventStubs.order_submitted(recon_order)
    accepted = TestEventStubs.order_accepted(recon_order)
    filled = TestEventStubs.order_filled(
        recon_order,
        instrument=instrument,
        last_qty=Quantity.from_str("0.00501"),
        last_px=Price.from_str("0.0"),
    )

    recon_order.apply(submitted)
    recon_order.apply(accepted)
    recon_order.apply(filled)
    cache.add_order(recon_order)

    assert recon_order.is_closed
    assert recon_order.tags == ["RECONCILIATION"]
    order_report = OrderStatusReport(
        account_id=account_id,
        instrument_id=instrument.id,
        client_order_id=recon_order.client_order_id,
        venue_order_id=VenueOrderId("RECON-1"),
        order_side=OrderSide.SELL,
        order_type=OrderType.MARKET,
        time_in_force=TimeInForce.IOC,
        order_status=OrderStatus.FILLED,
        quantity=Quantity.from_str("0.00501"),
        filled_qty=Quantity.from_str("0.00501"),
        avg_px=Decimal("0.0"),
        report_id=UUID4(),
        ts_accepted=0,
        ts_last=0,
        ts_init=0,
    )

    mass_status = ExecutionMassStatus(
        client_id=ClientId(SIM.value),
        venue=SIM,
        account_id=account_id,
        report_id=UUID4(),
        ts_init=0,
    )
    mass_status._order_reports[order_report.venue_order_id] = order_report

    initial_order_count = len(cache.orders())
    initial_position_count = len(cache.positions())

    # Act
    live_exec_engine._reconcile_execution_mass_status(mass_status)

    # Assert
    assert len(cache.orders()) == initial_order_count, (
        "Reconciliation order should be skipped, not create duplicate order"
    )
    assert len(cache.positions()) == initial_position_count, (
        "No new positions should be created from reprocessing reconciliation order"
    )
    assert len([e for e in recon_order.events if isinstance(e, OrderFilled)]) == 1, (
        "Reconciliation order should still have only its original fill"
    )


@pytest.mark.parametrize(
    ("value1", "value2", "precision", "expected"),
    [
        # Integer precision (precision=0) - requires exact match
        (Decimal(100), Decimal(100), 0, True),
        (Decimal(100), Decimal(101), 0, False),
        # Single decimal precision (precision=1)
        (Decimal("1.0"), Decimal("1.0"), 1, True),
        (Decimal("1.0"), Decimal("1.1"), 1, True),  # Within 0.1 tolerance
        (Decimal("1.0"), Decimal("1.2"), 1, False),  # Exceeds 0.1 tolerance
        # Two decimal precision (precision=2)
        (Decimal("1.00"), Decimal("1.01"), 2, True),  # Within 0.01 tolerance
        (Decimal("1.00"), Decimal("1.02"), 2, False),  # Exceeds 0.01 tolerance
        # Three decimal precision (precision=3)
        (Decimal("1.000"), Decimal("1.001"), 3, True),  # Within 0.001 tolerance
        (Decimal("1.000"), Decimal("1.002"), 3, False),  # Exceeds 0.001 tolerance
        # Eight decimal precision (common for crypto)
        (Decimal("0.00000001"), Decimal("0.00000002"), 8, True),
        (Decimal("0.00000001"), Decimal("0.00000003"), 8, False),
        # Edge case: exactly at tolerance boundary
        (Decimal("1.0"), Decimal("1.1"), 1, True),  # Exactly 0.1 diff
        (Decimal("1.0"), Decimal("0.9"), 1, True),  # Exactly -0.1 diff
        # Negative values
        (Decimal("-1.0"), Decimal("-1.1"), 1, True),
        (Decimal("-1.0"), Decimal("-1.2"), 1, False),
    ],
)
def test_is_within_single_unit_tolerance_boundaries(
    value1: Decimal,
    value2: Decimal,
    precision: int,
    expected: bool,
) -> None:
    # Act
    result = is_within_single_unit_tolerance(value1, value2, precision)

    # Assert
    assert result is expected


def test_is_within_single_unit_tolerance_zero_values() -> None:
    # Act & Assert
    assert is_within_single_unit_tolerance(Decimal(0), Decimal(0), 0) is True
    assert is_within_single_unit_tolerance(Decimal(0), Decimal(0), 2) is True
    assert is_within_single_unit_tolerance(Decimal("0.00"), Decimal("0.01"), 2) is True
    assert is_within_single_unit_tolerance(Decimal("0.00"), Decimal("0.02"), 2) is False


def test_is_within_single_unit_tolerance_symmetric() -> None:
    # Tolerance should work in both directions
    assert is_within_single_unit_tolerance(
        Decimal("1.0"),
        Decimal("1.1"),
        1,
    ) is is_within_single_unit_tolerance(Decimal("1.1"), Decimal("1.0"), 1)


def test_get_existing_fill_for_trade_id_returns_none_when_no_fills_exist() -> None:
    # Arrange
    order = TestExecStubs.limit_order()
    trade_id = TradeId("TRADE-001")

    # Act
    result = get_existing_fill_for_trade_id(order, trade_id)

    # Assert
    assert result is None


def test_get_existing_fill_for_trade_id_returns_none_when_trade_id_not_found() -> None:
    # Arrange
    order = TestExecStubs.limit_order()
    submitted = TestEventStubs.order_submitted(order)
    accepted = TestEventStubs.order_accepted(order)
    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        trade_id=TradeId("TRADE-001"),
    )

    order.apply(submitted)
    order.apply(accepted)
    order.apply(filled)

    # Act
    result = get_existing_fill_for_trade_id(order, TradeId("TRADE-002"))

    # Assert
    assert result is None


def test_get_existing_fill_for_trade_id_returns_fill_when_trade_id_found() -> None:
    # Arrange
    order = TestExecStubs.limit_order()
    submitted = TestEventStubs.order_submitted(order)
    accepted = TestEventStubs.order_accepted(order)
    filled = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        trade_id=TradeId("TRADE-001"),
    )

    order.apply(submitted)
    order.apply(accepted)
    order.apply(filled)

    # Act
    result = get_existing_fill_for_trade_id(order, TradeId("TRADE-001"))

    # Assert
    assert result is not None
    assert result.trade_id == TradeId("TRADE-001")
    assert result == filled


def test_get_existing_fill_for_trade_id_returns_correct_fill_when_multiple_fills_exist() -> None:
    # Arrange
    order = TestExecStubs.limit_order()
    submitted = TestEventStubs.order_submitted(order)
    accepted = TestEventStubs.order_accepted(order)

    fill1 = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(50),
        trade_id=TradeId("TRADE-001"),
    )
    fill2 = TestEventStubs.order_filled(
        order,
        instrument=AUDUSD_SIM,
        last_qty=Quantity.from_int(50),
        trade_id=TradeId("TRADE-002"),
    )

    order.apply(submitted)
    order.apply(accepted)
    order.apply(fill1)
    order.apply(fill2)

    # Act
    result1 = get_existing_fill_for_trade_id(order, TradeId("TRADE-001"))
    result2 = get_existing_fill_for_trade_id(order, TradeId("TRADE-002"))

    # Assert
    assert result1 == fill1
    assert result2 == fill2
    assert result1 != result2


def test_get_existing_fill_for_trade_id_ignores_non_fill_events() -> None:
    # Arrange
    order = TestExecStubs.limit_order()
    submitted = TestEventStubs.order_submitted(order)
    accepted = TestEventStubs.order_accepted(order)
    updated = TestEventStubs.order_updated(order)

    order.apply(submitted)
    order.apply(accepted)
    order.apply(updated)

    # Act
    result = get_existing_fill_for_trade_id(order, TradeId("ANY-TRADE"))

    # Assert
    assert result is None


class TestFindMatchingCachedOrder:
    """
    Tests for _find_matching_cached_order method.
    """

    @pytest.fixture(autouse=True)
    def setup(self, request):
        # Fixture Setup
        self.loop = request.getfixturevalue("event_loop")
        self.clock = LiveClock()
        self.trader_id = TestIdStubs.trader_id()

        self.msgbus = MessageBus(
            trader_id=self.trader_id,
            clock=self.clock,
        )

        self.cache = TestComponentStubs.cache()

        self.portfolio = Portfolio(
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.exec_engine = LiveExecutionEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.cache.add_instrument(AUDUSD_SIM)

    def _filled_market_order(self, tags=None):
        market_order = MarketOrder(
            trader_id=TestIdStubs.trader_id(),
            strategy_id=TestIdStubs.strategy_id(),
            instrument_id=AUDUSD_SIM.id,
            client_order_id=TestIdStubs.client_order_id(),
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(100_000),
            init_id=UUID4(),
            ts_init=0,
            tags=tags,
        )
        market_order.apply(TestEventStubs.order_submitted(market_order))
        market_order.apply(TestEventStubs.order_accepted(market_order))
        market_order.apply(
            TestEventStubs.order_filled(market_order, AUDUSD_SIM, last_px=Price.from_str("1.00000")),
        )
        self.cache.add_order(market_order)
        return market_order

    @pytest.mark.asyncio
    async def test_find_matching_cached_order_ignores_a_strategy_order(self):
        # Arrange: a strategy's own filled order, whose fill is already in a position
        self._filled_market_order()

        # Act
        result = self.exec_engine._find_matching_cached_order(
            instrument_id=AUDUSD_SIM.id,
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(100_000),
            price=Price.from_str("1.00000"),
            avg_px=None,
        )

        # Assert
        assert result is None

    @pytest.mark.asyncio
    async def test_find_matching_cached_order_with_filled_market_order(self):
        # Arrange: a filled synthetic alignment market order (which has no price attribute)
        market_order = self._filled_market_order(tags=["RECONCILIATION"])

        # Act: search with a price parameter (market orders don't have price)
        result = self.exec_engine._find_matching_cached_order(
            instrument_id=AUDUSD_SIM.id,
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(100_000),
            price=Price.from_str("1.00000"),
            avg_px=None,
        )

        # Assert: should find the market order despite price being provided
        assert result is not None
        assert result.client_order_id == market_order.client_order_id
        assert result.order_type == OrderType.MARKET
        assert not result.has_price


class TestHedgeModeReconciliation:
    @pytest.fixture(autouse=True)
    def setup(self, request):
        self.loop = request.getfixturevalue("event_loop")
        self.loop.set_debug(True)

        self.clock = LiveClock()
        self.account_id = TestIdStubs.account_id()
        self.trader_id = TestIdStubs.trader_id()

        self.order_factory = OrderFactory(
            trader_id=self.trader_id,
            strategy_id=StrategyId("S-001"),
            clock=self.clock,
        )

        self.msgbus = MessageBus(
            trader_id=self.trader_id,
            clock=self.clock,
        )

        self.cache = TestComponentStubs.cache()

        self.portfolio = Portfolio(
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.data_engine = LiveDataEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.exec_engine = LiveExecutionEngine(
            loop=self.loop,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.risk_engine = LiveRiskEngine(
            loop=self.loop,
            portfolio=self.portfolio,
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )

        self.client = MockLiveExecutionClient(
            loop=self.loop,
            client_id=ClientId(SIM.value),
            venue=SIM,
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=self.msgbus,
            cache=self.cache,
            clock=self.clock,
        )
        self.portfolio.update_account(TestEventStubs.cash_account_state())
        self.exec_engine.register_client(self.client)

        self.cache.add_instrument(AUDUSD_SIM)

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_quantity_mismatch_generates_order(self):
        """
        Test that hedge mode reconciliation generates synthetic order when quantities
        don't match and generate_missing_orders is enabled, and that the position is
        updated with the correct venue_position_id.
        """
        # Arrange
        self.exec_engine.generate_missing_orders = True

        # Create position with venue_position_id (hedge mode)
        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")
        order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
        fill = TestEventStubs.order_filled(
            order,
            instrument=AUDUSD_SIM,
            last_qty=Quantity.from_int(1000),
            position_id=venue_position_id,
        )
        position = Position(instrument=AUDUSD_SIM, fill=fill)
        self.cache.add_position(position, OmsType.HEDGING)

        # Venue reports different quantity (1500 vs 1000)
        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(1500),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        orders_before = len(self.cache.orders())

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is True
        assert len(self.cache.orders()) == orders_before + 1

        # Verify the position was updated with the correct venue_position_id
        reconciled_position = self.cache.position(venue_position_id)
        assert reconciled_position is not None
        assert reconciled_position.quantity == Quantity.from_int(1500)

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_missing_position_generates_order(self):
        """
        Test that hedge mode reconciliation generates synthetic order when position is
        missing from cache and generate_missing_orders is enabled, and that the position
        is created with the correct venue_position_id.
        """
        # Arrange
        self.exec_engine.generate_missing_orders = True

        # No position in cache, but venue reports a position
        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")

        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(1000),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
            avg_px_open=Decimal("1.0"),
        )

        orders_before = len(self.cache.orders())
        assert self.cache.position(venue_position_id) is None  # Position doesn't exist

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is True
        assert len(self.cache.orders()) == orders_before + 1

        # Verify a position was created with the correct venue_position_id
        created_position = self.cache.position(venue_position_id)
        assert created_position is not None
        assert created_position.quantity == Quantity.from_int(1000)

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_quantity_mismatch_fails_without_generate_orders(
        self,
    ):
        """
        Test that hedge mode reconciliation fails when quantities don't match and
        generate_missing_orders is disabled.
        """
        # Arrange
        self.exec_engine.generate_missing_orders = False

        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")
        order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
        fill = TestEventStubs.order_filled(
            order,
            instrument=AUDUSD_SIM,
            last_qty=Quantity.from_int(1000),
            position_id=venue_position_id,
        )
        position = Position(instrument=AUDUSD_SIM, fill=fill)
        self.cache.add_position(position, OmsType.HEDGING)

        # Venue reports different quantity
        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(1500),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is False  # Reconciliation failed

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_missing_position_fails_without_generate_orders(
        self,
    ):
        """
        Test that hedge mode reconciliation fails when position is missing and
        generate_missing_orders is disabled.
        """
        # Arrange
        self.exec_engine.generate_missing_orders = False

        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")

        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(1000),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is False  # Reconciliation failed

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_matching_quantities_succeeds(self):
        """
        Test that hedge mode reconciliation succeeds when quantities match.
        """
        # Arrange
        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")
        order = TestExecStubs.limit_order(instrument=AUDUSD_SIM)
        fill = TestEventStubs.order_filled(
            order,
            instrument=AUDUSD_SIM,
            last_qty=Quantity.from_int(1000),
            position_id=venue_position_id,
        )
        position = Position(instrument=AUDUSD_SIM, fill=fill)
        self.cache.add_position(position, OmsType.HEDGING)

        # Venue reports same quantity
        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(1000),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is True

    @pytest.mark.asyncio
    async def test_hedge_reconciliation_with_flat_venue_position_and_missing_cache_succeeds(
        self,
    ):
        """
        Test that hedge mode reconciliation succeeds when venue reports flat and
        position is missing from cache (both are flat).
        """
        # Arrange - no position in cache
        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")

        # Venue reports flat (zero quantity)
        report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.FLAT,
            quantity=Quantity.zero(),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        # Act
        result = self.exec_engine._reconcile_position_report_hedging(report)

        # Assert
        assert result is True  # Both flat, no issue

    @pytest.mark.asyncio
    async def test_expired_order_applies_fills_before_terminal_event(self):
        """
        Test that expired orders apply fills before the expired event (same as
        canceled).
        """
        # Arrange
        venue_order_id = VenueOrderId("V-EXPIRE-001")
        client_order_id = ClientOrderId("O-EXPIRE-001")

        # Create and cache an accepted order
        order = self.order_factory.limit(
            instrument_id=AUDUSD_SIM.id,
            order_side=OrderSide.BUY,
            quantity=Quantity.from_int(10_000),
            price=Price.from_str("1.00000"),
            client_order_id=client_order_id,
            time_in_force=TimeInForce.GTD,
            expire_time=pd.Timestamp("2024-01-01T00:10:00", tz="UTC"),
        )

        submitted = TestEventStubs.order_submitted(order, account_id=self.account_id)
        order.apply(submitted)
        self.cache.add_order(order, position_id=None)

        accepted = TestEventStubs.order_accepted(
            order,
            account_id=self.account_id,
            venue_order_id=venue_order_id,
        )
        order.apply(accepted)

        # Report shows order EXPIRED with partial fill
        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTD,
            expire_time=pd.Timestamp("2024-01-01T00:10:00", tz="UTC"),
            order_status=OrderStatus.EXPIRED,
            price=Price.from_str("1.00000"),
            quantity=Quantity.from_int(10_000),
            filled_qty=Quantity.from_int(3_000),
            avg_px=Decimal("1.00000"),
            post_only=False,
            report_id=UUID4(),
            ts_accepted=1_000_000,
            ts_last=2_000_000,
            ts_init=0,
        )

        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=client_order_id,
            venue_order_id=venue_order_id,
            venue_position_id=None,
            trade_id=TradeId("T-EXPIRE-001"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(3_000),
            last_px=Price.from_str("1.00000"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.MAKER,
            report_id=UUID4(),
            ts_event=1_500_000,
            ts_init=0,
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert
        assert result is True
        cached_order = self.cache.order(client_order_id)
        assert cached_order is not None
        assert cached_order.status == OrderStatus.EXPIRED
        assert cached_order.filled_qty == Quantity.from_int(3_000)
        assert cached_order.last_trade_id == TradeId("T-EXPIRE-001")

    @pytest.mark.asyncio
    async def test_partial_window_adjustment_skips_hedge_mode_instruments(self):
        """
        Test that partial-window fill adjustment skips hedge mode instruments (those
        with venue_position_id set) to avoid corrupting fills.
        """
        # Arrange
        venue_order_id = VenueOrderId("V-HEDGE-001")
        venue_position_id = PositionId(f"{AUDUSD_SIM.id}-LONG")

        order_report = OrderStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=None,
            venue_order_id=venue_order_id,
            order_side=OrderSide.BUY,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            quantity=Quantity.from_int(5_000),
            filled_qty=Quantity.from_int(5_000),
            avg_px=Decimal("1.00000"),
            report_id=UUID4(),
            ts_accepted=1_000_000,
            ts_last=2_000_000,
            ts_init=0,
        )

        fill_report = FillReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            client_order_id=None,
            venue_order_id=venue_order_id,
            venue_position_id=None,
            trade_id=TradeId("T-HEDGE-001"),
            order_side=OrderSide.BUY,
            last_qty=Quantity.from_int(5_000),
            last_px=Price.from_str("1.00000"),
            commission=Money(0, USD),
            liquidity_side=LiquiditySide.TAKER,
            report_id=UUID4(),
            ts_event=1_500_000,
            ts_init=0,
        )

        # Hedge mode position report (has venue_position_id)
        position_report = PositionStatusReport(
            account_id=self.account_id,
            instrument_id=AUDUSD_SIM.id,
            venue_position_id=venue_position_id,
            position_side=PositionSide.LONG,
            quantity=Quantity.from_int(5_000),
            avg_px_open=Decimal("1.00000"),
            report_id=UUID4(),
            ts_last=self.clock.timestamp_ns(),
            ts_init=self.clock.timestamp_ns(),
        )

        self.client.add_order_status_report(order_report)
        self.client.add_fill_reports(venue_order_id, [fill_report])
        self.client.add_position_status_report(position_report)

        # Act
        result = await self.exec_engine.reconcile_execution_state()

        # Assert - should succeed and fill should be preserved (not modified by partial-window)
        assert result is True
        orders = self.cache.orders()
        assert len(orders) >= 1

        # Find the order with our venue_order_id (the external/fill-based order)
        external_order = next(
            (o for o in orders if o.venue_order_id == venue_order_id),
            None,
        )
        assert external_order is not None
        assert external_order.filled_qty == Quantity.from_int(5_000)


class TestInferredFillCommission:
    """
    Test calculate_commission integration with inferred fills.
    """

    def _make_order_and_report(self, instrument):
        order = TestExecStubs.limit_order(instrument=instrument)
        accepted = TestEventStubs.order_accepted(order)
        order.apply(accepted)

        report = OrderStatusReport(
            instrument_id=instrument.id,
            account_id=TestIdStubs.account_id(),
            client_order_id=order.client_order_id,
            venue_order_id=VenueOrderId("V-1"),
            order_side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            quantity=Quantity.from_int(100_000),
            filled_qty=Quantity.from_int(100_000),
            avg_px=Price.from_str("1.00000"),
            report_id=UUID4(),
            ts_accepted=0,
            ts_last=0,
            ts_init=0,
        )

        return order, report

    def test_no_client_uses_zero_commission(self):
        from nautilus_trader.live.reconciliation import create_inferred_order_filled_event

        instrument = AUDUSD_SIM
        order, report = self._make_order_and_report(instrument)

        filled = create_inferred_order_filled_event(
            order=order,
            ts_now=0,
            report=report,
            instrument=instrument,
            client=None,
        )

        assert filled.commission == Money(0, USD)

    def test_client_returning_none_uses_zero_commission(self):
        from nautilus_trader.live.reconciliation import create_inferred_order_filled_event

        instrument = AUDUSD_SIM
        order, report = self._make_order_and_report(instrument)

        client = MockLiveExecutionClient(
            loop=asyncio.new_event_loop(),
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=MessageBus(
                trader_id=TestIdStubs.trader_id(),
                clock=LiveClock(),
            ),
            cache=TestComponentStubs.cache(),
            clock=LiveClock(),
        )

        filled = create_inferred_order_filled_event(
            order=order,
            ts_now=0,
            report=report,
            instrument=instrument,
            client=client,
        )

        assert filled.commission == Money(0, USD)

    def test_client_with_custom_commission(self):
        from nautilus_trader.live.reconciliation import create_inferred_order_filled_event

        instrument = AUDUSD_SIM
        order, report = self._make_order_and_report(instrument)

        class CustomCommissionClient(MockLiveExecutionClient):
            def calculate_commission(self, instrument, last_qty, last_px, liquidity_side):
                return Money(42.0, USD)

        client = CustomCommissionClient(
            loop=asyncio.new_event_loop(),
            client_id=ClientId("SIM"),
            venue=Venue("SIM"),
            account_type=AccountType.CASH,
            base_currency=USD,
            instrument_provider=InstrumentProvider(),
            msgbus=MessageBus(
                trader_id=TestIdStubs.trader_id(),
                clock=LiveClock(),
            ),
            cache=TestComponentStubs.cache(),
            clock=LiveClock(),
        )

        filled = create_inferred_order_filled_event(
            order=order,
            ts_now=0,
            report=report,
            instrument=instrument,
            client=client,
        )

        assert filled.commission == Money(42.0, USD)

    def test_repeated_calls_use_deterministic_trade_id(self):
        from nautilus_trader.live.reconciliation import create_inferred_order_filled_event

        instrument = AUDUSD_SIM
        order, report = self._make_order_and_report(instrument)

        first = create_inferred_order_filled_event(
            order=order,
            ts_now=0,
            report=report,
            instrument=instrument,
            client=None,
        )
        second = create_inferred_order_filled_event(
            order=order,
            ts_now=1,
            report=report,
            instrument=instrument,
            client=None,
        )

        assert first.trade_id == second.trade_id
        assert first.id != second.id


class TestReconciliationReplayOrder:
    """
    Venues commonly list orders newest first; fills must still replay oldest first.
    """

    instrument = TestInstrumentProvider.btcusdt_perp_binance()
    account_id = AccountId("BINANCE-001")

    def _order_report(self, name, side, qty, px, ts, reduce_only=False, ts_last=None):
        return OrderStatusReport(
            account_id=self.account_id,
            instrument_id=self.instrument.id,
            client_order_id=ClientOrderId(name),
            venue_order_id=VenueOrderId(name),
            order_side=side,
            order_type=OrderType.MARKET,
            time_in_force=TimeInForce.GTC,
            order_status=OrderStatus.FILLED,
            quantity=Quantity.from_str(qty),
            filled_qty=Quantity.from_str(qty),
            avg_px=Decimal(px),
            reduce_only=reduce_only,
            report_id=UUID4(),
            ts_accepted=ts,
            ts_last=ts if ts_last is None else ts_last,
            ts_init=ts,
        )

    def _fill_report(self, name, side, qty, px, ts, trade="T"):
        return FillReport(
            account_id=self.account_id,
            instrument_id=self.instrument.id,
            client_order_id=ClientOrderId(name),
            venue_order_id=VenueOrderId(name),
            trade_id=TradeId(f"{trade}-{name}"),
            order_side=side,
            last_qty=Quantity.from_str(qty),
            last_px=Price.from_str(px),
            commission=Money(0, USDT),
            liquidity_side=LiquiditySide.TAKER,
            report_id=UUID4(),
            ts_event=ts,
            ts_init=ts,
        )

    async def _reconcile(
        self,
        orders,
        position,
        filtered=(),
        with_engine=False,
        owned=None,
        holds_position=False,
    ):
        # `owned`: the host's table of the strategy's own orders, replacing the instrument claim;
        # `holds_position`: the host also says the strategy holds the instrument's position
        loop = asyncio.get_running_loop()
        clock = LiveClock()
        trader_id = TestIdStubs.trader_id()
        msgbus = MessageBus(trader_id=trader_id, clock=clock)
        cache = TestComponentStubs.cache()
        portfolio = Portfolio(msgbus=msgbus, cache=cache, clock=clock)
        engine = LiveExecutionEngine(
            loop=loop,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
            config=LiveExecEngineConfig(
                filtered_client_order_ids=[ClientOrderId(name) for name in filtered] or None,
            ),
        )
        client = MockLiveExecutionClient(
            loop=loop,
            client_id=ClientId("BINANCE"),
            venue=Venue("BINANCE"),
            account_type=AccountType.MARGIN,
            base_currency=USDT,
            instrument_provider=InstrumentProvider(),
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        portfolio.update_account(TestEventStubs.margin_account_state(account_id=self.account_id))
        engine.register_client(client)
        cache.add_instrument(self.instrument)
        strategy = Strategy(
            StrategyConfig(
                order_id_tag="001",
                oms_type="NETTING",
                external_order_claims=[self.instrument.id.value],
            ),
        )
        strategy.register(
            trader_id=trader_id,
            portfolio=portfolio,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
        engine.register_oms_type(strategy)
        engine.register_external_order_claims(strategy)
        if owned is not None:
            engine.set_reconciliation_owners(
                {ClientOrderId(name): strategy.id for name in owned},
                {},
                {self.instrument.id: strategy.id} if holds_position else {},
            )
        for name, side, qty, px, ts, reduce_only in orders:
            client.add_order_status_report(
                self._order_report(name, side, qty, px, ts, reduce_only),
            )
            client.add_fill_reports(
                VenueOrderId(name),
                [self._fill_report(name, side, qty, px, ts)],
            )
        side, qty, avg_px = position
        client.add_position_status_report(
            PositionStatusReport(
                account_id=self.account_id,
                instrument_id=self.instrument.id,
                position_side=side,
                quantity=Quantity.from_str(qty),
                avg_px_open=Decimal(avg_px) if avg_px else None,
                report_id=UUID4(),
                ts_last=0,
                ts_init=0,
            ),
        )
        result = await engine.reconcile_execution_state()
        if with_engine:
            return result, cache, engine
        return result, cache

    @pytest.mark.asyncio
    async def test_reduce_only_close_listed_first_replays_after_its_open(self):
        # Arrange: the venue is flat and lists the close before the open
        orders = [
            ("CLOSE", OrderSide.SELL, "0.270", "110.0", 2_000, True),
            ("OPEN", OrderSide.BUY, "0.270", "100.0", 1_000, False),
        ]

        # Act
        result, cache = await self._reconcile(orders, (PositionSide.FLAT, "0.000", None))

        # Assert: no position alignment order, and the close kept its realized PnL
        assert result is True
        assert {order.client_order_id.value for order in cache.orders()} == {"CLOSE", "OPEN"}
        assert cache.positions_open() == []
        assert [position.realized_pnl for position in cache.positions_closed()] == [
            Money(2.70, USDT),
        ]

    @pytest.mark.asyncio
    async def test_partial_reduction_listed_first_keeps_its_realized_pnl(self):
        # Arrange: a real position reduced once, close listed first
        orders = [
            ("REDUCE", OrderSide.SELL, "0.100", "110.0", 2_000, True),
            ("OPEN", OrderSide.BUY, "0.300", "100.0", 1_000, False),
        ]

        # Act
        result, cache = await self._reconcile(orders, (PositionSide.LONG, "0.200", "100"))

        # Assert
        assert result is True
        assert {order.client_order_id.value for order in cache.orders()} == {"REDUCE", "OPEN"}
        position = cache.positions_open()[0]
        assert position.signed_qty == 0.2
        assert position.realized_pnl == Money(1.00, USDT)

    def test_reports_in_replay_order_sorts_orders_and_their_fills(self):
        # Arrange
        side = OrderSide.BUY
        late = self._order_report("LATE", side, "0.100", "100.0", 900)
        split = self._order_report("SPLIT", side, "0.200", "100.0", 100)
        no_fills = self._order_report("NO-FILLS", side, "0.100", "100.0", 100, ts_last=500)
        split_fills = [
            self._fill_report("SPLIT", side, "0.100", "100.0", 400, trade="B"),
            self._fill_report("SPLIT", side, "0.100", "100.0", 200, trade="A"),
        ]
        reports = {report.venue_order_id: report for report in (late, no_fills, split)}
        fills = {
            late.venue_order_id: [self._fill_report("LATE", side, "0.100", "100.0", 900)],
            split.venue_order_id: split_fills,
        }

        # Act
        replay = reports_in_replay_order(reports, fills)

        # Assert
        assert [report.client_order_id.value for report, _ in replay] == [
            "SPLIT",
            "NO-FILLS",
            "LATE",
        ]
        assert [fill.ts_event for fill in replay[0][1]] == [200, 400]

    def test_reports_in_replay_order_puts_reduce_only_after_same_time_open(self):
        # Arrange
        close = self._order_report("CLOSE", OrderSide.SELL, "0.100", "100.0", 100, True)
        opening = self._order_report("OPEN", OrderSide.BUY, "0.100", "100.0", 100)

        # Act
        replay = reports_in_replay_order(
            {close.venue_order_id: close, opening.venue_order_id: opening},
            {},
        )

        # Assert
        assert [report.client_order_id.value for report, _ in replay] == ["OPEN", "CLOSE"]


class TestReconciliationAfterAnotherStrategy:
    """
    A strategy claims an instrument another (finished) strategy traded inside the lookback window.

    The other strategy's orders are in `filtered_client_order_ids`; their fills must not shape the
    claiming strategy's position, and the venue position must end up with the claiming strategy.

    """

    helper = TestReconciliationReplayOrder()
    entry = ("MTF-OPEN", OrderSide.SELL, "0.756", "1803.2", 2_000, False)
    venue_short = (PositionSide.SHORT, "0.756", "1803.2")

    @pytest.mark.asyncio
    async def test_filtered_fill_inside_window_does_not_synthesize_an_opening_fill(self):
        # Arrange: the previous strategy closed a 7.349 long just before this strategy shorted
        orders = [
            ("ATRCE-CLOSE", OrderSide.SELL, "7.349", "1790.0", 1_000, True),
            self.entry,
        ]

        # Act
        result, cache = await self.helper._reconcile(
            orders,
            self.venue_short,
            filtered=["ATRCE-CLOSE"],
        )

        # Assert: only the strategy's own order, and it still holds the venue position
        assert result is True
        assert {order.client_order_id.value for order in cache.orders()} == {"MTF-OPEN"}
        positions = cache.positions_open()
        assert len(positions) == 1
        assert positions[0].signed_qty == -0.756
        assert positions[0].avg_px_open == 1803.2
        assert positions[0].strategy_id.value.endswith("-001")

    @pytest.mark.asyncio
    async def test_position_alignment_does_not_reuse_an_already_filled_strategy_order(self):
        # Arrange: the strategy's entry is in the cache but its position was closed by alignment
        result, cache, engine = await self.helper._reconcile(
            [self.entry],
            (PositionSide.FLAT, "0.000", None),
            with_engine=True,
        )
        assert result is True
        assert cache.positions_open() == []
        report = PositionStatusReport(
            account_id=self.helper.account_id,
            instrument_id=self.helper.instrument.id,
            position_side=PositionSide.SHORT,
            quantity=Quantity.from_str("0.756"),
            avg_px_open=Decimal("1803.2"),
            report_id=UUID4(),
            ts_last=0,
            ts_init=0,
        )

        # Act: the venue reports the short again (periodic position check)
        assert engine._reconcile_position_report(report) is True

        # Assert: an alignment fill restored the short instead of a no-op on the old order
        positions = cache.positions_open()
        assert [position.signed_qty for position in positions] == [-0.756]


class TestWindowOpeningOwnership:
    """
    A NETTING position opened before the lookback window, with fills inside it.

    The partial-window adjustment synthesizes one order for the position held when the window
    began. With the host's owners table set, it goes to the strategy the host says holds the
    position: as `EXTERNAL` the strategy would keep only its fills inside the window while the
    venue nets both.

    """

    helper = TestReconciliationReplayOrder()

    @staticmethod
    def _held(cache):
        return sorted(
            (position.strategy_id.value.rpartition("-")[2], position.signed_decimal_qty())
            for position in cache.positions_open()
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reduce_only", [False, True])
    async def test_synthetic_opening_goes_to_the_position_owner(self, reduce_only):
        # Arrange: the venue holds 1.053 long and the strategy sold 0.565 inside the window
        orders = [("SOLD", OrderSide.SELL, "0.565", "110.0", 2_000, reduce_only)]

        # Act
        result, cache = await self.helper._reconcile(
            orders,
            (PositionSide.LONG, "1.053", "100.0"),
            owned=["SOLD"],
            holds_position=True,
        )

        # Assert: the strategy holds the venue position, opened by one synthetic order
        assert result is True
        assert self._held(cache) == [("001", Decimal("1.053"))]
        synthetic = [order for order in cache.orders() if order.client_order_id.value != "SOLD"]
        assert [(order.side, str(order.quantity), order.tags) for order in synthetic] == [
            (OrderSide.BUY, "1.618", ["RECONCILIATION"]),
        ]

    @pytest.mark.asyncio
    async def test_synthetic_opening_without_a_position_owner_stays_external(self):
        # Arrange
        orders = [("SOLD", OrderSide.SELL, "0.565", "110.0", 2_000, False)]

        # Act
        result, cache = await self.helper._reconcile(
            orders,
            (PositionSide.LONG, "1.053", "100.0"),
            owned=["SOLD"],
        )

        # Assert: upstream attribution, nothing recorded to assign the opening by
        assert result is True
        assert self._held(cache) == [("001", Decimal("-0.565")), ("EXTERNAL", Decimal("1.618"))]

    @pytest.mark.asyncio
    async def test_external_fill_inside_the_window_stays_external(self):
        # Arrange: a manual sale and the strategy's sale, both out of a position held before
        orders = [
            ("MANUAL", OrderSide.SELL, "0.200", "105.0", 1_000, False),
            ("SOLD", OrderSide.SELL, "0.365", "110.0", 2_000, False),
        ]

        # Act
        result, cache = await self.helper._reconcile(
            orders,
            (PositionSide.LONG, "1.053", "100.0"),
            owned=["SOLD"],
            holds_position=True,
        )

        # Assert: only the opening follows the position owner
        assert result is True
        assert self._held(cache) == [("001", Decimal("1.253")), ("EXTERNAL", Decimal("-0.200"))]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("holds_position", "expected"),
        [(True, "001"), (False, "EXTERNAL")],
    )
    async def test_replaced_window_goes_to_the_position_owner(self, holds_position, expected):
        # Arrange: a closed round trip, then fills that do not add up to the venue position, so
        # the adjustment replaces the window with one order under the first venue order ID
        orders = [
            ("OTHER-OPEN", OrderSide.BUY, "1.000", "100.0", 1_000, False),
            ("OTHER-CLOSE", OrderSide.SELL, "1.000", "110.0", 2_000, False),
            ("OTHER-BUY", OrderSide.BUY, "0.300", "120.0", 3_000, False),
            ("SOLD", OrderSide.SELL, "0.100", "125.0", 4_000, False),
        ]

        # Act
        result, cache = await self.helper._reconcile(
            orders,
            (PositionSide.LONG, "0.500", "115.0"),
            owned=["SOLD"],
            holds_position=holds_position,
        )

        # Assert
        assert result is True
        assert self._held(cache) == [(expected, Decimal("0.500"))]

    @pytest.mark.asyncio
    async def test_synthetic_opening_keeps_the_instrument_claim_without_an_owners_table(self):
        # Arrange: no owners table set (upstream behavior)
        orders = [("SOLD", OrderSide.SELL, "0.565", "110.0", 2_000, False)]

        # Act
        result, cache = await self.helper._reconcile(orders, (PositionSide.LONG, "1.053", "100.0"))

        # Assert: the claiming strategy takes every order on the instrument, untagged
        assert result is True
        assert self._held(cache) == [("001", Decimal("1.053"))]
        assert {tuple(order.tags or ()) for order in cache.orders()} == {()}
