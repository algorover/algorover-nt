import asyncio
import json
import unittest
from importlib.util import find_spec
from pathlib import Path

from nautilus_trader.adapters.coinbase_intl.config import CoinbaseIntlExecClientConfig
from nautilus_trader.adapters.coinbase_intl.execution import CoinbaseIntlExecutionClient
from nautilus_trader.adapters.coinbase_intl.parsing import instrument_from_metadata
from nautilus_trader.adapters.coinbase_intl.providers import CoinbaseIntlInstrumentProvider
from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseRest
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.config import StrategyConfig
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.live.execution_engine import LiveExecutionEngine
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, TraderId, VenueOrderId
from nautilus_trader.portfolio.portfolio import Portfolio
from nautilus_trader.trading.strategy import Strategy


ROOT = Path(__file__).resolve().parents[4]


@unittest.skipUnless(find_spec("coinbase") is not None, "requires the Coinbase Global Derivatives SDK")
class StartupReconciliationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.clock = LiveClock()
        trader = TraderId("TEST-001")
        bus = MessageBus(trader_id=trader, clock=self.clock)
        self.cache = Cache()
        loop = asyncio.get_running_loop()
        self.engine = LiveExecutionEngine(loop=loop, msgbus=bus, cache=self.cache, clock=self.clock)
        self.strategy = Strategy(StrategyConfig(order_id_tag="GRID", oms_type="NETTING"))
        self.strategy.register(trader_id=trader, portfolio=Portfolio(msgbus=bus, cache=self.cache, clock=self.clock),
                               msgbus=bus, cache=self.cache, clock=self.clock)
        self.engine.register_oms_type(self.strategy)
        self.item = instrument_from_metadata(json.loads(
            (ROOT / "tests/test_data/coinbase_intl/eth.json").read_text())["result"], 0)
        self.cache.add_instrument(self.item)
        provider = CoinbaseIntlInstrumentProvider(CoinbaseRest(api_key=None, api_secret=None))
        provider.add(self.item)
        self.client = CoinbaseIntlExecutionClient(loop, provider, None, CoinbaseIntlExecClientConfig(), bus, self.cache, self.clock)
        self.client._set_account_id(AccountId("COINBASE_INTL-OFFLINE"))
        self.engine.register_client(self.client)
        self.addAsyncCleanup(provider.client.close)
        self.addAsyncCleanup(self.client._balance_rest.close)
        self.addAsyncCleanup(self.client._rest.close)
        self.row = json.loads((ROOT / "crates/adapters/deribit/test_data/ws_order_buy_response.json").read_text())["result"]["order"]

    def replay(self, row):
        client = self.client._client_for(row)
        mass = ExecutionMassStatus(self.client.id, self.client.account_id, self.item.id.venue, UUID4(), self.clock.timestamp_ns())
        mass.add_order_reports([self.client._report(row, self.item, client)])
        self.assertTrue(self.engine._reconcile_execution_mass_status(mass))
        return self.cache.client_order_id(VenueOrderId(row["order_id"]))

    async def test_external_label_survives_two_mass_reports_without_becoming_a_local_order(self):
        self.engine.set_reconciliation_owners({}, {}, {})
        temporary = self.replay(self.row)
        self.assertNotEqual(str(temporary), self.row["label"])
        external = self.cache.order(temporary)
        self.assertEqual(external.tags, ["VENUE"])
        self.assertEqual(self.replay(self.row), temporary)
        self.assertEqual(str(self.cache.order(temporary).strategy_id), "EXTERNAL")

    async def test_private_changes_wait_for_managed_startup_history(self):
        self.client.configure_startup_reconciliation([])
        self.client._notification(self.client._private_channels[0], {"orders": [self.row]})
        self.assertTrue(self.client._change.is_set())
        self.assertFalse(self.client.opening_health_ok())
        self.assertEqual(self.client._changed_orders, {})
        self.assertEqual(self.cache.orders(), [])

    async def test_journal_recovers_the_original_order_before_the_first_report(self):
        owner = ClientOrderId(self.row["label"])
        venue_id = VenueOrderId(self.row["order_id"])
        self.engine.set_reconciliation_owners({owner: self.strategy.id}, {venue_id: self.strategy.id}, {})
        identity = {
            "instrument_id": str(self.item.id), "side": "BUY",
            "client_order_id": str(owner), "venue_order_id": str(venue_id),
        }
        with self.assertRaisesRegex(ValueError, "Conflicting Coinbase journal"):
            self.client.configure_startup_reconciliation([identity, {**identity, "client_order_id": "another"}])
        self.client.configure_startup_reconciliation([identity])
        self.assertEqual(self.replay(self.row), owner)
        await self.client.complete_startup_reconciliation()
        self.assertEqual(self.replay({**self.row, "label": ""}), owner)
        self.assertEqual(len(self.cache.orders()), 1)
        with self.assertRaisesRegex(ValueError, "owner label"):
            self.client._client_for({**self.row, "label": "different-owner"})
        for changed in ({"instrument_name": "BTC_USDC-PERPETUAL"}, {"direction": "sell"}):
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, "instrument or side"):
                self.client._client_for({**self.row, **changed})
