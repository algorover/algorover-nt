import asyncio
import unittest
from datetime import timedelta
from dataclasses import replace
from decimal import Decimal

from nautilus_trader.adapters.htx.config import protocol
from nautilus_trader.adapters.htx.execution import HtxExecutionClient, check_mode
from nautilus_trader.adapters.htx.order_ids import Intent, OrderIdentities, account_fingerprint, wire_id
from nautilus_trader.adapters.htx.providers import instrument
from nautilus_trader.adapters.htx.reports import fill_report
from nautilus_trader.adapters.htx.transport import page_cursor, report_rows
from nautilus_trader.model.identifiers import AccountId
from test_market_data import BTC


class RecoveryTests(unittest.TestCase):
    def test_empty_positions_require_a_list_and_full_pages_an_older_cursor(self):
        self.assertEqual(report_rows([], "positions"), [])
        for invalid in (None, {}, "", [None]):
            with self.subTest(response=invalid), self.assertRaisesRegex(ValueError, "positions"):
                report_rows(invalid, "positions")
        current = "130470068470087861"
        self.assertEqual(page_cursor(current, None), current)
        for invalid in (None, "", False, "None", "0", current, str(int(current) + 1)):
            with self.subTest(cursor=invalid), self.assertRaisesRegex(ValueError, "cursor"):
                page_cursor(invalid, current)

    def test_fill_history_refuses_the_uncovered_interval_in_each_environment(self):
        from nautilus_trader.adapters.htx.execution import DAY_NS, require_fill_window

        for mode in ("DEMO", "LIVE"):
            days = protocol(mode).fill_days
            now = 200 * DAY_NS
            earliest = now - days * DAY_NS
            require_fill_window(earliest, now, now, days)
            with self.assertRaisesRegex(ValueError, f"{earliest - 1}.*{earliest}"):
                require_fill_window(earliest - 1, now, now, days)
            with self.assertRaises(ValueError):
                require_fill_window(now, earliest, now, days)

    def test_native_report_entry_points_refuse_unavailable_history_before_querying(self):
        from nautilus_trader.adapters.htx.config import HtxExecClientConfig
        from nautilus_trader.adapters.htx.providers import HtxInstrumentProvider
        from nautilus_trader.cache.cache import Cache
        from nautilus_trader.common.component import LiveClock, MessageBus
        from nautilus_trader.core.uuid import UUID4
        from nautilus_trader.execution.messages import GenerateFillReports
        from nautilus_trader.model.identifiers import TraderId

        async def verify(mode):
            api = protocol(mode)
            clock = LiveClock()
            client = HtxExecutionClient(asyncio.get_running_loop(), "HTX", HtxExecClientConfig(environment=mode),
                                        HtxInstrumentProvider(api), MessageBus(TraderId("HTX-001"), clock), Cache(), clock)
            end = clock.utc_now()
            command = GenerateFillReports(instrument_id=None, venue_order_id=None, start=end - timedelta(days=365),
                                          end=end, command_id=UUID4(), ts_init=clock.timestamp_ns())
            with self.assertRaisesRegex(ValueError, "missing verifiable fill history"):
                await client.generate_fill_reports(command)
            with self.assertRaisesRegex(ValueError, "missing verifiable fill history"):
                await client.generate_mass_status(lookback_mins=365 * 1440)

        for mode in ("DEMO", "LIVE"):
            with self.subTest(mode=mode):
                asyncio.run(verify(mode))

    def test_wire_identity_after_restart_and_conflicting_order(self):
        intent = Intent("O-20261124-031743-001-000-3", "BTC-USDT-PERP.HTX", "buy", Decimal("0.001"),
                        1795490263861000000, "MARKET", None)
        first, restored = OrderIdentities(), OrderIdentities()
        self.assertEqual(first.add(intent), restored.add(intent))
        self.assertEqual(first.add(replace(intent, created_ns=intent.created_ns - 1_000_000)), wire_id(intent.client_id))
        with self.assertRaisesRegex(ValueError, "original terms"):
            first.add(replace(intent, side="sell"))
        key = wire_id(intent.client_id)
        self.assertTrue(1 <= int(key) <= 2**63 - 1)
        with self.assertRaisesRegex(ValueError, "different order terms"):
            restored.resolve("130470068470087861", key, intent.instrument, "sell", intent.quantity, intent.created_ns, "MARKET")
        owner = restored.resolve("130470068470087861", key, intent.instrument, "buy", intent.quantity, intent.created_ns, "MARKET")
        self.assertEqual(str(owner), intent.client_id)
        with self.assertRaisesRegex(ValueError, "conflicting exchange"):
            restored.bind("another-order", "130470068470087861")
        self.assertIsNone(restored.resolve("123", "12", intent.instrument, "buy"))

    def test_rest_fill_is_stable_across_queries_and_accounts_are_distinct(self):
        # 火币 V6 Get Fill Details 官方示例。
        row = {"instId": "BTC-USDT-PERP", "tradeId": "2624", "ordId": "130470068470087861",
               "clOrdId": "netcloseShortTest2", "fillPx": "11000", "fillSz": "1", "side": "buy",
               "execType": "T", "fee": "-0.0066", "feeCcy": "USDT", "fillTime": "1782440256868000"}
        api = protocol("DEMO")
        item = instrument(api, BTC, api.market(BTC))
        account = AccountId("HTX-demo-413675231")
        fills = [fill_report(row, item, account, "413675231", OrderIdentities(), ts) for ts in (1, 2)]
        self.assertEqual(len(HtxExecutionClient._unique(fills)), 1)
        self.assertEqual(len(str(fills[0].trade_id)), 36)
        self.assertEqual((fills[0].commission.as_decimal(), fills[0].last_qty.as_decimal()), (Decimal("0.0066"), Decimal("0.001")))
        self.assertEqual(fills[0].ts_event, 1782440256868000000)
        self.assertNotEqual(account_fingerprint("demo", "413675231"), account_fingerprint("live", "413675231"))

    def test_position_mode_matches_real_account_configuration(self):
        with self.assertRaisesRegex(ValueError, "account_mode_unsupported"):
            check_mode("demo", "10", "")
        with self.assertRaisesRegex(ValueError, "position_mode_unsupported"):
            check_mode("demo", "11", "long_short_mode")
        check_mode("demo", "11", "net_mode")
        check_mode("live", "2", "single_side")
