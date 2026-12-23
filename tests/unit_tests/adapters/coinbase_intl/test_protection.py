import json
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path
from importlib.util import find_spec

from nautilus_trader.adapters.coinbase_intl.execution import match_order_label, order_parameters
from nautilus_trader.adapters.coinbase_intl.orders import GroupEdit, amend_parameters, amended_terms_match, protection_parameters
from nautilus_trader.adapters.coinbase_intl.parsing import instrument_from_metadata
from nautilus_trader.adapters.coinbase_intl.protection import ProtectionJournal, report_linkage
from nautilus_trader.common.component import TestClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.messages import ModifyOrder
from nautilus_trader.model.enums import ContingencyType, OrderSide, TimeInForce, TrailingOffsetType, TriggerType
from nautilus_trader.model.identifiers import ClientOrderId, OrderListId, StrategyId, TraderId, VenueOrderId
from nautilus_trader.model.orders import LimitOrder, StopMarketOrder


ROOT = Path(__file__).resolve().parents[4]


class ProtectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        metadata = json.loads((ROOT / "tests/test_data/coinbase_intl/eth.json").read_text())["result"]
        cls.item = instrument_from_metadata(metadata, 0)

    def setUp(self):
        self.factory = OrderFactory(TraderId("TEST-001"), StrategyId("PROTECTION-001"), TestClock())
        self.fields = dict(instrument_id=self.item.id, order_side=OrderSide.SELL,
                           quantity=self.item.make_qty(0.010), time_in_force=TimeInForce.GTC, reduce_only=True)

    def test_stop_market_matches_recorded_trigger_terms(self):
        row = json.loads((ROOT / "crates/adapters/deribit/test_data/ws_order_stop_market_response.json").read_text())["result"]["order"]
        order = self.factory.stop_market(**self.fields, trigger_price=self.item.make_price(row["trigger_price"]),
                                         trigger_type=TriggerType.MARK_PRICE)
        params = order_parameters(order, self.item)
        self.assertIsInstance(params, dict)
        for key in ("instrument_name", "amount", "reduce_only", "time_in_force", "trigger", "trigger_price"):
            self.assertEqual(params[key], row[key])
        self.assertEqual(params["type"], row["order_type"])
        self.assertNotIn("price", params)

    def test_trigger_order_types_preserve_the_limit_and_source(self):
        price = self.item.make_price(2228.0)
        for method, kind, priced in (("stop_limit", "stop_limit", True), ("market_if_touched", "take_market", False),
                                      ("limit_if_touched", "take_limit", True)):
            with self.subTest(kind=kind):
                limit = {"price": self.item.make_price(2227.0), "post_only": True} if priced else {}
                order = getattr(self.factory, method)(**self.fields, trigger_price=price,
                                                      trigger_type=TriggerType.INDEX_PRICE, **limit)
                params = order_parameters(order, self.item)
                self.assertIsInstance(params, dict)
                self.assertEqual((params["type"], params["trigger"], params["trigger_price"]), (kind, "index_price", 2228.0))
                self.assertEqual(params.get("price"), 2227.0 if priced else None)
                if priced:
                    self.assertTrue(params["post_only"] and params["reject_post_only"])

    def test_trailing_stop_preserves_price_distance_and_rejects_an_unmapped_unit(self):
        for unit in (TrailingOffsetType.PRICE, TrailingOffsetType.BASIS_POINTS):
            order = self.factory.trailing_stop_market(**self.fields, trailing_offset=Decimal("2.50"),
                                                      trailing_offset_type=unit, trigger_type=TriggerType.LAST_PRICE)
            params = order_parameters(order, self.item)
            if unit == TrailingOffsetType.PRICE:
                self.assertIsInstance(params, dict)
                self.assertEqual((params["type"], params["trigger_offset"], params["trigger"]),
                                 ("trailing_stop", 2.5, "last_price"))
            else:
                self.assertIsInstance(params, str)

    def pair(self, kind=ContingencyType.OUO, stop_label="protection-stop"):
        left, right = ClientOrderId("protection-limit"), ClientOrderId(stop_label)
        common = dict(**self.fields, trader_id=TraderId("TEST-001"), strategy_id=StrategyId("PROTECTION-001"),
                      ts_init=0, order_list_id=OrderListId("protection-pair"), contingency_type=kind)
        limit = LimitOrder(**common, client_order_id=left, linked_order_ids=[right], init_id=UUID4(),
                           price=self.item.make_price(2980.00), post_only=True)
        stop = StopMarketOrder(**common, client_order_id=right, linked_order_ids=[left], init_id=UUID4(),
                               trigger_price=self.item.make_price(2228.00), trigger_type=TriggerType.MARK_PRICE)
        return limit, stop

    def test_two_real_orders_form_one_exchange_request_with_independent_labels(self):
        for kind, fill_condition in ((ContingencyType.OUO, "incremental"), (ContingencyType.OCO, "first_hit")):
            limit, stop = self.pair(kind)
            for legs in ((limit, stop), (stop, limit)):
                primary, secondary, rpc = protection_parameters(*legs, self.item)
                self.assertIs(primary, limit)
                self.assertIs(secondary, stop)
                self.assertEqual((rpc["linked_order_type"], rpc["trigger_fill_condition"]),
                                 ("one_cancels_other", fill_condition))
                self.assertEqual((rpc["label"], rpc["type"], rpc["price"], rpc["amount"]),
                                 (str(limit.client_order_id), "limit", 2980.0, 0.010))
                self.assertTrue(rpc["post_only"] and rpc["reject_post_only"] and rpc["reduce_only"])
                self.assertEqual(rpc["otoco_config"], [{
                    "amount": 0.010, "direction": "sell", "label": str(stop.client_order_id),
                    "reduce_only": True, "type": "stop_market", "time_in_force": "good_til_cancelled",
                    "trigger": "mark_price", "trigger_price": 2228.0,
                }])
            self.assertIsInstance(order_parameters(stop, self.item), str)
            self.assertIsInstance(protection_parameters(stop, stop, self.item), str)

    def test_venue_confirmed_remaining_quantity_cannot_be_reduced_twice(self):
        limit, stop = self.pair()
        for leg, confirmed_total in ((stop, Decimal("0.006")), (limit, Decimal("0.010"))):
            venue = VenueOrderId("known-protection")
            change = ModifyOrder(leg.trader_id, leg.strategy_id, leg.instrument_id, leg.client_order_id, venue,
                                 self.item.make_qty(0.006), None, None, UUID4(), 1)
            result = amend_parameters(leg, self.item, venue, change, confirmed_total, protected_total=confirmed_total)
            if leg is stop:
                self.assertIs(result, GroupEdit.CONFIRMED)
                resize = amend_parameters(leg, self.item, venue, change, Decimal("0.010"), protected_total=confirmed_total)
                self.assertIs(resize, GroupEdit.AWAITING_VENUE)
            else:
                self.assertIn("maintained by the exchange", result)
        row = json.loads((ROOT / "crates/adapters/deribit/test_data/ws_order_stop_market_response.json").read_text())["result"]["order"]
        change = ModifyOrder(stop.trader_id, stop.strategy_id, stop.instrument_id, stop.client_order_id, venue,
                             None, None, self.item.make_price(row["trigger_price"]), UUID4(), 1)
        params = amend_parameters(stop, self.item, venue, change, Decimal(str(row["amount"])))
        self.assertTrue(amended_terms_match(row, params))
        self.assertNotIn("price", params)
        size_only = ModifyOrder(stop.trader_id, stop.strategy_id, stop.instrument_id, stop.client_order_id, venue,
                                self.item.make_qty(0.005), None, None, UUID4(), 2)
        params = amend_parameters(stop, self.item, venue, size_only, Decimal(str(row["amount"])), current=row)
        self.assertEqual(params["trigger_price"], row["trigger_price"])
        trail = self.factory.trailing_stop_market(**self.fields, trailing_offset=Decimal("2.50"))
        params = amend_parameters(trail, self.item, venue, size_only, Decimal("0.010"))
        self.assertEqual(params["trigger_offset"], 2.50)

    def test_pair_identity_survives_restart_without_a_second_submission(self):
        import sqlite3
        limit, stop = self.pair()
        _, _, rpc = protection_parameters(limit, stop, self.item)
        child = {**rpc["otoco_config"][0], "instrument_name": rpc["instrument_name"]}
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "orders.sqlite3"
            book = ProtectionJournal(path, "isolated-account")
            book.remember(((limit, rpc), (stop, child)))
            book.close()
            book = ProtectionJournal(path, "isolated-account")
            self.addCleanup(book.close)
            self.assertEqual(set(book.unconfirmed()), {limit.client_order_id, stop.client_order_id})
            record = book.get(stop.client_order_id)
            self.assertEqual(record["links"], [str(limit.client_order_id)])
            self.assertEqual(report_linkage(record), {})
            with self.assertRaises(sqlite3.IntegrityError):
                book.remember(((limit, rpc), (stop, child)))
            other = ProtectionJournal(path, "other-account")
            self.addCleanup(other.close)
            self.assertIsNone(other.get(stop.client_order_id))

    def test_trigger_label_recovery_requires_matching_trigger_terms(self):
        row = json.loads((ROOT / "crates/adapters/deribit/test_data/ws_order_stop_market_response.json").read_text())["result"]["order"]
        expected = {"order_type": "STOP_MARKET", "side": "SELL", "quantity": "0.010",
                    "trigger_price": "2228", "trigger": "mark_price", "created_ms": row["creation_timestamp"]}
        self.assertEqual(match_order_label([row], row["instrument_name"], row["label"], expected), row)
        with self.assertRaisesRegex(ValueError, "trigger"):
            match_order_label([row], row["instrument_name"], row["label"], {**expected, "trigger": "index_price"})

    def test_recorded_stop_ack_is_recoverable_by_venue_id_after_reopen(self):
        row = json.loads((ROOT / "crates/adapters/deribit/test_data/ws_order_stop_market_response.json").read_text())["result"]["order"]
        stop = self.factory.stop_market(**self.fields, trigger_price=self.item.make_price(row["trigger_price"]),
                                        client_order_id=ClientOrderId(row["label"]), trigger_type=TriggerType.MARK_PRICE)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "orders.sqlite3"
            book = ProtectionJournal(path, "isolated-account")
            book.remember(((stop, order_parameters(stop, self.item)),))
            book.bind(book.get(stop.client_order_id), row)
            book.close()
            book = ProtectionJournal(path, "isolated-account")
            self.addCleanup(book.close)
            self.assertEqual(book.client_for(row["order_id"]), stop.client_order_id)
            self.assertEqual(book.unconfirmed(), [])
            self.assertEqual(book.get(stop.client_order_id)["last_trigger"]["trigger_price"], row["trigger_price"])
            # 回放同一真实回执与一个隔离的后续修改，验证晚到的旧消息不会回写价格或父编号。
            next_price = {**row, "trigger_price": row["trigger_price"] + 1, "last_update_timestamp": row["last_update_timestamp"] + 1}
            book.bind(book.get(stop.client_order_id), next_price)
            child = {**next_price, "order_id": "local-replay-executed", "trigger_order_id": row["order_id"],
                     "order_type": "market", "last_update_timestamp": row["last_update_timestamp"] + 2}
            book.bind(book.get(stop.client_order_id), child)
            book.bind(book.get(stop.client_order_id), row)
            saved = book.get(stop.client_order_id)
            self.assertEqual((saved["venue_id"], saved["trigger_id"], saved["last_trigger"]["trigger_price"]),
                             (child["order_id"], row["order_id"], next_price["trigger_price"]))

    @unittest.skipUnless(find_spec("coinbase") is not None, "requires the Coinbase Global Derivatives SDK")
    def test_adapter_sends_one_real_sdk_frame_after_both_legs_reach_execution(self):
        import asyncio
        import threading
        from coinbase.deribit import DeribitRetailWSClient
        from websockets.sync.server import serve
        from nautilus_trader.adapters.coinbase_intl.config import CoinbaseIntlExecClientConfig
        from nautilus_trader.adapters.coinbase_intl.execution import CoinbaseIntlExecutionClient
        from nautilus_trader.adapters.coinbase_intl.providers import CoinbaseIntlInstrumentProvider
        from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseRest
        from nautilus_trader.backtest.engine import BacktestEngine, BacktestEngineConfig
        from nautilus_trader.config import LoggingConfig
        from nautilus_trader.model.identifiers import AccountId

        frames = []

        def capture(socket):
            for data in socket:
                frame = json.loads(data)
                frames.append(frame)
                # 本机仅记录请求，不产生交易回执或成交。
                socket.send(json.dumps({"jsonrpc": "2.0", "id": frame["id"],
                                        "error": {"code": -32601, "message": "No trading methods on the offline recorder"}}))

        async def submit(sdk, folder):
            engine = BacktestEngine(BacktestEngineConfig(logging=LoggingConfig(bypass_logging=True)))
            self.addCleanup(engine.dispose)
            provider = CoinbaseIntlInstrumentProvider(CoinbaseRest(api_key=None, api_secret=None))
            provider.add(self.item)
            client = CoinbaseIntlExecutionClient(asyncio.get_running_loop(), provider, None, CoinbaseIntlExecClientConfig(),
                                                 engine.kernel.msgbus, engine.cache, engine.kernel.clock)
            client._set_account_id(AccountId("COINBASE_INTL-OFFLINE"))
            client._protection = ProtectionJournal(Path(folder) / "orders.sqlite3", client.account_id)
            self.addCleanup(client._protection.close)
            client._stream.client = sdk
            captured = ROOT / "crates/adapters/deribit/test_data"
            pending_row = json.loads((captured / "ws_order_stop_market_response.json").read_text())["result"]["order"]
            unrelated = json.loads((captured / "ws_order_buy_response.json").read_text())["result"]["order"]
            limit, stop = self.pair(stop_label=pending_row["label"])
            for order in (limit, stop):
                engine.cache.add_order(order)
            client._collect_protection(stop, self.item)
            client._collect_protection(stop, self.item)
            self.assertEqual(len(client._writes), 0)
            client._collect_protection(limit, self.item)
            self.assertEqual(len(client._writes), 1)
            await asyncio.gather(*tuple(client._writes), return_exceptions=True)
            self.assertEqual(set(client._protection.unconfirmed()), {limit.client_order_id, stop.client_order_id})
            self.assertEqual(len(frames), 1)
            self.assertEqual(frames[0]["method"], "private/sell")
            self.assertEqual(frames[0]["params"], protection_parameters(limit, stop, self.item)[2])
            self.assertEqual(list(client._order_rows([pending_row, unrelated])), [(unrelated, None)])
            self.assertTrue(client._awaiting_owner(pending_row))
            await client._rest.close()
            await client._balance_rest.close()
            await provider.client.close()

        with tempfile.TemporaryDirectory() as folder, serve(capture, "127.0.0.1", 0) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            url = f"ws://127.0.0.1:{server.socket.getsockname()[1]}"
            with DeribitRetailWSClient(api_key=None, api_secret=None, url=url, timeout=5) as sdk:
                asyncio.run(submit(sdk, folder))
            server.shutdown()
            thread.join(timeout=5)
