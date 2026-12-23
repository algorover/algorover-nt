from decimal import Decimal
import asyncio
from pathlib import Path
import tempfile
import time
import unittest

from nautilus_trader.adapters.htx.algo import AlgoJournal, _v5, algo_id, parts
from nautilus_trader.adapters.htx.config import protocol
from nautilus_trader.adapters.htx.config import HtxExecClientConfig
from nautilus_trader.adapters.htx.execution import HtxExecutionClient
from nautilus_trader.adapters.htx.order_ids import OrderIdentities
from nautilus_trader.adapters.htx.orders import leg_terms, pair_error, terms_error
from nautilus_trader.adapters.htx.providers import HtxInstrumentProvider, instrument
from nautilus_trader.cache.cache import Cache
from nautilus_trader.common.component import MessageBus, TestClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.model.enums import ContingencyType, OrderSide, TrailingOffsetType, TriggerType
from nautilus_trader.model.identifiers import ClientOrderId, OrderListId, StrategyId, TraderId
from nautilus_trader.model.orders import LimitOrder, StopMarketOrder
from test_market_data import BTC, BTC_V5


class ConditionalOrderTests(unittest.TestCase):
    def setUp(self):
        self.demo = protocol("DEMO")
        self.live = protocol("LIVE")
        self.item = instrument(self.demo, BTC, self.demo.market(BTC))
        self.factory = OrderFactory(TraderId("HTX-001"), StrategyId("Guard-001"), TestClock())
        self.args = (self.item.id, OrderSide.SELL, self.item.min_quantity)
        self.price = self.item.make_price(Decimal("11000"))

    def test_four_native_protection_orders_choose_the_right_child_and_protocol(self):
        factory, args, price = self.factory, self.args, self.price
        orders = [
            (factory.stop_market(*args, price, reduce_only=True), "sl", None),
            (factory.stop_limit(*args, price, price, reduce_only=True), "sl", str(price)),
            (factory.market_if_touched(*args, price, reduce_only=True), "tp", None),
            (factory.limit_if_touched(*args, price, price, reduce_only=True), "tp", str(price)),
        ]
        for order, role, limit in orders:
            with self.subTest(order=order.order_type.name):
                self.assertIsNone(terms_error(order, self.item))
                legs = [leg_terms(order, self.item)]
                v6 = self.demo.algo_body(BTC["instId"], "3", legs)
                v5 = self.live.algo_body(BTC_V5["contract_code"], "3", legs)
                self.assertEqual((v6["algoOrdType"], v6["sz"], v6[role+"OrdPx"], v6[role+"TrigPx"]),
                                 ("conditional", "1", limit or "-1", str(price)))
                self.assertTrue(v6["reduceOnly"])
                self.assertEqual((v5["type"], v5["volume"], v5[role+"_type"], v5.get(role+"_order_price")),
                                 (role, "1", "limit" if limit else "market", limit))
                self.assertEqual(v5[role+"_trigger_price"], str(price))
                self.assertEqual((v5["contract_code"], v5["position_side"]), ("BTC-USDT", "both"))

    def test_v6_trailing_units_and_negative_cases(self):
        for mode, amount, field, expected in (
            (TrailingOffsetType.PRICE, "1.2", "callbackSpread", "1.2"),
            (TrailingOffsetType.BASIS_POINTS, "25", "callbackRatio", "0.0025"),
        ):
            order = self.factory.trailing_stop_market(*self.args, Decimal(amount), activation_price=self.price,
                                                      trailing_offset_type=mode, reduce_only=True)
            self.assertIsNone(terms_error(order, self.item))
            body = self.demo.algo_body(BTC["instId"], "5", [leg_terms(order, self.item)])
            self.assertEqual((body["algoOrdType"], body["activePx"], body[field]), ("trailing_stop", str(self.price), expected))
        opening = self.factory.stop_market(*self.args, self.price)
        self.assertIn("reduce-only", terms_error(opening, self.item))
        live = instrument(self.live, BTC_V5, self.live.market(BTC_V5))
        self.assertIn("reduce-only", terms_error(opening, live))
        closing = self.factory.stop_market(live.id, OrderSide.SELL, live.min_quantity, self.price, reduce_only=True)
        self.assertIsNone(terms_error(closing, live))

    def pair(self, condition):
        ids = [ClientOrderId("take"), ClientOrderId("stop")]
        common = dict(trader_id=self.factory.trader_id, strategy_id=self.factory.strategy_id, instrument_id=self.item.id,
                      order_side=OrderSide.SELL, quantity=self.item.min_quantity, reduce_only=True,
                      order_list_id=OrderListId("protect"), contingency_type=condition, ts_init=0)
        return (LimitOrder(**common, client_order_id=ids[0], linked_order_ids=[ids[1]], init_id=UUID4(), price=self.price),
                StopMarketOrder(**common, client_order_id=ids[1], linked_order_ids=[ids[0]], init_id=UUID4(),
                                trigger_price=self.item.make_price(Decimal("10000")), trigger_type=TriggerType.LAST_PRICE))

    def test_reciprocal_oco_is_one_request_and_ouo_is_refused(self):
        pair = self.pair(ContingencyType.OCO)
        self.assertIsNone(pair_error(*pair, self.item))
        body = self.demo.algo_body(BTC["instId"], "11", [leg_terms(order, self.item) for order in pair])
        self.assertEqual((body["algoOrdType"], body["slOrdPx"], body["tpOrdKind"], body["tpOrdPx"]),
                         ("oco", "-1", "limit", str(self.price)))
        self.assertNotIn("tpTrigPx", body)
        self.assertIsNotNone(pair_error(*self.pair(ContingencyType.OUO), self.item))

    def test_journal_reopens_and_keeps_exchange_ids_account_scoped(self):
        legs = [leg_terms(order, self.item) for order in self.pair(ContingencyType.OCO)]
        # V5 历史接口的官方样例包含这两个不同的真实格式编号。
        exchange_row = {"algo_id":"1451163482782412800", "relation_order_id":"1451163539788017664",
                        "type":"trigger", "volume":"1", "created_time":"1766025935609", "updated_time":"1766025992991"}
        parent, _, _, children, *_ = _v5(exchange_row)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "htx.sqlite3"
            first = AlgoJournal(path, "demo-account")
            key = first.remember(legs)
            first.bind_receipts(key, [parent])
            first.bind_child(parent, "sl", children[0], str(self.item.id), "sell")
            first.db.close()
            second = AlgoJournal(path, "demo-account")
            self.addCleanup(second.db.close)
            self.assertEqual(second.observe(parent, "")["sl"]["client"], "stop")
            self.assertEqual(second.child_for(parent, "sl"), children[0])
            self.assertEqual({row["client"] for row in second.awaiting_before(time.time_ns())}, {"take", "stop"})
            second.settle("take")
            self.assertEqual([row["client"] for row in second.awaiting_before(time.time_ns())], ["stop"])
            with self.assertRaisesRegex(ValueError, "different request"):
                second.bind_receipts(key, [children[0]])
            self.assertEqual(parts(algo_id(parent, "sl")), (parent, "sl"))
            with self.assertRaisesRegex(ValueError, "conflict"):
                second.bind_child(parent, "tp", children[0], str(self.item.id), "sell")
            other = AlgoJournal(path, "another-account")
            self.addCleanup(other.db.close)
            self.assertIsNone(other.child(children[0]))
            self.assertFalse(other.observe(parent, key))

    def test_confirmed_ordinary_id_cannot_claim_another_market_or_side(self):
        ids = OrderIdentities()
        ids.bind("original", "130470068470087861", self.item.id, "sell")
        self.assertEqual(str(ids.resolve("130470068470087861", None, self.item.id, "sell")), "original")
        with self.assertRaisesRegex(ValueError, "side"):
            ids.resolve("130470068470087861", None, self.item.id, "buy")

    def test_external_trigger_is_visible_as_working_without_becoming_a_strategy_order(self):
        # HTX V6 orders-algo 官方推送示例，保留本接口使用的原始字段。
        row = {"algoOrdType": "trigger", "algoId": "140585060061381036", "algoClOrdId": "140585060061381036",
               "instType": "PERP", "instId": "BTC-USDT-PERP", "tdMode": "cross", "posSide": "net",
               "side": "buy", "sz": "1", "reduceOnly": False, "trigPx": "20000", "trigOrdPx": "-1",
               "trigPxType": "last", "state": "active", "ordList": [], "cTime": "1783585474585496",
               "uTime": "1783585474628837"}

        async def read():
            clock = TestClock()
            provider = HtxInstrumentProvider(self.demo)
            provider.add(self.item)
            executor = HtxExecutionClient(asyncio.get_running_loop(), "HTX", HtxExecClientConfig(environment="DEMO"),
                                          provider, MessageBus(TraderId("HTX-001"), clock), Cache(), clock)
            executor.algos = AlgoJournal(":memory:", "demo-account")
            self.addCleanup(executor.algos.db.close)
            observed = {}
            self.assertEqual(await executor._project_algos([row], {}, observed), {})
            view = observed[row["algoId"]]
            self.assertEqual(view.instrument_id, self.item.id)
            self.assertIsNone(view.client_order_id)
            self.assertEqual(view.quantity, self.item.min_quantity)
            self.assertIsNone(executor.algos.request_for(row["algoId"]))

        asyncio.run(read())

    def test_v6_refuses_an_expired_algo_window_before_private_io(self):
        with self.assertRaisesRegex(ValueError, "90 days"):
            asyncio.run(self.demo.algo_orders(BTC["instId"], (0, 1)))
