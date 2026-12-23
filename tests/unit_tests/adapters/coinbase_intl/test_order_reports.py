import json
import unittest
from importlib.util import find_spec
from pathlib import Path

from nautilus_trader.adapters.coinbase_intl.execution import match_order_label, order_parameters
from nautilus_trader.adapters.coinbase_intl.parsing import instrument_from_metadata
from nautilus_trader.adapters.coinbase_intl.reports import order_report
from nautilus_trader.common.component import TestClock
from nautilus_trader.common.factories import OrderFactory
from nautilus_trader.model.enums import OrderSide, OrderStatus, OrderType, TimeInForce
from nautilus_trader.model.identifiers import AccountId, ClientOrderId, StrategyId, TraderId

ROOT = Path(__file__).resolve().parents[4]
PUBLIC = ROOT / "tests" / "test_data" / "coinbase_intl"
PROTOCOL = ROOT / "crates" / "adapters" / "deribit" / "test_data"


class CoinbaseProtocolTests(unittest.TestCase):
    @unittest.skipUnless(find_spec("coinbase") is not None, "Coinbase SDK is not installed")
    def test_sdk_write_responses_preserve_recorded_order_and_fills(self):
        from coinbase.deribit._generated.models import PrivateBuyAndSellResponse, PrivateCancelResponse, PrivateEditResponse

        for action, model in (("buy", PrivateBuyAndSellResponse), ("sell", PrivateBuyAndSellResponse),
                              ("edit", PrivateEditResponse), ("cancel", PrivateCancelResponse)):
            with self.subTest(action=action):
                response = json.loads((PROTOCOL / f"ws_order_{action}_response.json").read_text())
                self.assertEqual(model(response).to_dict()["result"], response["result"])

    @classmethod
    def setUpClass(cls):
        cls.item = instrument_from_metadata(json.loads((PUBLIC / "eth.json").read_text())["result"], 0)

    def test_nautilus_limit_parameters_preserve_quantity_price_and_flags(self):
        factory = OrderFactory(TraderId("CB-001"), StrategyId("TEST-001"), TestClock())
        order = factory.limit(self.item.id, OrderSide.BUY, self.item.make_qty(0.001),
                              self.item.make_price(2973.55), time_in_force=TimeInForce.GTC,
                              post_only=True, reduce_only=True)
        params = order_parameters(order, self.item)
        self.assertEqual((params["instrument_name"], params["amount"], params["price"]),
                         ("ETH_USDC-PERPETUAL", 0.001, 2973.55))
        self.assertEqual(params["label"], str(order.client_order_id))
        self.assertTrue(params["reduce_only"] and params["post_only"] and params["reject_post_only"])

    def test_exchange_protocol_captures_keep_one_order_id_across_open_and_cancel(self):
        # 这两条原始记录来自 Deribit 协议的实际交易样本，不能当作 Coinbase 私有实测。
        opened = json.loads((PROTOCOL / "ws_order_buy_response.json").read_text())["result"]["order"]
        canceled = json.loads((PROTOCOL / "ws_order_cancel_response.json").read_text())["result"]
        for row, state in ((opened, OrderStatus.ACCEPTED), (canceled, OrderStatus.CANCELED)):
            report = order_report(row, self.item, AccountId("COINBASE_INTL-1"), ClientOrderId(row["label"]), 1)
            self.assertEqual((str(report.venue_order_id), str(report.instrument_id)),
                             ("USDC-104819327443", "ETH_USDC-PERPETUAL.COINBASE_INTL"))
            self.assertEqual((report.order_type, report.order_status, report.order_side),
                             (OrderType.LIMIT, state, OrderSide.BUY))
            self.assertEqual(str(report.quantity), "0.0010")
            self.assertEqual(report.filled_qty.as_decimal(), 0)
            self.assertEqual(report.ts_accepted, 1767978363493000000)
            self.assertEqual(report.ts_last, row["last_update_timestamp"] * 1_000_000)

    def test_label_lookup_needs_the_recorded_order_terms(self):
        row = json.loads((PROTOCOL / "ws_order_buy_response.json").read_text())["result"]["order"]
        changed = json.loads((PROTOCOL / "ws_order_cancel_response.json").read_text())["result"]
        terms = {"side": "BUY", "order_type": "LIMIT", "quantity": "0.001", "price": "2973.55",
                 "created_ms": 1767978363493}
        args = (row["instrument_name"], row["label"], terms)
        self.assertEqual(match_order_label([row], *args)["order_id"], "USDC-104819327443")
        with self.assertRaisesRegex(ValueError, "price"):
            match_order_label([changed], *args)
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            match_order_label([], *args)
