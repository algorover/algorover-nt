"""验证 dYdX 历史快照已脱敏且保留对账所需的身份冲突。"""

import json
import unittest
from collections import Counter, defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path


FIXTURE = Path(__file__).parent / "fixtures/testnet_reused_order_history.json"


class TestDydxHistoryFixture(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data = json.loads(FIXTURE.read_text())

    def test_identity_and_fill_collisions_remain_present(self):
        orders = self.data["orders"]
        fills = self.data["fills"]["fills"]
        self.assertEqual((len(orders), len(fills)), (3, 4))
        self.assertEqual(sorted(Counter(x["clientId"] for x in orders).values()), [1, 2])
        by_id = {x["id"]: x for x in orders}
        totals = defaultdict(Decimal)
        for fill in fills:
            self.assertIn(fill["orderId"], by_id)
            totals[fill["orderId"]] += Decimal(fill["size"])
            self.assertNotIn("clientId", fill)
        # 两个 venue orderId 都跨两次周期复用，累计成交量超过当前订单报告数量。
        self.assertEqual(len(totals), 2)
        for order_id, total in totals.items():
            self.assertGreater(total, Decimal(by_id[order_id]["totalFilled"]))

    def test_closed_positions_match_two_buy_sell_cycles(self):
        positions = self.data["closed_positions"]["positions"]
        fills = sorted(self.data["fills"]["fills"], key=lambda x: x["createdAt"])
        self.assertEqual(len(positions), 2)
        self.assertEqual([f["side"] for f in fills], ["BUY", "SELL", "BUY", "SELL"])
        for position in positions:
            self.assertEqual((position["status"], position["size"]), ("CLOSED", "0"))
            self.assertLess(
                datetime.fromisoformat(position["createdAt"].replace("Z", "+00:00")),
                datetime.fromisoformat(position["closedAt"].replace("Z", "+00:00")),
            )

    def test_fixture_has_only_synthetic_account_identity(self):
        self.assertEqual(self.data["account"]["subaccount"]["address"], "dydx1test")
        for row in self.data["orders"]:
            self.assertEqual(row["subaccountId"], "20000000-0000-4000-8000-000000000001")
        for row in self.data["orders"] + self.data["fills"]["fills"]:
            self.assertNotIn("address", row)
            self.assertNotIn("privateKey", row)


if __name__ == "__main__":
    unittest.main()
