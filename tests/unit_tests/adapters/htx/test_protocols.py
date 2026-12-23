import asyncio
import time
import unittest

from nautilus_trader.adapters.htx.config import protocol
from nautilus_trader.adapters.htx.transport import HtxError, signature
from nautilus_trader.adapters.htx.v5 import history_windows

HOUR_MS = 3600_000
DAY_NS = 86400 * 10**9


class V5History:
    """HTX V5 的历史接口：记录每次请求，按交易所的规则拒绝超过 48 小时的窗口。"""

    def __init__(self, rows=()):
        self.api = protocol("LIVE", api_key="key", api_secret="secret")
        self.api.request = self.request
        self.rows = list(rows)  # (path, created_ms, row)
        self.calls = []

    async def request(self, method, path, *, params=None, private=False, quota=None, **_):
        self.calls.append((path, dict(params)))
        if "start_time" not in params:
            return [row for where, _, row in self.rows if where == path]
        start, end = params["start_time"], params["end_time"]
        if not end - 48 * HOUR_MS <= start <= end:
            raise HtxError(1067, path, "The start_time field is invalid. Please re-enter.")
        return [row for where, created, row in self.rows if where == path and start <= created <= end]

    def windows(self, path):
        return [(params["start_time"], params["end_time"]) for where, params in self.calls if where == path]


class V5Fills:
    """HTX V5 成交明细的分页，按实盘 2026-12-09 观察到的行为：每页按 id 从大到小排列；
    direct=next 返回 id 小于 from 的记录里最新的一页（不带 from 时是最新一页），
    direct=prev 返回 id 大于 from 的记录里最靠近 from 的一页（from 默认 0，即最旧一页）。"""

    def __init__(self, count, created_ms):
        self.api = protocol("LIVE", api_key="key", api_secret="secret")
        self.api.request = self.request
        self.created_ms = created_ms
        self.ids = list(range(5001, 5001 + count))
        self.calls = []

    async def request(self, method, path, *, params=None, private=False, quota=None, **_):
        self.calls.append(dict(params))
        if not params["start_time"] <= self.created_ms <= params["end_time"]:
            return []
        limit = params["limit"]
        if params["direct"] == "next":
            page = [key for key in self.ids if "from" not in params or key < int(params["from"])][-limit:]
        else:
            page = [key for key in self.ids if key > int(params.get("from", 0))][:limit]
        return [{"id": str(key), "trade_id": f"t{key}"} for key in reversed(page)]


class ProtocolTests(unittest.TestCase):
    def test_v6_pending_queries_cover_each_type_with_its_own_cursor(self):
        queries = list(protocol("DEMO").algo_order_queries())
        kinds = ("conditional", "oco", "trigger", "trailing_stop")
        self.assertEqual(queries, [
            ("/api/v6/algo/orders-pending", {"instType": "PERP", "algoOrdType": kind})
            for kind in kinds
        ])
        self.assertEqual(len({id(params) for _, params in queries}), len(kinds))

    def test_v6_history_queries_preserve_the_same_market_and_microsecond_window(self):
        end = time.time_ns()
        start = end - 3_600_000_000_000
        market = "ETH-USDT-PERP"
        queries = list(protocol("DEMO").algo_order_queries(market, (start, end)))
        self.assertEqual(queries, [
            ("/api/v6/algo/orders-history", {"instType": "PERP", "instId": market,
             "begin": start // 1000, "end": end // 1000, "algoOrdType": kind})
            for kind in ("conditional", "oco", "trigger", "trailing_stop")
        ])

    def test_hosts_and_unsupported_proxy(self):
        self.assertEqual(protocol("DEMO").ws_url(True), "wss://testnet-api.htx.com/ws/v6/private/business")
        self.assertEqual(protocol("LIVE").ws_url(True), "wss://api.hbdm.com/ws/v5/notification")
        with self.assertRaises(ValueError):
            protocol("TESTNET")
        with self.assertRaises(ValueError):
            protocol("LIVE", "socks5://localhost:1080")

    def test_hmac_query_is_stable_but_bound_to_host_and_path(self):
        api = protocol("DEMO")
        host, path = api.host, "/api/v6/account/config"
        params = {"timestamp": "2020-12-08T09:08:57", "instType": "PERP"}
        value = signature("Jefe", "GET", host, path, params)
        self.assertEqual(value, signature("Jefe", "GET", host, path, dict(reversed(params.items()))))
        self.assertNotEqual(value, signature("Jefe", "GET", "api.htx.com", path, params))
        self.assertNotEqual(value, signature("Jefe", "GET", host, "/ws/v6/private/business", params))

    def test_reported_business_error_and_market_wire_types(self):
        v6, v5 = protocol("DEMO"), protocol("LIVE")
        with self.assertRaisesRegex(HtxError, "104503"):
            v6.unwrap({"code": "1", "data": [{"sCode": "104503", "sMsg": "Position does not exist"}]}, "order")
        self.assertFalse(HtxError(104503, "order", "Position does not exist").outcome_unknown)
        for code in ("6021", "110600"):
            self.assertTrue(HtxError(code, "order", "Request timeout").outcome_unknown)
        for api, name, size_field, ord_type in ((v6, "BTC-USDT-PERP", "sz", "ordType"),
                                               (v5, "BTC-USDT", "volume", "type")):
            wire = api.order_body(name, "1", "sell", "MARKET", "IOC", False, True, "1", None)
            self.assertEqual((wire[size_field], wire[ord_type]), ("1", "market"))
            self.assertFalse({"px", "price"} & wire.keys())
        self.assertEqual(v6.ws_subscription(("orders", ""), True, "2", True)["args"],
                         [{"channel": "orders", "instType": "PERP"}])
        self.assertEqual(v5.ws_subscription(("trade_detail", "*"), True, "2", True),
                         {"op": "sub", "topic": "trade_detail", "cid": "2", "contract_code": "*"})

    def test_v5_history_windows_stay_within_48_hours_and_cover_the_range(self):
        # QA 2026-12-03：一次查 89 天的历史委托被 1067 拒绝。中文文档：start_time 取值范围
        # [end_time - 48h, end_time]，窗口平移范围为最近 90 天。
        end = time.time_ns() // 10**6
        start = end - 89 * 24 * HOUR_MS
        windows = list(history_windows(start, end))
        self.assertEqual((windows[0][1], windows[-1][0]), (end, start))
        self.assertTrue(all(0 <= last - first <= 48 * HOUR_MS for first, last in windows))
        self.assertTrue(all(older[1] == newer[0] for newer, older in zip(windows, windows[1:])))
        self.assertEqual(list(history_windows(end - 2 * HOUR_MS, end)), [(end - 2 * HOUR_MS, end)])

    def test_v5_order_fill_and_algo_history_are_read_in_accepted_windows(self):
        end = time.time_ns()
        start = end - 3 * DAY_NS
        boundary = next(first for first, _ in history_windows(start // 10**6, end // 10**6))
        market = "ETH-USDT"
        venue = V5History([
            ("/v5/trade/order/history", end // 10**6 - HOUR_MS, {"id": "30", "order_id": "new"}),
            ("/v5/trade/order/history", boundary, {"id": "20", "order_id": "on the boundary of two windows"}),
            ("/v5/trade/order/history", start // 10**6 + HOUR_MS, {"id": "10", "order_id": "old"}),
            ("/v5/trade/order/details", start // 10**6 + HOUR_MS, {"id": "7", "trade_id": "old fill"}),
            ("/v5/algo/order/history", start // 10**6 + HOUR_MS, {"id": "5", "algo_id": "old stop"}),
        ])
        orders = asyncio.run(venue.api.history(market, start, end))
        self.assertEqual([row["id"] for row in orders], ["30", "20", "10"])  # 最近的在前，边界上的只返回一次
        self.assertEqual([row["id"] for row in asyncio.run(venue.api.fills(market, start, end, "9"))], ["7"])
        algos = asyncio.run(venue.api.algo_orders(market, (start, end)))
        self.assertEqual([row["id"] for row in algos], ["5"] * 5)  # 五种类型各查一遍
        for path in ("/v5/trade/order/history", "/v5/trade/order/details", "/v5/algo/order/history"):
            self.assertTrue(all(last - first <= 48 * HOUR_MS for first, last in venue.windows(path)), path)
            self.assertGreater(len(venue.windows(path)), 1, path)
        details = next(params for path, params in venue.calls if path == "/v5/trade/order/details")
        self.assertEqual((details["contract_code"], details["order_id"], details["direct"]), (market, "9", "next"))
        kinds = [params["type"] for path, params in venue.calls if path == "/v5/algo/order/history"]
        self.assertEqual(set(kinds), {"sl", "tp", "tpsl", "trigger", "trailing_stop"})
        # 两小时以内的查询仍是一次请求。
        venue.calls.clear()
        asyncio.run(venue.api.history(market, end - 2 * 3600 * 10**9, end))
        self.assertEqual(len(venue.calls), 1)

    def test_v5_fill_history_pages_towards_older_fills_until_the_last_page(self):
        # 实盘 2026-12-09：HYPE-USDT 两小时内 179 条成交。direct=prev 的第二页与第一页重复 99 条、末尾 id 变大，
        # 游标校验拒绝；direct=next 是 100 + 79 条，没有重复。
        end = time.time_ns()
        start = end - 2 * 3600 * 10**9
        for count, requests in ((99, 1), (100, 2), (101, 2), (179, 2), (200, 3), (250, 3)):
            with self.subTest(fills=count):
                venue = V5Fills(count, end // 10**6 - HOUR_MS)
                rows = asyncio.run(venue.api.fills("HYPE-USDT", start, end))
                self.assertEqual([int(row["id"]) for row in rows], venue.ids[::-1])  # 不丢不重，最新的在前
                self.assertEqual(len(venue.calls), requests)
                self.assertEqual({call["direct"] for call in venue.calls}, {"next"})
                cursors = [int(call["from"]) for call in venue.calls[1:]]
                self.assertEqual(cursors, sorted(cursors, reverse=True))  # 游标一直往更旧走
        # 往更新翻的方向和末尾游标不相容：必须明确失败，不能返回重复或不完整的成交。
        venue = V5Fills(179, end // 10**6 - HOUR_MS)
        with self.assertRaisesRegex(ValueError, "non-advancing history cursor"):
            asyncio.run(venue.api.history_rows("/v5/trade/order/details",
                                               {"contract_code": "HYPE-USDT", "direct": "prev"}, start, end))

