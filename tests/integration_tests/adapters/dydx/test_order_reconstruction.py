"""dYdX 原始订单经 native 报告和真实订单重建的集成验证。"""

import asyncio
import json
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from nautilus_trader.common.component import LiveClock, MessageBus
from nautilus_trader.config import LiveExecEngineConfig
from nautilus_trader.core import nautilus_pyo3 as native
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.live.execution_engine import LiveExecutionEngine
from nautilus_trader.model.enums import OrderType, TimeInForce
from nautilus_trader.test_kit.stubs.component import TestComponentStubs
from nautilus_trader.test_kit.stubs.identifiers import TestIdStubs


FIXTURES = Path(__file__).resolve().parents[4] / "crates/adapters/dydx/test_data"


def fixture(name):
    return json.loads((FIXTURES / name).read_text())["result"]


@contextmanager
def indexer(order):
    """本地只读 Indexer：提供真实格式的市场和订单响应。"""
    markets = fixture("http_get_perpetual_markets.json")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith("/v4/perpetualMarkets"):
                body = markets
            elif self.path.startswith("/v4/orders"):
                body = [order]
            else:
                self.send_error(404)
                return
            encoded = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


def make_order(tif, expiry):
    order = fixture("http_get_orders.json")[0]
    order.update({"status": "OPEN", "timeInForce": tif, "totalFilled": "0", "reduceOnly": False})
    if expiry:
        order["goodTilBlockTime"] = expiry
        order.pop("goodTilBlock", None)
    else:
        order.pop("goodTilBlockTime", None)
    return order


async def make_report(base_url):
    client = native.DydxHttpClient(base_url=base_url, network=native.DydxNetwork.TESTNET)
    await client.fetch_and_cache_instruments()
    reports = await client.request_order_status_reports(
        address="dydx1test", subaccount_number=0, account_id=native.AccountId("DYDX-001"),
    )
    assert len(reports) == 1
    return OrderStatusReport.from_pyo3(reports[0])


class TestDydxOrderReconstruction(unittest.TestCase):
    def assert_reconstructed(self, tif, expiry, expected_tif):
        with indexer(make_order(tif, expiry)) as url:
            report = asyncio.run(make_report(url))
        self.assertEqual(report.time_in_force, expected_tif)
        self.assertEqual(report.order_type, OrderType.LIMIT)
        if expiry:
            # Cython 报告可能返回无 tzinfo 的 UTC 时间，也可能返回带时区的时间。
            self.assertEqual(report.expire_time.isoformat()[:19], "2027-01-01T00:00:00")
        else:
            self.assertIsNone(report.expire_time)

        # 调用实际恢复入口，避免仅验证报告字段而漏掉 OrderUnpacker 约束。
        loop = asyncio.new_event_loop()
        try:
            clock = LiveClock()
            trader = TestIdStubs.trader_id()
            engine = LiveExecutionEngine(
                loop=loop, msgbus=MessageBus(trader_id=trader, clock=clock),
                cache=TestComponentStubs.cache(), clock=clock, config=LiveExecEngineConfig(),
            )
            restored = engine._generate_order(report)
            self.assertEqual(restored.time_in_force, expected_tif)
            if expiry:
                self.assertEqual(restored.expire_time_ns, 1_798_761_600_000_000_000)
            else:
                self.assertEqual(restored.expire_time_ns, 0)
        finally:
            loop.close()

    def test_limit_gtt_with_good_til_block_time(self):
        self.assert_reconstructed("GTT", "2027-01-01T00:00:00.000Z", TimeInForce.GTD)

    def test_limit_ioc_without_expiry(self):
        self.assert_reconstructed("IOC", None, TimeInForce.IOC)


if __name__ == "__main__":
    unittest.main()
