"""真实 PyO3 HTTP 客户端与 Python 账户证据的本地 Indexer 联测。"""

import asyncio
import importlib.util
import json
import threading
import unittest
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MethodType, SimpleNamespace
from unittest.mock import Mock
from uuid import UUID, uuid5

from nautilus_trader.core import nautilus_pyo3 as native


ROOT = Path(__file__).resolve().parents[4]
spec = importlib.util.spec_from_file_location("dydx_round_real_source", ROOT / "nautilus_trader/adapters/dydx/execution.py")
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
HISTORY = json.loads((Path(__file__).parent / "fixtures/testnet_reused_order_history.json").read_text())
MARKETS = json.loads((ROOT / "crates/adapters/dydx/test_data/http_get_perpetual_markets.json").read_text())["result"]
ADDRESS = "dydx1test"
ACCOUNT_UUID = str(uuid5(UUID("0f9da948-a6fb-4c45-9edc-4685c3f3317d"), f"{ADDRESS}-0"))


@contextmanager
def indexer(orders):
    """只在本机服务固定脱敏响应，不读取用户凭据或发送交易。"""
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path.startswith("/v4/perpetualMarkets"):
                body = MARKETS
            elif self.path.startswith("/v4/orders"):
                body = orders
            elif self.path.startswith("/v4/fills"):
                body = HISTORY["fills"]
            elif self.path.startswith("/v4/addresses/"):
                body = HISTORY["account"]
            else:
                self.send_error(404)
                return
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Age", "0")
            self.end_headers()
            self.wfile.write(data)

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


def client_for_round(http):
    client = SimpleNamespace(
        _is_testnet=True, _startup_stream_changed=False, _wallet_address=ADDRESS, _subaccount=0,
        _http_client=http, pyo3_account_id=native.AccountId("DYDX-001"),
        _ws_client=SimpleNamespace(subaccount_stream_cursor=Mock(return_value=(1, 1))),
        _delivered_stream_cursor=(1, 1), _observed_block_height=90863813, _observed_block_time_ns=1000,
        _clock=SimpleNamespace(timestamp_ns=Mock(return_value=1000)), _log=Mock(),
        _cache=SimpleNamespace(client_order_id=Mock(return_value=None), orders=Mock(return_value=[]),
                               order=Mock(return_value=None)),
        _log_report_error=Mock(), _log_report_receipt=Mock(),
    )
    for name in ("_baseline_stream_cursor", "_restore_report_identity", "generate_fill_reports",
                 "generate_order_status_reports", "capture_account_reconciliation_round"):
        setattr(client, name, MethodType(getattr(module.DydxExecutionClient, name), client))
    return client


@unittest.skipUnless(hasattr(native.DydxHttpClient, "request_all_order_identities"), "需要新编译的 dYdX native wheel")
class TestAccountRoundIndexer(unittest.TestCase):
    def orders(self):
        return [{**row, "subaccountId": ACCOUNT_UUID} for row in HISTORY["orders"]]

    def capture(self, orders):
        async def run(url):
            http = native.DydxHttpClient(base_url=url, network=native.DydxNetwork.TESTNET)
            await http.fetch_and_cache_instruments()
            return await client_for_round(http).capture_account_reconciliation_round((1, 1), 90863813)
        with indexer(orders) as url:
            return asyncio.run(run(url))

    def test_real_http_preserves_reused_numeric_lifecycles_and_fills(self):
        evidence = self.capture(self.orders())
        self.assertEqual(len(evidence["observed_order_identities"]), 3)
        self.assertEqual(len(evidence["fills"]), 4)
        # 相同 numeric、不同 metadata/生命周期不得合并或推断策略归属。
        self.assertEqual(sum(pair[0] == 101 for pair in evidence["observed_numeric_ids"]), 2)
        self.assertEqual(len({f["trade_id"] for f in evidence["fills"]}), 4)
        self.assertFalse(evidence["open_orders"])

    def test_missing_required_identity_and_mixed_subaccount_fail_closed(self):
        for mutation in ("missing", "account"):
            orders = self.orders()
            if mutation == "missing":
                del orders[0]["clientMetadata"]
            else:
                orders[0]["subaccountId"] = "00000000-0000-4000-8000-000000000001"
            with self.subTest(mutation=mutation), self.assertRaises(Exception):
                self.capture(orders)

    def test_full_order_page_is_not_assumed_complete(self):
        with self.assertRaises(Exception):
            self.capture([self.orders()[0]] * 1000)


if __name__ == "__main__":
    unittest.main()
