"""只用本地模拟 Indexer 检查真实 PyO3 账户身份投影。"""

import asyncio
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from nautilus_trader.core import nautilus_pyo3 as native


@unittest.skipUnless(hasattr(native.DydxHttpClient, "request_account_identity_evidence"), "需要新编译的 dYdX native wheel")
class TestAccountIdentityEvidence(unittest.TestCase):
    def test_identity_projection_and_fail_closed(self):
        cases = [
            ({"subaccount": {"address": "dydx1test", "subaccountNumber": 2,
                             "latestProcessedBlockHeight": "130",
                             "openPerpetualPositions": {"BTC-USD": {"unknown": None}}}}, "2", True),
            ({"subaccount": {"address": "dydx1test", "subaccountNumber": 2,
                             "latestProcessedBlockHeight": "130"}}, None, True),
            ({"subaccount": {"address": "other", "subaccountNumber": 2,
                             "latestProcessedBlockHeight": "130"}}, "0", False),
            ({"subaccount": {"address": "dydx1test", "subaccountNumber": 2}}, "0", False),
            ({"subaccount": {"address": "dydx1test", "subaccountNumber": 2,
                             "latestProcessedBlockHeight": "130"}}, "bad", False),
        ]
        for body, age, valid in cases:
            class Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    data = json.dumps(body).encode()
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    if age is not None:
                        self.send_header("Age", age)
                    self.end_headers()
                    self.wfile.write(data)

                def log_message(self, *_args):
                    pass

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                client = native.DydxHttpClient(base_url=f"http://127.0.0.1:{server.server_port}",
                                               network=native.DydxNetwork.TESTNET)
                async def read():
                    return await client.request_account_identity_evidence("dydx1test", 2)
                if valid:
                    self.assertEqual(asyncio.run(read()), {"address": "dydx1test", "subaccount_number": 2,
                        "latest_processed_block_height": 130, "response_age_seconds": int(age) if age is not None else None})
                else:
                    with self.assertRaises(ValueError):
                        asyncio.run(read())
            finally:
                server.shutdown()
                thread.join()
                server.server_close()
