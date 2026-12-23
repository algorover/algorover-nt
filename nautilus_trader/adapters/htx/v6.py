from decimal import Decimal
import time
from urllib.parse import urlsplit

from nautilus_trader.adapters.htx.orders import v6_algo_body
from nautilus_trader.adapters.htx.transport import HtxError, Rest, report_rows, signature, single, stamp


class HtxV6(Rest):
    algo_body = staticmethod(v6_algo_body)
    algo_history_days = 90
    environment = "demo"
    host = "testnet-api.htx.com"
    mark_ws_path = "/ws/v6/public/reference"
    periods = {60: "1m", 300: "5m", 900: "15m", 1800: "30m", 3600: "1H", 14400: "4H"}
    text_heartbeat = True
    fill_days = 180

    def sign_request(self, method, host, path, query, headers, timestamp):
        headers.update({"API-KEY": self.api_key, "API-TIMESTAMP": timestamp,
                        "API-SIGN": signature(self.api_secret, method, host, path,
                                              {**query, "timestamp": timestamp})})

    def unwrap(self, response, path):
        if str(response["code"]) != "0":
            detail = response.get("data")
            if isinstance(detail, list) and detail and detail[0].get("sCode"):
                raise HtxError(detail[0]["sCode"], path, detail[0].get("sMsg", "order rejected"))
            raise HtxError(response["code"], path, response.get("msg", "request rejected"))
        return response["data"]

    def ws_url(self, private):
        path = "/ws/v6/private/business" if private else "/ws/v6/public/market"
        return f"wss://{self.host}{path}"

    def ws_login(self):
        self.require_key()
        now = stamp()
        digest = signature(self.api_secret, "GET", self.host, urlsplit(self.ws_url(True)).path,
                           {"timestamp": now})
        return {"op": "login", "args": [{"accessKey": self.api_key, "timestamp": now, "sign": digest}]}

    def ws_subscription(self, channel, subscribe, key, private):
        name, instrument = channel
        arg = {"channel": name}
        if instrument:
            arg["instId"] = instrument
        elif name in {"orders", "positions", "orders-algo"}:
            arg["instType"] = "PERP"
        return {"id": key, "op": "subscribe" if subscribe else "unsubscribe", "args": [arg]}

    def ws_ack(self, row):
        event = row.get("event")
        if event not in {"login", "subscribe", "unsubscribe", "error"}:
            return None
        key = str(row.get("id") or "auth")
        error = None
        if event == "error" or str(row.get("code", "0")) != "0":
            error = HtxError(row.get("code", "error"), "WebSocket", row.get("msg", "subscription refused"))
        return key, error

    def pong(self, row):
        return None

    def channel(self, kind, name, period=0):
        if kind == "bar":
            return "candle" + self.periods[period], name
        return {"quote": "tickers", "trade": "trades-all", "mark": "mark-price"}[kind], name

    def private_channels(self, markets):
        return [("orders", ""), ("orders-algo", ""), ("positions", ""), ("account", ""), *(("fills", name) for name in markets)]

    def public_events(self, obj):
        name = obj["arg"]["instId"]
        topic = obj["arg"]["channel"]
        channel = topic, name
        for row in obj["data"]:
            if topic.startswith("candle"):
                yield channel, "bar", int(row[0]), (*row[1:5], row[7], str(row[9]) == "1")
            elif topic == "mark-price":
                if row["instId"] != name or row["instType"] != "PERP":
                    raise ValueError(f"HTX mark price instrument mismatch for {name}")
                yield channel, "mark", int(row["ts"]) * 1000, (row["markPx"],)
            elif topic == "tickers" and row["bidPx"] and row["askPx"]:
                yield channel, "quote", int(row["ts"]) * 1000, (row["bidPx"], row["bidSz"], row["askPx"], row["askSz"])
            elif topic == "trades-all":
                yield channel, "trade", int(row["ts"]) * 1000, (row["tradeId"], row["px"], row["sz"], row["side"])

    async def instruments(self):
        return await self.request("GET", "/api/v6/public/instruments", params={"instType": "PERP"})

    @staticmethod
    def market(row):
        if (row["instType"], row["ctType"], row["quoteCcy"], row["settleCcy"], row["ruleType"],
                row["state"]) != ("PERP", "linear", "USDT", "USDT", "normal", "live"):
            return None
        if row["ctValCcy"] != row["baseCcy"] or row["instId"] != f"{row['baseCcy']}-USDT-PERP":
            raise ValueError("HTX invalid linear contract denomination")
        return (row["baseCcy"], row["instId"], Decimal(row["tickSz"]), Decimal(row["ctVal"]) *
                Decimal(row["ctMult"]), Decimal(row["lotSz"]), Decimal(row["minSz"]))

    async def candles(self, name, period, first, last):
        before = last + period
        while before > first:
            rows = await self.request("GET", "/api/v6/market/candles", params={
                "instId": name, "bar": self.periods[period], "after": before, "limit": 100})
            if not rows:
                break
            for row in rows:
                if str(row[9]) == "1" and first <= int(row[0]) <= last:
                    yield int(row[0]), *row[1:5], row[7]
            oldest = min(int(row[0]) for row in rows)
            if oldest >= before:
                raise ValueError("HTX V6 candle cursor did not advance")
            before = oldest

    async def account_config(self):
        return single(await self.request("GET", "/api/v6/account/config", private=True, quota="config"))

    async def identity(self):
        settings = await self.account_config()
        return str(settings["uid"]), settings["acctLv"], settings["posMode"]

    async def permission(self, uid):
        row = await self.account_config()
        if str(row["uid"]) != uid:
            raise ValueError("HTX V6 account identity changed")
        return "trade" in row["perm"].split(",") if row.get("perm") else None

    async def balances(self):
        row = single(await self.request("GET", "/api/v6/account/balance", private=True))
        return [(v["ccy"], v["eq"], v["availEq"], v.get("imr"), v.get("mmr"), v.get("upl"))
                for v in row["details"]], row.get("totalEq")

    async def positions(self):
        return await self.request("GET", "/api/v6/account/positions", params={"instType": "PERP"}, private=True)

    async def open_orders(self):
        return await self.pages("/api/v6/trade/orders-pending", {"instType": "PERP"},
                                cursor_param="after", cursor_field="ordId")

    async def history(self, name, start_ns, end_ns):
        return await self.pages("/api/v6/trade/orders-history",
                                {"instType": "PERP", "instId": name, "begin": start_ns // 1000,
                                 "end": end_ns // 1000}, cursor_param="after", cursor_field="ordId")

    async def fills(self, name, start_ns, end_ns, order_id=None):
        return await self.pages("/api/v6/trade/order-fills",
                                {"instType": "PERP", "instId": name, "ordId": order_id,
                                 "begin": start_ns // 1000, "end": end_ns // 1000},
                                cursor_param="after", cursor_field="id")

    async def lookup(self, name, venue_id, client_id):
        field, value = ("ordId", venue_id) if venue_id else ("clOrdId", client_id)
        rows = await self.request("GET", "/api/v6/trade/order", private=True,
                                  params={"instId": name, field: value})
        return single(rows) if report_rows(rows, "order lookup") else None

    def order_body(self, name, client_id, side, kind, tif, post_only, reduce_only, size, price):
        types = {"GTC": "limit", "IOC": "ioc", "FOK": "fok"}
        order_type = "market" if kind == "MARKET" else ("post_only" if post_only else types[tif])
        body = {"instId": name, "tdMode": "cross", "posSide": "net", "side": side,
                "sz": size, "ordType": order_type, "clOrdId": client_id, "reduceOnly": reduce_only}
        if price is not None:
            body["px"] = price
        return body

    async def write(self, body, cancel=False):
        row = single(await self.request("DELETE" if cancel else "POST", "/api/v6/trade/order",
                                        body=body, private=True))
        if str(row["sCode"]) != "0":
            raise HtxError(row["sCode"], "order", row.get("sMsg", "order refused"))
        if not row.get("ordId"):
            raise ValueError("HTX V6 missing exchange order ID")
        return str(row["ordId"])

    async def cancel(self, name, venue_id, client_id):
        field, value = ("ordId", venue_id) if venue_id else ("clOrdId", client_id)
        return await self.write({"instId": name, field: value}, cancel=True)

    def algo_order_queries(self, name=None, window=None):
        path = "/api/v6/algo/orders-pending" if window is None else "/api/v6/algo/orders-history"
        params = {"instType": "PERP"}
        if name is not None:
            params["instId"] = name
        if window is not None:
            oldest = time.time_ns() - self.algo_history_days * 86400 * 10**9
            if window[1] < oldest:
                raise ValueError("HTX V6 conditional order history is limited to the last 90 days")
            params.update(begin=max(window[0], oldest) // 1000, end=window[1] // 1000)
        # 模拟盘要求每次指定一种条件单；每种类型的分页游标独立。
        for kind in ("conditional", "oco", "trigger", "trailing_stop"):
            yield path, {**params, "algoOrdType": kind}

    async def algo_orders(self, name=None, window=None):
        rows = []
        for path, params in self.algo_order_queries(name, window):
            rows.extend(await self.pages(path, params, cursor_param="after", cursor_field="algoId"))
        return rows

    async def _algo_change(self, method, path, body):
        row = single(report_rows(await self.request(method, path, body=body, private=True), path))
        if str(row["sCode"]) != "0":
            raise HtxError(row["sCode"], path, row["sMsg"])
        if not str(row["algoId"]).isdigit():
            raise ValueError("HTX V6 missing conditional order ID")
        return row

    async def write_algo(self, body):
        row = await self._algo_change("POST", "/api/v6/algo/order", body)
        if row.get("algoClOrdId") and row["algoClOrdId"] != body["algoClOrdId"]:
            raise ValueError("HTX V6 conditional receipt client ID mismatch")
        return [str(row["algoId"])]

    async def lookup_algo(self, name, parent, key, role):
        params = {"instId": name, "algoId": parent, "algoClOrdId": key}
        return report_rows(await self.request("GET", "/api/v6/algo/order", params=params, private=True), "algo lookup")

    async def cancel_algo(self, name, algo_id):
        row = await self._algo_change("DELETE", "/api/v6/algo/orders", [{"instId": name, "algoId": algo_id}])
        if str(row["algoId"]) != algo_id:
            raise ValueError("HTX V6 conditional cancel identity mismatch")
