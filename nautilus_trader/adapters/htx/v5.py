import asyncio
from decimal import Decimal
from urllib.parse import urlsplit

from nautilus_trader.adapters.htx.orders import v5_algo_body
from nautilus_trader.adapters.htx.transport import HtxError, Rest, report_rows, signature, stamp


# V5 历史委托、成交明细、历史策略委托三个接口要求 start_time 落在 [end_time - 48h, end_time]，超出即 1067。
# 英文文档未写这条窗口上限，以中文文档为准。留一小时余量。
HISTORY_WINDOW_MS = 47 * 3600_000


def history_windows(start_ms, end_ms):
    """把 [start_ms, end_ms] 切成交易所接受的查询窗口，最近的一段在前；相邻两段共用边界毫秒。"""
    while True:
        first = max(start_ms, end_ms - HISTORY_WINDOW_MS)
        yield first, end_ms
        if first <= start_ms:
            return
        end_ms = first


class HtxV5(Rest):
    algo_body = staticmethod(v5_algo_body)
    environment = "live"
    host = "api.hbdm.com"
    mark_ws_path = "/ws_index"
    key_host = "api.huobi.pro"
    periods = {60: "1min", 300: "5min", 900: "15min", 1800: "30min", 3600: "60min", 14400: "4hour"}
    text_heartbeat = False
    fill_days = 3

    def auth(self, method, host, path, query, timestamp):
        params = {"AccessKeyId": self.api_key, "SignatureMethod": "HmacSHA256",
                  "SignatureVersion": "2", "Timestamp": timestamp}
        params["Signature"] = signature(self.api_secret, method, host, path, {**query, **params})
        return params

    def sign_request(self, method, host, path, query, headers, timestamp):
        query.update(self.auth(method, host, path, query, timestamp))

    def unwrap(self, response, path):
        if response.get("status") == "ok" or str(response.get("code")) == "200":
            if path == "/linear-swap-ex/market/history/kline":
                self.server_time_ms = int(response["ts"])
            return response["data"]
        raise HtxError(response.get("code", response.get("err_code", response.get("err-code"))),
                       path, response.get("message", response.get("err_msg", response.get("err-msg", "refused"))))

    def ws_url(self, private):
        return f"wss://{self.host}" + ("/ws/v5/notification" if private else "/linear-swap-ws")

    def ws_login(self):
        self.require_key()
        return {"op": "auth", "type": "api", **self.auth("GET", self.host,
                urlsplit(self.ws_url(True)).path, {}, stamp())}

    def ws_subscription(self, channel, subscribe, key, private):
        name, instrument = channel
        if private:
            msg = {"op": "sub" if subscribe else "unsub", "topic": name, "cid": key}
            if instrument:
                msg["contract_code"] = instrument
            return msg
        return {"sub" if subscribe else "unsub": f"market.{instrument}.{name}", "id": key}

    def ws_ack(self, row):
        if "status" in row:
            key = str(row.get("id", ""))
            ok = row["status"] == "ok"
        elif row.get("op") in {"auth", "sub", "unsub", "error"}:
            key = "auth" if row["op"] == "auth" else str(row.get("cid", ""))
            ok = str(row.get("err-code", "0")) == "0" and row["op"] != "error"
        else:
            return None
        return key, None if ok else HtxError(row.get("err-code"), "WebSocket", row.get("err-msg", "refused"))

    def pong(self, row):
        if "ping" in row:
            return {"pong": row["ping"]}
        if row.get("op") == "ping":
            return {"op": "pong", "ts": row["ts"]}
        return None

    def channel(self, kind, name, period=0):
        if kind == "bar":
            return "kline." + self.periods[period], name
        return {"quote": "bbo", "trade": "trade.detail", "mark": "mark_price.1min"}[kind], name

    def private_channels(self, markets):
        return [("orders", "*"), ("algo_orders", "*"), ("trade_detail", "*"), ("positions", "*"), ("account", "")]

    def public_events(self, obj):
        _, name, topic = obj["ch"].split(".", 2)
        tick = obj["tick"]
        channel = topic, name
        if topic == "bbo":
            yield channel, "quote", int(tick["ts"]) * 10**6, (*tick["bid"], *tick["ask"])
        elif topic == "mark_price.1min":
            yield channel, "mark", int(obj["ts"]) * 10**6, (tick["close"],)
        elif topic == "trade.detail":
            for row in tick["data"]:
                yield channel, "trade", int(row["ts"]) * 10**6, (row["id"], row["price"], row["amount"], row["direction"])
        elif topic.startswith("kline."):
            yield channel, "bar", int(tick["id"]), (tick["open"], tick["high"], tick["low"], tick["close"], tick["amount"], False)

    async def instruments(self):
        return await self.request("GET", "/linear-swap-api/v1/swap_contract_info")

    @staticmethod
    def market(row):
        if (row["business_type"] != "swap" or row["trade_partition"] != "USDT"
                or row["contract_status"] != 1 or row["support_margin_mode"] not in {"all", "cross"}):
            return None
        base = row["symbol"]
        if row["contract_code"] != f"{base}-USDT":
            raise ValueError("HTX V5 contract identity mismatch")
        # V5 公开规格没有最小张数字段。委托以整张计量，最小张数和步长都按一张；高于一张的合约由交易所拒单。
        return base, row["contract_code"], Decimal(str(row["price_tick"])), Decimal(str(row["contract_size"])), Decimal(1), Decimal(1)

    async def candles(self, name, period, first, last):
        while first <= last:
            end = min(last, first + 1999 * period)
            rows = await self.request("GET", "/linear-swap-ex/market/history/kline", params={
                "contract_code": name, "period": self.periods[period], "from": first, "to": end})
            for row in rows:
                opened = int(row["id"])
                if first <= opened <= end and (opened + period) * 1000 <= self.server_time_ms:
                    yield int(row["id"]), row["open"], row["high"], row["low"], row["close"], row["amount"]
            first = end + period

    async def identity(self):
        uid = await self.request("GET", "/v2/user/uid", private=True, host=self.key_host)
        asset = await self.request("GET", "/v5/account/asset_mode", private=True)
        mode = await self.request("GET", "/v5/position/mode", private=True)
        return str(uid), str(asset["asset_mode"]), mode["position_mode"]

    async def permission(self, uid):
        rows, = await asyncio.gather(self.request("GET", "/v2/user/api-key",
            params={"uid": uid, "accessKey": self.api_key}, private=True, host=self.key_host), return_exceptions=True)
        if isinstance(rows, HtxError) and rows.code in {"403", "forbidden", "base-forbidden"}:
            return None
        if isinstance(rows, BaseException):
            raise rows
        matches = [r for r in rows if r["accessKey"] == self.api_key]
        if len(matches) != 1 or not matches[0].get("permission"):
            return None
        return matches[0]["status"] == "normal" and "trade" in matches[0]["permission"].split(",")

    async def balances(self):
        row = await self.request("GET", "/v5/account/balance", private=True)
        return [(v["currency"], v["equity"], v["available"], v.get("initial_margin"),
                 v.get("maintenance_margin"), v.get("profit_unreal")) for v in row["details"]], row.get("equity")

    async def positions(self):
        return await self.request("GET", "/v5/trade/position/opens", private=True)

    async def open_orders(self):
        return await self.pages("/v5/trade/order/opens", {"margin_mode": "cross", "direct": "prev"},
                                cursor_param="from", cursor_field="id")

    async def iter_history(self, path, params, start_ns, end_ns):
        # 相邻窗口共用边界毫秒，边界上的记录不会漏；同一条记录按查询 id 只返回一次。
        seen = set()
        for first, last in history_windows(start_ns // 10**6, end_ns // 10**6):
            window = {**params, "start_time": first, "end_time": last}
            async for rows in self.iter_pages(path, window, cursor_param="from", cursor_field="id"):
                fresh = [row for row in rows if row.get("id") is None or row["id"] not in seen]
                seen.update(row["id"] for row in fresh if row.get("id") is not None)
                yield fresh

    async def history_rows(self, path, params, start_ns, end_ns):
        return [row async for rows in self.iter_history(path, params, start_ns, end_ns) for row in rows]

    async def history(self, name, start_ns, end_ns):
        return await self.history_rows("/v5/trade/order/history",
                                       {"contract_code": name, "margin_mode": "cross", "direct": "prev"},
                                       start_ns, end_ns)

    async def fills(self, name, start_ns, end_ns, order_id=None):
        # direct=next 从最新一条往更旧翻：下一页的 id 都小于 from，和 iter_pages 取每页末尾 id 作游标的方向一致。
        # direct=prev 是往更新翻：实盘 2026-12-09 一个窗口 179 条成交，第二页与第一页重复 99 条、末尾 id 变大，
        # 游标校验拒绝，账户对账每轮失败。文档只写“翻页方向，prev, next，默认 next”，没有说明两个方向的含义。
        return await self.history_rows("/v5/trade/order/details",
                                       {"contract_code": name, "order_id": order_id, "direct": "next"},
                                       start_ns, end_ns)

    async def lookup(self, name, venue_id, client_id):
        field, value = ("order_id", venue_id) if venue_id else ("client_order_id", client_id)
        return await self.request("GET", "/v5/trade/order", private=True,
                                  params={"contract_code": name, "margin_mode": "cross", field: value})

    def order_body(self, name, client_id, side, kind, tif, post_only, reduce_only, size, price):
        body = {"contract_code": name, "margin_mode": "cross", "position_side": "both", "side": side,
                "type": "post_only" if post_only else kind.lower(), "volume": size,
                "reduce_only": int(reduce_only), "client_order_id": client_id}
        if price is not None:
            body.update(price=price, time_in_force=tif.lower())
        return body

    async def write(self, body, cancel=False):
        path = "/v5/trade/cancel_order" if cancel else "/v5/trade/order"
        row = await self.request("POST", path, body=body, private=True)
        if not row.get("order_id"):
            raise ValueError("HTX V5 missing exchange order ID")
        return str(row["order_id"])

    async def cancel(self, name, venue_id, client_id):
        field, value = ("order_id", venue_id) if venue_id else ("client_order_id", client_id)
        return await self.write({"contract_code": name, field: value}, cancel=True)

    async def algo_orders(self, name=None, window=None):
        params = {"contract_code": name, "direct": "prev"}
        rows = []
        for kind in ("sl", "tp", "tpsl", "trigger", "trailing_stop"):
            if window is None:
                rows.extend(await self.pages("/v5/algo/order/opens", {**params, "type": kind},
                                             cursor_param="from", cursor_field="id"))
            else:
                rows.extend(await self.history_rows("/v5/algo/order/history",
                                                    {**params, "margin_mode": "cross", "type": kind}, *window))
        return rows

    async def write_algo(self, body):
        rows = report_rows(await self.request("POST", "/v5/algo/order", body=body, private=True), "place algo")
        ids = [str(row["algo_id"]) for row in rows]
        if (len(ids) != 1 or any(not key.isdigit() for key in ids)
                or any(str(row["algo_client_order_id"]) != body["algo_client_order_id"] for row in rows)):
            raise ValueError("HTX V5 returned inconsistent conditional order identities")
        return ids

    async def lookup_algo(self, name, parent, key, role):
        params = {"contract_code": name, "algo_id": parent, "algo_client_order_id": key, "type": role}
        result = await self.request("GET", "/v5/algo/order", params=params, private=True)
        if result is None:
            return []
        return report_rows(result if isinstance(result, list) else [result], "algo lookup")

    async def cancel_algo(self, name, algo_id):
        rows = report_rows(await self.request("POST", "/v5/algo/cancel_orders", private=True,
                           body=[{"contract_code": name, "algo_id": algo_id}]), "cancel algo")
        if len(rows) != 1 or str(rows[0]["algo_id"]) != algo_id:
            raise ValueError("HTX V5 conditional cancel identity mismatch")
        if str(rows[0]["code"]) != "200":
            raise HtxError(rows[0]["code"], "cancel algo", rows[0]["message"])
