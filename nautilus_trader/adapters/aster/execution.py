"""Aster V3 单向永续执行；未知写结果只查原单，不重新发送。"""

from __future__ import annotations

import asyncio
import re
import time
from decimal import Decimal
from datetime import timedelta
from types import SimpleNamespace

from nautilus_trader.adapters.aster.account import account_amounts, read_account, read_margin_mode
from nautilus_trader.adapters.aster.http import AsterError
from nautilus_trader.adapters.aster.providers import symbol
from nautilus_trader.adapters.aster.websocket import AsterWebSocketClient
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus, FillReport, OrderStatusReport, PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USDT
from nautilus_trader.model.enums import AccountType, ContingencyType, OmsType, OrderType, OrderSide, OrderStatus, PositionSide, TimeInForce, LiquiditySide, TriggerType
from nautilus_trader.model.identifiers import AccountId, ClientId, ClientOrderId, InstrumentId, TradeId, Venue, VenueOrderId
from nautilus_trader.model.objects import AccountBalance, Currency, MarginBalance, Money


async def verify_agent(http) -> None:
    """仅查询已授权 Agent；不会创建授权或触碰主钱包私钥。"""
    rows = await http.request("GET", "/fapi/v3/agent", private=True)
    if not isinstance(rows, list):
        raise AsterError("invalid_agent_response")
    agent = next((r for r in rows if str(r.get("agentAddress", "")).lower() == str(http.signer).lower()), None)
    if (agent is None or agent.get("canRead") is not True or agent.get("canPerpTrade") is not True
            or int(agent.get("expired", 0)) <= time.time_ns() // 1_000_000):
        raise AsterError("permission_missing")


def venue_id(row) -> VenueOrderId:
    """交易所未承诺数字订单号跨标的唯一；引擎缓存使用带 symbol 的完整身份。"""
    return VenueOrderId(f"{row['symbol']}:{row['orderId']}")


def raw_order_id(value, identity) -> str:
    prefix, separator, raw = str(value).partition(":")
    if not separator or prefix != symbol(identity) or not raw.isdigit():
        raise AsterError("order_identity_conflict")
    return raw


class AsterExecutionClient(LiveExecutionClient):
    def __init__(self, loop, client, msgbus, cache, clock, instrument_provider, config, name=None) -> None:
        super().__init__(loop=loop, client_id=ClientId(name or "ASTER"), venue=Venue("ASTER"),
            oms_type=OmsType.NETTING, account_type=AccountType.MARGIN, base_currency=USDT,
            instrument_provider=instrument_provider, msgbus=msgbus, cache=cache, clock=clock, config=config)
        self._http, self._provider, self._config = client, instrument_provider, config
        self._set_account_id(AccountId(f"ASTER-{client.account_address}"))
        self._sent = set()
        self._unknown = set()
        self._client_ids = {}
        self._venue_ids = {}
        self._listen_key = None
        self._healthy_at = 0.0
        self._account_generation = 0
        self._report_start = None
        self._refresh_lock = asyncio.Lock()
        self._refresh_task = None
        self._maintain_task = None
        self._ws = AsterWebSocketClient(loop, self._private_url, self._message, proxy_url=config.proxy_url,
            recovered=self._refresh, lost=self._lost)

    def _lost(self) -> None:
        self._healthy_at = 0.0

    def opening_health_ok(self) -> bool:
        return (self._ws.ready and self._ws.is_connected and not self._unknown
                and time.monotonic() - self._healthy_at < 65)

    async def _private_url(self) -> str:
        payload = await self._http.request("POST", "/fapi/v3/listenKey", private=True)
        key = payload.get("listenKey")
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", key):
            raise AsterError("invalid_listen_key")
        self._listen_key = key
        return self._config.resolved_base_url_ws() + "/ws/" + key

    async def _connect(self) -> None:
        await self._provider.initialize()
        await verify_agent(self._http)
        await self._verify_mode()
        for market, leverage in (self._config.futures_leverages or {}).items():
            if type(leverage) is not int or not 1 <= leverage <= 125:
                raise ValueError("Aster leverage must be an integer from 1 to 125")
            try:
                await self._http.request("POST", "/fapi/v3/leverage", {"symbol": market, "leverage": leverage}, private=True)
            except AsterError as error:
                if not error.unknown:
                    raise
                # 杠杆写入响应丢失也只回读，不能盲目重复写。
        await self._verify_leverages()
        await self._ws.connect()
        await self._await_account_registered()
        account = self._cache.account(self.account_id)
        for market, leverage in (self._config.futures_leverages or {}).items():
            account.set_leverage(InstrumentId.from_str(f"{market}-PERP.ASTER"), Decimal(leverage))
        self._maintain_task = self.create_task(self._maintain())

    async def _disconnect(self) -> None:
        self._lost()
        for task in (self._maintain_task, self._refresh_task):
            if task:
                task.cancel()
        await self._ws.disconnect()
        # listenKey 可能被同账户其他只读检查共享；不删除账户级订阅租约。

    async def _verify_mode(self) -> None:
        payload = await self._http.request("GET", "/fapi/v3/positionSide/dual", private=True)
        if payload.get("dualSidePosition") is not False:
            raise AsterError("position_mode_unsupported")
        await read_margin_mode(self._http)

    async def _verify_leverages(self) -> None:
        requested = self._config.futures_leverages or {}
        if not requested:
            return
        rows = await self._http.request("GET", "/fapi/v3/positionRisk", private=True)
        actual = {r["symbol"]: Decimal(str(r["leverage"])) for r in rows if r.get("positionSide") == "BOTH"}
        if any(actual.get(market) != leverage for market, leverage in requested.items()):
            raise AsterError("leverage_mismatch")

    async def _account(self) -> None:
        payload = await read_account(self._http)
        amounts = account_amounts(payload)
        # 可用保证金可包含浮盈，不能截断到现金；locked 是平衡项，可为负数。
        # 策略的权益/可用金额由 Live 直接使用同一账户视图，不从 locked 推导占用。
        cash, available = Money(amounts.cash, USDT), Money(amounts.available, USDT)
        self.generate_account_state(balances=[AccountBalance(cash, cash - available, available)],
            margins=[MarginBalance(Money(amounts.initial_margin, USDT), Money(amounts.maintenance_margin, USDT))],
            reported=True, ts_event=self._clock.timestamp_ns())

    async def _query_account(self, command) -> None:
        await self._account()

    async def _maintain(self) -> None:
        renewed = time.monotonic()
        while True:
            await asyncio.sleep(30)
            try:
                if time.monotonic() - renewed >= 1800:
                    await self._http.request("PUT", "/fapi/v3/listenKey", private=True)
                    renewed = time.monotonic()
                await verify_agent(self._http)
                await self._refresh()
            except Exception as error:
                self._lost()
                self._log.warning(f"Aster account recovery failed ({getattr(error, 'venue_code', type(error).__name__)})")

    def _message(self, message) -> None:
        if message.get("e") in {"ACCOUNT_UPDATE", "ORDER_TRADE_UPDATE", "ACCOUNT_CONFIG_UPDATE", "MARGIN_CALL"}:
            self._account_generation += 1
            self._lost()
            if self._refresh_task is None or self._refresh_task.done():
                self._refresh_task = self.create_task(self._refresh())

    async def _refresh(self) -> None:
        async with self._refresh_lock:
            self._lost()
            generation = self._account_generation
            try:
                await self._verify_mode()
                await self._verify_leverages()
                await self._account()
                for order in self._cache.orders_open(venue=Venue("ASTER")):
                    await self._refresh_order(order.instrument_id, order.client_order_id)
                if generation == self._account_generation:
                    self._healthy_at = time.monotonic()
            except Exception:
                self._lost()
                raise

    async def _submit_order(self, command) -> None:
        order = command.order
        if order.is_closed:
            return
        if order.client_order_id in self._sent:
            await self._refresh_order(order.instrument_id, order.client_order_id)
            return
        if len(self._sent) >= 20_000:
            raise AsterError("order_session_capacity")
        reason = self.denial(order)
        if reason:
            self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason=reason, ts_event=self._clock.timestamp_ns())
            return
        # 市价单按新鲜标记价格验证最小名义金额；不使用默认零价格跳过校验。
        item = self._provider.find(order.instrument_id)
        if order.order_type == OrderType.MARKET:
            mark = await self._http.request("GET", "/fapi/v3/premiumIndex", {"symbol": symbol(order.instrument_id)})
            price = Decimal(mark["markPrice"])
        else:
            price = order.price.as_decimal()
        if not price.is_finite() or price <= 0:
            raise AsterError("invalid_reference_price")
        if item.min_notional and not order.is_reduce_only and price * order.quantity.as_decimal() < item.min_notional.as_decimal():
            self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason="Aster order below minimum notional", ts_event=self._clock.timestamp_ns())
            return
        self._sent.add(order.client_order_id)
        self._unknown.add(order.client_order_id)
        self.generate_order_submitted(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, ts_event=self._clock.timestamp_ns())
        params = {"symbol": symbol(order.instrument_id), "side": order.side.name, "type": order.order_type.name,
            "quantity": str(order.quantity), "newClientOrderId": str(order.client_order_id),
            "positionSide": "BOTH", "reduceOnly": "true" if order.is_reduce_only else "false"}
        if order.order_type == OrderType.LIMIT:
            params.update(price=str(order.price), timeInForce="GTX" if order.is_post_only else order.time_in_force.name)
        try:
            row = await self._http.request("POST", "/fapi/v3/order", params, private=True)
        except AsterError as error:
            if error.unknown or error.venue_code in {"-4111", "-2010"}:
                await self._refresh_order(order.instrument_id, order.client_order_id)
                return
            self._unknown.discard(order.client_order_id)
            self.generate_order_rejected(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason=str(error), ts_event=self._clock.timestamp_ns())
            return
        self._remember(row)
        self.generate_order_accepted(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, venue_order_id=venue_id(row), ts_event=self._clock.timestamp_ns())
        await self._refresh_order(order.instrument_id, order.client_order_id)

    def denial(self, order) -> str | None:
        if (order.contingency_type != ContingencyType.NO_CONTINGENCY or order.order_list_id is not None
                or order.linked_order_ids or order.parent_order_id is not None
                or order.emulation_trigger != TriggerType.NO_TRIGGER):
            return "Aster contingent and emulated orders are unsupported"
        if not re.fullmatch(r"[.A-Za-z0-9:/_-]{1,36}", str(order.client_order_id)):
            return "Aster client order id is invalid"
        if order.order_type not in {OrderType.MARKET, OrderType.LIMIT} or order.is_quote_quantity:
            return "Aster supports base quantity MARKET/LIMIT only"
        if order.time_in_force not in {TimeInForce.GTC, TimeInForce.IOC, TimeInForce.FOK}:
            return "Aster time in force is unsupported"
        if order.order_type == OrderType.MARKET and (order.is_post_only or order.time_in_force == TimeInForce.FOK):
            return "Aster market order flags are unsupported"
        if order.is_post_only and order.time_in_force != TimeInForce.GTC:
            return "Aster post-only requires GTC"
        if not order.is_reduce_only and not self.opening_health_ok():
            return "Aster recovery is pending"
        item = self._provider.find(order.instrument_id)
        if item is None:
            return "Aster instrument is not loaded"
        qty = order.quantity.as_decimal()
        if (qty <= 0 or qty % item.size_increment.as_decimal() or qty < item.min_quantity.as_decimal()
                or qty > item.max_quantity.as_decimal()):
            return "Aster quantity violates contract filters"
        if order.order_type == OrderType.LIMIT and (order.price.as_decimal() <= 0
                or order.price.as_decimal() % item.price_increment.as_decimal()):
            return "Aster price violates contract filters"
        return None

    async def _submit_order_list(self, command) -> None:
        for order in command.order_list.orders:
            self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason="Aster order lists are unsupported", ts_event=self._clock.timestamp_ns())

    async def _modify_order(self, command) -> None:
        self.generate_order_modify_rejected(strategy_id=command.strategy_id, instrument_id=command.instrument_id,
            client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
            reason="Aster modify is unsupported", ts_event=self._clock.timestamp_ns())

    async def _cancel_order(self, command) -> None:
        try:
            await self._http.request("DELETE", "/fapi/v3/order", {"symbol": symbol(command.instrument_id),
                "origClientOrderId": str(command.client_order_id)}, private=True)
        except AsterError as error:
            if not error.unknown and error.venue_code not in {"-2011", "-2013"}:
                self.generate_order_cancel_rejected(strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                    reason=str(error), ts_event=self._clock.timestamp_ns())
                return
        await self._refresh_order(command.instrument_id, command.client_order_id)

    async def _cancel_all_orders(self, command) -> None:
        # 仅撤本地归属的订单，不能用账户级全撤伤及外部挂单。
        from nautilus_trader.execution.messages import CancelOrder
        for order in self._cache.orders_open(venue=Venue("ASTER"), instrument_id=command.instrument_id):
            await self._cancel_order(CancelOrder(trader_id=command.trader_id, strategy_id=order.strategy_id,
                instrument_id=order.instrument_id, client_order_id=order.client_order_id, venue_order_id=order.venue_order_id,
                command_id=UUID4(), ts_init=self._clock.timestamp_ns()))

    async def _batch_cancel_orders(self, command) -> None:
        for item in command.cancels:
            await self._cancel_order(item)

    def _remember(self, row) -> None:
        client, venue = ClientOrderId(str(row["clientOrderId"])), venue_id(row)
        if venue not in self._client_ids and len(self._client_ids) >= 20_000:
            raise AsterError("order_mapping_capacity")
        if ((venue in self._client_ids and self._client_ids[venue] != client)
                or (client in self._venue_ids and self._venue_ids[client] != venue)):
            raise AsterError("order_identity_conflict")
        self._client_ids[venue], self._venue_ids[client] = client, venue
        self._unknown.discard(client)

    async def _read_order(self, identity, client=None, venue=None):
        params = {"symbol": symbol(identity)}
        params.update({"origClientOrderId": str(client)} if client else {"orderId": raw_order_id(venue, identity)})
        # 即使 -2013 也没有证明历史订单不存在；必须让上层保持未决。
        row = await self._http.request("GET", "/fapi/v3/order", params, private=True)
        if row.get("symbol") != symbol(identity) or (client and row.get("clientOrderId") != str(client)):
            raise AsterError("order_identity_conflict")
        self._remember(row)
        return row

    async def _refresh_order(self, identity, client) -> None:
        try:
            row = await self._read_order(identity, client=client)
            trades = await self._http.request("GET", "/fapi/v3/userTrades",
                {"symbol": symbol(identity), "orderId": row["orderId"], "limit": 1000}, private=True)
            if len(trades) >= 1000:
                raise AsterError("order_fill_page_incomplete")
            if (any(t.get("symbol") != row["symbol"] or str(t.get("orderId")) != str(row["orderId"]) for t in trades)
                    or sum((Decimal(t["qty"]) for t in trades), Decimal(0)) != Decimal(row["executedQty"])):
                raise AsterError("order_fills_not_yet_complete")
            for trade in trades:
                report = await self._fill_report(trade)
                self._send_fill_report(report)
            self._send_order_status_report(self._order_report(row))
        except Exception:
            self._lost()
            raise

    async def generate_order_status_report(self, command):
        row = await self._read_order(command.instrument_id, command.client_order_id, command.venue_order_id)
        await self._refresh_order(command.instrument_id, ClientOrderId(row["clientOrderId"]))
        return self._order_report(row)

    async def generate_order_status_reports(self, command):
        params = {"symbol": symbol(command.instrument_id)} if command.instrument_id else {}
        rows = await self._http.request("GET", "/fapi/v3/openOrders", params, private=True)
        partial = [int(row["time"]) for row in rows if Decimal(row["executedQty"]) > 0]
        self._report_start = min(partial) if partial else None
        merged = {(r["symbol"], str(r["orderId"])): r for r in rows}
        if not getattr(command, "open_only", False):
            now = int(time.time() * 1000)
            start = int(command.start.timestamp() * 1000) if command.start else now - 2 * 3600_000
            end = int(command.end.timestamp() * 1000) if command.end else now
            if end - start >= 7 * 86400_000 or start < now - 7 * 86400_000:
                raise AsterError("order_history_window_unverified")
            items = [self._provider.find(command.instrument_id)] if command.instrument_id else self._provider.get_all().values()
            for item in items:
                query = {"symbol": symbol(item.id), "startTime": start, "endTime": end, "limit": 1000}
                previous = -1
                for _ in range(20):
                    page = await self._http.request("GET", "/fapi/v3/allOrders", query, private=True)
                    ids = [int(r["orderId"]) for r in page]
                    if len(ids) != len(set(ids)) or any(i <= previous for i in ids):
                        raise AsterError("order_history_page_did_not_advance")
                    for row in page:
                        merged[(row["symbol"], str(row["orderId"]))] = row
                        if len(merged) > 20_000:
                            raise AsterError("order_history_capacity")
                    if len(page) < 1000:
                        break
                    previous = max(ids)
                    query["orderId"] = previous + 1
                else:
                    raise AsterError("order_history_capacity")
        return [self._order_report(row) for row in merged.values()]

    async def generate_mass_status(self, lookback_mins=None):
        """先读挂单确定部分成交起点，再查成交；不能并发读出不一致的历史窗口。"""
        since = self._clock.utc_now() - timedelta(minutes=lookback_mins) if lookback_mins else None
        command = SimpleNamespace(instrument_id=None, venue_order_id=None, start=since, end=None, open_only=False)
        self.reconciliation_active = True
        try:
            orders = await self.generate_order_status_reports(command)
            fills = await self.generate_fill_reports(command)
            positions = await self.generate_position_status_reports(command)
            mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=self.venue,
                report_id=UUID4(), ts_init=self._clock.timestamp_ns())
            mass.add_order_reports(orders)
            mass.add_fill_reports(fills)
            mass.add_position_reports(positions)
            return mass
        except Exception as error:
            self._lost()
            self._log.warning(f"Aster mass reconciliation failed ({getattr(error, 'venue_code', type(error).__name__)})")
            return None
        finally:
            self.reconciliation_active = False

    def _order_report(self, row):
        self._remember(row)
        identity = InstrumentId.from_str(f"{row['symbol']}-PERP.ASTER")
        item = self._provider.find(identity)
        if item is None or row.get("positionSide") != "BOTH":
            raise AsterError("unmapped_order")
        status = {"NEW": OrderStatus.ACCEPTED, "PARTIALLY_FILLED": OrderStatus.PARTIALLY_FILLED,
                  "FILLED": OrderStatus.FILLED, "CANCELED": OrderStatus.CANCELED,
                  "EXPIRED": OrderStatus.EXPIRED, "EXPIRED_IN_MATCH": OrderStatus.EXPIRED,
                  "REJECTED": OrderStatus.REJECTED}[row["status"]]
        kind = OrderType[row["type"]] if row["type"] in {"MARKET", "LIMIT"} else None
        if kind is None:
            raise AsterError("unsupported_external_order")
        now = self._clock.timestamp_ns()
        return OrderStatusReport(account_id=self.account_id, instrument_id=identity,
            venue_order_id=venue_id(row), client_order_id=ClientOrderId(row["clientOrderId"]),
            order_side=OrderSide[row["side"]], order_type=kind,
            time_in_force=TimeInForce.GTC if row["timeInForce"] == "GTX" else TimeInForce[row["timeInForce"]],
            order_status=status, quantity=item.make_qty(row["origQty"]), filled_qty=item.make_qty(row["executedQty"]),
            report_id=UUID4(), ts_accepted=int(row.get("time", row.get("updateTime", 0))) * 1_000_000,
            ts_last=int(row.get("updateTime", 0)) * 1_000_000, ts_init=now,
            price=item.make_price(row["price"]) if kind == OrderType.LIMIT else None,
            avg_px=Decimal(row["avgPrice"]) if Decimal(row["avgPrice"]) > 0 else None,
            reduce_only=row.get("reduceOnly") is True, post_only=row["timeInForce"] == "GTX")

    async def _fill_report(self, row):
        identity = InstrumentId.from_str(f"{row['symbol']}-PERP.ASTER")
        item = self._provider.find(identity)
        venue = venue_id(row)
        if venue not in self._client_ids:
            await self._read_order(identity, venue=venue)
        return FillReport(account_id=self.account_id, instrument_id=identity, venue_order_id=venue,
            client_order_id=self._client_ids[venue], trade_id=TradeId(f"{row['symbol']}:{row['id']}"),
            order_side=OrderSide[row["side"]], last_qty=item.make_qty(row["qty"]), last_px=item.make_price(row["price"]),
            commission=Money(Decimal(row["commission"]), Currency.from_str(row["commissionAsset"])),
            liquidity_side=LiquiditySide.MAKER if row["maker"] else LiquiditySide.TAKER,
            report_id=UUID4(), ts_event=int(row["time"]) * 1_000_000, ts_init=self._clock.timestamp_ns())

    async def generate_fill_reports(self, command):
        now = int(time.time() * 1000)
        start = int(command.start.timestamp() * 1000) if command.start else now - 2 * 3600_000
        if self._report_start is not None:
            start = min(start, self._report_start)
        end = int(command.end.timestamp() * 1000) if command.end else now
        if start < now - 7 * 86400_000 or end - start > 7 * 86400_000:
            raise AsterError("fill_history_window_unverified")
        items = [self._provider.find(command.instrument_id)] if command.instrument_id else self._provider.get_all().values()
        reports = []
        for item in items:
            params = {"symbol": symbol(item.id), "startTime": start, "endTime": end, "limit": 1000}
            if command.venue_order_id:
                params["orderId"] = raw_order_id(command.venue_order_id, item.id)
            rows = await self._trade_rows(params)
            for row in rows:
                if len(reports) >= 20_000:
                    raise AsterError("fill_history_capacity")
                reports.append(await self._fill_report(row))
        return sorted(reports, key=lambda r: r.ts_event)

    async def _trade_rows(self, params):
        """按成交号推进，保留原时间过滤；重复页或超过容量都不是完整恢复。"""
        start, end = params["startTime"], params["endTime"]
        request = dict(params)
        result = []
        previous = -1
        for _ in range(20):
            rows = await self._http.request("GET", "/fapi/v3/userTrades", request, private=True)
            if not isinstance(rows, list):
                raise AsterError("invalid_fill_page")
            ids = [int(r["id"]) for r in rows]
            if len(ids) != len(set(ids)) or any(i <= previous for i in ids):
                raise AsterError("fill_page_did_not_advance")
            result.extend(r for r in rows if start <= int(r["time"]) <= end)
            if len(rows) < 1000 or any(int(r["time"]) > end for r in rows):
                return result
            if "orderId" in params:
                # 交易所的 orderId 查询优先于 fromId，不能假装这个组合可分页。
                raise AsterError("order_fill_page_incomplete")
            previous = max(ids)
            request = {"symbol": params["symbol"], "fromId": previous + 1, "limit": 1000}
        raise AsterError("fill_history_capacity")

    async def generate_position_status_reports(self, command):
        params = {"symbol": symbol(command.instrument_id)} if command.instrument_id else {}
        rows = await self._http.request("GET", "/fapi/v3/positionRisk", params, private=True)
        if not isinstance(rows, list) or any(r.get("positionSide") != "BOTH" for r in rows):
            raise AsterError("position_mode_unsupported")
        reports = []
        for row in rows:
            identity = InstrumentId.from_str(f"{row['symbol']}-PERP.ASTER")
            item = self._provider.find(identity)
            if item is None:
                if Decimal(row["positionAmt"]) != 0:
                    raise AsterError("unmapped_position")
                continue
            qty = Decimal(row["positionAmt"])
            reports.append(PositionStatusReport(account_id=self.account_id, instrument_id=identity,
                position_side=PositionSide.FLAT if qty == 0 else PositionSide.LONG if qty > 0 else PositionSide.SHORT,
                quantity=item.make_qty(abs(qty)), report_id=UUID4(), ts_last=int(row["updateTime"]) * 1_000_000,
                ts_init=self._clock.timestamp_ns(), avg_px_open=Decimal(row["entryPrice"]) if qty else None))
        expected = {str(i.id) for i in self._provider.get_all().values()}
        if command.instrument_id:
            expected = {str(command.instrument_id)}
        if expected - {str(r.instrument_id) for r in reports}:
            raise AsterError("position_snapshot_incomplete")
        return reports
