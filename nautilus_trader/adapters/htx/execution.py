import asyncio
import json
from collections import OrderedDict
from contextlib import AsyncExitStack
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

from nautilus_trader.adapters.htx import HTX
from nautilus_trader.adapters.htx.algo import AlgoJournal, algo_id, algo_reports, external_open, metadata, parts
from nautilus_trader.adapters.htx.orders import CONDITIONAL, leg_terms, pair_error, terms_error
from nautilus_trader.adapters.htx.order_ids import Intent, OrderIdentities, account_fingerprint, wire_id
from nautilus_trader.adapters.htx.providers import instrument_id, number, order_size, wire_market
from nautilus_trader.adapters.htx.reports import fill_report, order_report, position_report
from nautilus_trader.adapters.htx.transport import HtxError, Stream, report_rows
from nautilus_trader.core.datetime import dt_to_unix_nanos
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.enums import AccountType, ContingencyType, OmsType, OrderSide, OrderStatus, OrderType
from nautilus_trader.model.identifiers import AccountId, ClientId, VenueOrderId
from nautilus_trader.model.objects import AccountBalance, Currency, MarginBalance, Money


DAY_NS = 86400 * 10**9


def require_fill_window(start, end, now, days):
    earliest = now - days * DAY_NS
    if start > end or end > now:
        raise ValueError(f"HTX invalid fill interval {start}..{end}")
    if start < earliest:
        raise ValueError(f"HTX missing verifiable fill history {start}..{min(earliest, end)}")


def check_mode(environment, asset_mode, position_mode):
    allowed = {"demo": {"11", "12"}, "live": {"1", "2"}}
    if asset_mode not in allowed[environment]:
        raise HtxError("account_mode_unsupported", "account", f"unsupported account mode {asset_mode}")
    expected = "net_mode" if environment == "demo" else "single_side"
    if position_mode != expected:
        raise HtxError("position_mode_unsupported", "account", f"requires {expected}; account reports {position_mode}")


class HtxExecutionClient(LiveExecutionClient):
    order_absence_authoritative = False

    def __init__(self, loop, name, config, provider, msgbus, cache, clock):
        super().__init__(loop=loop, client_id=ClientId(name or "HTX"), venue=HTX, oms_type=OmsType.NETTING,
                         account_type=AccountType.MARGIN, base_currency=None, instrument_provider=provider,
                         msgbus=msgbus, cache=cache, clock=clock, config=config)
        self.api = provider.api
        self.provider = provider
        self.markets = {wire_market(i, self.api.environment) for i in
                        (*config.report_instrument_ids, *(config.instrument_provider.load_ids or ()))}
        self.stream = Stream(self.api, True, self._notification, self._restore)
        self.identities = OrderIdentities()
        self.bind_identity = None
        self.expected_account = config.expected_account
        self.startup_ready = asyncio.Event()
        self.startup_ready.set()
        self.reconciliation_fill_start = None
        self.uid = None
        self.trading_permission = None
        self.account_binding = None
        self.healthy = False
        self.connected_once = False
        self.updates = {}
        self.wake = asyncio.Event()
        self.refresh_account = 0
        self.refresh_positions = 0
        self.worker = None
        self.delivered = OrderedDict()
        self.pending = set()
        self.guard = asyncio.Lock()
        self.algo_path = None
        self.algos = None
        self.waiting_legs = {}
        self.algo_updates = 0
        self.external_children = OrderedDict()

    def configure_algo_journal(self, path):
        self.algo_path = path

    def opening_health_ok(self):
        return self.startup_ready.is_set() and self.stream.healthy() and self.healthy and self.trading_permission is True and not self.pending

    def opening_block_reason(self):
        if self.trading_permission is None:
            return "htx_permission_unverified"
        return "resync_pending" if self.trading_permission else "permission_missing"

    def set_account_binding(self, bind_account, fill_start):
        self.bind_identity = bind_account
        self.reconciliation_fill_start = fill_start
        self.startup_ready.clear()

    def complete_startup_reconciliation(self):
        self.startup_ready.set()
        self.wake.set()

    async def _connect(self):
        self.uid, asset_mode, pos_mode = await self.api.identity()
        check_mode(self.api.environment, asset_mode, pos_mode)
        self.account_binding = account_fingerprint(self.api.environment, self.uid)
        if self.expected_account and self.account_binding != self.expected_account:
            raise ValueError("HTX authenticated account differs from the confirmed account")
        self.algos = AlgoJournal(self.algo_path or ":memory:", self.account_binding)
        if self.bind_identity is not None:
            confirmed, pending = self.bind_identity(self.account_binding)
            for row in confirmed:
                self.identities.bind(row["client_order_id"], row["venue_order_id"], row["instrument_id"], row["side"].lower())
            for row in pending:
                intent = Intent(row["client_order_id"], row["instrument_id"], row["side"].lower(),
                                number(row["quantity"]), int(datetime.fromisoformat(row["created_at"]).timestamp() * 10**9),
                                row["order_type"].upper(), number(row["price"]) if row["price"] else None)
                self.identities.add(intent, row["venue_order_id"])
                self.markets.add(wire_market(intent.instrument, self.api.environment))
                if row["state"] in {"submitting", "unresolved"}:
                    self.pending.add(intent.client_id)
        self._set_account_id(AccountId(f"HTX-{self.api.environment}-{self.uid}"))
        self.trading_permission = await self.api.permission(self.uid)
        await self.provider.initialize()
        await self._account()
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self.stream.close)
            await self.stream.start(self.api.private_channels(sorted(self.markets)))
            await self._await_account_registered()
            self.worker = self.create_task(self._run_updates())
            cleanup.pop_all()

    async def _disconnect(self):
        self.healthy = False
        self.connected_once = False
        if self.worker:
            self.worker.cancel()
            await asyncio.gather(self.worker, return_exceptions=True)
        await self.stream.close()
        for _, timer in self.waiting_legs.values():
            timer.cancel()
        self.waiting_legs.clear()
        if self.algos is not None:
            self.algos.db.close()
            self.algos = None

    async def account_summary(self):
        return await self.api.balances()

    async def _account(self):
        rows, _ = await self.account_summary()
        balances, margins = [], []
        for code, total, available, initial, maintenance, _ in rows:
            currency = Currency.from_str(code)
            equity, free = Money(number(total), currency), Money(number(available), currency)
            balances.append(AccountBalance(equity, Money(equity.as_decimal() - free.as_decimal(), currency), free))
            if initial not in (None, "") and maintenance not in (None, ""):
                margins.append(MarginBalance(Money(number(initial), currency), Money(number(maintenance), currency)))
        self.generate_account_state(balances=balances, margins=margins, reported=True, ts_event=self._clock.timestamp_ns())

    async def _query_account(self, command):
        await self._account()

    async def _restore(self):
        self.healthy = False
        if self.connected_once:
            uid, asset, mode = await self.api.identity()
            if uid != self.uid:
                raise ValueError("HTX account identity changed after reconnect")
            check_mode(self.api.environment, asset, mode)
            self.trading_permission = await self.api.permission(uid)
            await self._account()
            if self.startup_ready.is_set():
                self._send_mass_status_report(await self.generate_mass_status(lookback_mins=120))
        self.connected_once = True
        self.healthy = True

    def _symbol(self, row):
        return row["instId"] if self.api.environment == "demo" else row["contract_code"]

    async def _item(self, name):
        suffix = "-USDT-PERP" if self.api.environment == "demo" else "-USDT"
        if not name.endswith(suffix):
            raise ValueError(f"HTX unsupported contract {name}")
        identity = instrument_id(name.removesuffix(suffix))
        item = self.provider.find(identity)
        if item is None:
            await self.provider.load_async(identity)
            item = self.provider.find(identity)
        return item

    def _scope(self, row):
        if self.api.environment == "demo":
            return row.get("instType", "PERP") == "PERP" and self._symbol(row).endswith("-USDT-PERP")
        return row.get("contract_type", "swap") == "swap" and self._symbol(row).endswith("-USDT")

    def _notification(self, message):
        if self.api.environment == "demo":
            channel = message["arg"]["channel"]
            owner = message["arg"].get("uid")
        else:
            channel = message["topic"]
            owner = message.get("uid")
        if owner is not None and str(owner) != self.uid:
            self.healthy = False
            raise ValueError("HTX private stream account mismatch")
        if channel in {"account", "positions"}:
            # 增量只作刷新通知，全量 REST 快照才能证明某个币种或仓位消失。
            self.refresh_account += int(channel == "account")
            self.refresh_positions += int(channel == "positions")
        elif channel in {"orders-algo", "algo_orders"}:
            self.algo_updates += 1
        elif channel in {"orders", "trade_detail", "fills"}:
            rows = message["data"]
            for row in rows if isinstance(rows, list) else [rows]:
                if self._scope(row):
                    key = self._symbol(row), str(row["ordId"] if self.api.environment == "demo" else row["order_id"])
                    pending = self.updates.setdefault(key, [0, []])
                    pending[0] += 1
                    if channel == "trade_detail":
                        pending[1].append(row)
        self.wake.set()

    async def _run_updates(self):
        while True:
            await self.startup_ready.wait()
            await self.wake.wait()
            self.wake.clear()
            result, = await asyncio.gather(self._drain(), return_exceptions=True)
            if isinstance(result, Exception):
                self.healthy = False
                self._log.warning(f"HTX private reconciliation pending: {result}")
                await asyncio.sleep(2)
                self.wake.set()
            else:
                self.healthy = True

    async def _drain(self):
        if self.algo_updates:
            observed = self.algo_updates
            self._send_mass_status_report(await self.generate_mass_status())
            self.algo_updates -= observed
        for key in tuple(self.updates):
            version, pushed = self.updates[key]
            batch = list(pushed)
            await self._sync_order(*key, pushed=batch)
            del pushed[:len(batch)]
            if self.updates[key][0] == version:
                self.updates.pop(key)
        if self.refresh_account:
            observed = self.refresh_account
            await self._account()
            self.refresh_account -= observed
        if self.refresh_positions:
            observed = self.refresh_positions
            # 仓位通知可以早于逐笔成交。完整持仓由节点的周期快照读取，成交只随有明细的订单报告交付。
            await self.generate_position_status_reports(SimpleNamespace(instrument_id=None))
            self.refresh_positions -= observed

    def _report(self, row, item):
        raw = str(row.get("ordId") or row.get("order_id"))
        foreign = self.external_children.get(raw)
        if foreign is not None and foreign[:2] != (str(item.id), row["side"]):
            raise ValueError("HTX external execution order instrument or side mismatch")
        return order_report(row, item, self.account_id, None if foreign else self.identities, self._clock.timestamp_ns())

    def _fill(self, row, item, pushed=False):
        physical = str(row.get("ordId") or row.get("order_id"))
        external = self.external_children.get(physical)
        fill = fill_report(row, item, self.account_id, self.uid, None if external else self.identities,
                           self._clock.timestamp_ns(), pushed=pushed)
        if external and external[:2] != (str(item.id), fill.order_side.name.lower()):
            raise ValueError("HTX external fill instrument or side mismatch")
        link = self.algos.child(str(fill.venue_order_id))
        if link:
            if link["market"] != str(item.id) or link["side"] != fill.order_side.name.lower():
                raise ValueError("HTX child fill conflicts with its conditional instrument or side")
            fill.venue_order_id = VenueOrderId(algo_id(link["parent"], link["role"]))
            fill.client_order_id = self.identities.resolve(str(fill.venue_order_id), None, item.id, link["side"])
        return fill

    async def _per_order_fills(self, order, item):
        end = self._clock.timestamp_ns()
        first = max(order.ts_accepted - 10**9, end - self.api.fill_days * DAY_NS)
        parent = parts(order.venue_order_id)
        venue = self.algos.child_for(*parent) if parent else str(order.venue_order_id)
        if not venue:
            raise ValueError("HTX conditional order is missing a confirmed child ID")
        rows = await self.api.fills(item.raw_symbol.value, first, end, venue)
        fills = self._unique(self._fill(row, item) for row in rows)
        if (any(f.venue_order_id != order.venue_order_id for f in fills)
                or sum((f.last_qty.as_decimal() for f in fills), Decimal(0)) != order.filled_qty.as_decimal()):
            raise ValueError(f"HTX incomplete fill history for {order.venue_order_id}, {first}..{end}")
        return fills

    @staticmethod
    def _unique(fills):
        seen = {}
        for fill in fills:
            old = seen.setdefault(fill.trade_id, fill)
            if (old.account_id, old.instrument_id, old.venue_order_id, old.last_qty, old.last_px,
                old.commission, old.order_side) != (fill.account_id, fill.instrument_id, fill.venue_order_id,
                                                    fill.last_qty, fill.last_px, fill.commission, fill.order_side):
                raise ValueError(f"HTX conflicting fill {fill.trade_id}")
        return sorted(seen.values(), key=lambda f: f.ts_event)

    async def _sync_order(self, name, venue_id, client_id=None, pushed=(), *, notification=True):
        async with self.guard:
            parent = parts(venue_id)
            saved = self.algos.client(client_id) if client_id else None
            link = self.algos.child(venue_id) if venue_id and not parent else None
            if parent or saved or link:
                return await self._sync_algo(name, parent, saved, link, client_id, notification)
            key = wire_id(client_id) if client_id else None
            row = await self.api.lookup(name, venue_id, key)
            if not row and (venue_id or key in self.identities.by_wire):
                venue_field, key_field = (("ordId", "clOrdId") if self.api.environment == "demo"
                                          else ("order_id", "client_order_id"))
                candidates = [r for r in await self.api.open_orders() if self._symbol(r) == name
                              and (str(r[venue_field]) == venue_id or (key and str(r.get(key_field)) == key))]
                if len(candidates) > 1:
                    raise ValueError("HTX ambiguous order lookup")
                row = candidates[0] if candidates else None
            if not row:
                raise ValueError(f"HTX order lookup pending for {name} {venue_id or client_id}")
            item = await self._item(name)
            if row.get("algoClOrdId") or row.get("order_source") in {"trigger", "tpsl", "trailing_stop", "algo"}:
                await self._algo_rows(name, self._window(SimpleNamespace(start=None, end=None)))
                raw_id = str(row.get("ordId") or row["order_id"])
                link = self.algos.child(raw_id)
                if link:
                    return await self._sync_algo(name, None, None, link, client_id, notification)
                if raw_id not in self.external_children:
                    raise ValueError("HTX execution order is waiting for its conditional parent")
            report = self._report(row, item)
            if ((venue_id and str(report.venue_order_id) != venue_id)
                    or (client_id and str(report.client_order_id) != str(client_id))):
                raise ValueError("HTX order lookup identity mismatch")
            fills = [self._fill(r, item, pushed=True) for r in pushed]
            if report.filled_qty.as_decimal():
                fills.extend(await self._per_order_fills(report, item))
            fills = self._unique(fills)
            if sum((f.last_qty.as_decimal() for f in fills), Decimal(0)) != report.filled_qty.as_decimal():
                raise ValueError(f"HTX order snapshot and fills are not yet consistent: {report.venue_order_id}")
            for fill in fills:
                old = self.delivered.get(fill.trade_id)
                if old is not None:
                    self._unique([old, fill])
                self.delivered[fill.trade_id] = fill
                if len(self.delivered) > 20000:
                    self.delivered.popitem(last=False)
            if report.client_order_id:
                self.pending.discard(str(report.client_order_id))
            if self.startup_ready.is_set() and (notification or fills):
                mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=HTX,
                                           report_id=UUID4(), ts_init=self._clock.timestamp_ns())
                mass.add_fill_reports(fills)
                mass.add_order_reports([report])
                self._send_mass_status_report(mass)
            return report

    async def generate_order_status_report(self, command):
        name = wire_market(command.instrument_id, self.api.environment)
        client = str(command.client_order_id) if command.client_order_id else None
        venue = str(command.venue_order_id) if command.venue_order_id else self.identities.venue_ids.get(client)
        return await self._sync_order(name, venue, client, notification=False)

    def _window(self, command):
        end = dt_to_unix_nanos(command.end) if command.end else self._clock.timestamp_ns()
        start = dt_to_unix_nanos(command.start) if command.start else end - 2 * 3600 * 10**9
        return start, end

    def _markets(self, command):
        return {wire_market(command.instrument_id, self.api.environment)} if command.instrument_id else self.markets

    async def _algo_rows(self, name=None, window=None):
        rows = await self.api.algo_orders(name, window)
        return await self._project_algos(rows, {})

    async def _project_algos(self, rows, regular, external=None):
        reports = {}
        for row in rows:
            if not self._scope(row):
                continue
            name = self._symbol(row)
            item = await self._item(name)
            parent, echo, _, children, _, size, _, _ = metadata(row, item)
            if not self.algos.observe(parent, echo):
                if not parent.isdigit() or any(not child.isdigit() for child in children):
                    raise ValueError("HTX external conditional order has invalid exchange identities")
                for child in children:
                    identity = (str(item.id), row["side"], parent)
                    if self.algos.child(child) or self.external_children.setdefault(child, identity) != identity:
                        raise ValueError("HTX external child conflicts with an existing order identity")
                    if len(self.external_children) > 20000:
                        self.external_children.popitem(last=False)
                if external is not None and row["state"] == "active":
                    external[parent] = external_open(row, item, parent, size)
                continue
            legs = algo_reports(row, item, self.account_id, self.algos, self._clock.timestamp_ns())
            for report, child in legs:
                parent, role = parts(report.venue_order_id)
                if child:
                    raw = regular.get((name, child)) or await self.api.lookup(name, child, None)
                    if not raw or self._symbol(raw) != name or str(raw.get("ordId") or raw.get("order_id")) != child:
                        raise ValueError("HTX triggered order has no matching execution report")
                    result = order_report(raw, item, self.account_id, None, self._clock.timestamp_ns())
                    expected_type = OrderType.LIMIT if report.price is not None else OrderType.MARKET
                    if (result.order_side != report.order_side or result.quantity != report.quantity
                            or result.reduce_only != report.reduce_only or result.order_type != expected_type
                            or result.price != report.price or child in self.external_children):
                        raise ValueError("HTX conditional and execution order terms disagree")
                    if raw.get("algoClOrdId") and raw["algoClOrdId"] != (echo or self.algos.request_for(parent)):
                        raise ValueError("HTX child names another conditional request")
                    self.algos.bind_child(parent, role, child, str(item.id), row["side"])
                    if result.order_status != OrderStatus.ACCEPTED or report.order_type not in {
                            OrderType.STOP_LIMIT, OrderType.LIMIT_IF_TOUCHED}:
                        report.order_status = result.order_status
                    report.filled_qty = result.filled_qty
                    report.leaves_qty = result.leaves_qty
                    report.avg_px = result.avg_px
                    report.ts_triggered = report.ts_last
                    report.ts_last = max(report.ts_last, result.ts_last)
                self.algos.bind_receipts(str(echo or self.algos.request_for(parent)), [parent])
                client = str(report.client_order_id)
                self.identities.bind(client, str(report.venue_order_id), item.id, report.order_side.name.lower())
                self.pending.discard(client)
                if report.order_status in {OrderStatus.CANCELED, OrderStatus.REJECTED, OrderStatus.FILLED}:
                    self.algos.settle(client)
                old = reports.get(report.venue_order_id)
                if old is None or old.ts_last <= report.ts_last:
                    reports[report.venue_order_id] = report
        return reports

    async def _sync_algo(self, name, parent, saved, link, client_id, notification):
        if link:
            parent = (link["parent"], link["role"])
        key = saved["request"] if saved else None
        if parent:
            role = parent[1]
        else:
            roles = list(self.algos.legs(key))
            if not roles:
                raise ValueError("HTX conditional request has no recoverable terms")
            role = "tpsl" if len(roles) == 2 else roles[0]
        rows = await self.api.lookup_algo(name, parent[0] if parent else None, key, role)
        reports = await self._project_algos(rows, {})
        matches = [r for r in reports.values() if (not parent or str(r.venue_order_id) == algo_id(*parent))
                   and (not client_id or str(r.client_order_id) == client_id)]
        if len(matches) != 1:
            raise ValueError("HTX conditional order is awaiting a unique venue report")
        report = matches[0]
        if self.startup_ready.is_set() and (notification or report.filled_qty.as_decimal()):
            mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=HTX,
                                      report_id=UUID4(), ts_init=self._clock.timestamp_ns())
            mass.add_order_reports(list(reports.values()))
            for entry in reports.values():
                if entry.filled_qty.as_decimal():
                    mass.add_fill_reports(await self._per_order_fills(entry, await self._item(name)))
            self._send_mass_status_report(mass)
        return report

    async def generate_order_status_reports(self, command):
        reports = await self._list_orders(command)
        if not self.startup_ready.is_set():
            return reports
        for index, report in enumerate(reports):
            if not report.filled_qty.as_decimal():
                continue
            client = report.client_order_id or self._cache.client_order_id(report.venue_order_id)
            local = self._cache.order(client) if client else None
            if local is None or local.filled_qty < report.filled_qty:
                # 轮询也先提交有真实逐笔的完整报告，原生引擎无需按数量差推算成交。
                reports[index] = await self._sync_order(wire_market(report.instrument_id, self.api.environment),
                                                        str(report.venue_order_id))
        return reports

    async def generate_account_order_status_reports(self, command):
        external = {}
        reports = await self._list_orders(command, external)
        return [*reports, *external.values()]

    async def _list_orders(self, command, external=None):
        rows = list(await self.api.open_orders())
        algo = list(await self.api.algo_orders())
        markets = self._markets(command)
        if not command.open_only:
            start, end = self._window(command)
            for name in sorted(markets):
                rows.extend(await self.api.history(name, start, end))
                algo.extend(await self.api.algo_orders(name, (start, end)))
        if command.instrument_id:
            algo = [row for row in algo if self._symbol(row) in markets]
        regular = {(self._symbol(row), str(row.get("ordId") or row.get("order_id"))): row for row in rows if self._scope(row)}
        reports = await self._project_algos(algo, regular, external)
        if not command.open_only and hasattr(self.api, "algo_history_days"):
            cutoff = self._clock.timestamp_ns() - self.api.algo_history_days * DAY_NS
            if start < cutoff:
                checked = {str(report.client_order_id) for report in reports.values() if report.client_order_id}
                for missing in self.algos.awaiting_before(cutoff):
                    terms = json.loads(missing["terms"])
                    name = wire_market(terms["instrument"], self.api.environment)
                    if name in markets and missing["client"] not in checked:
                        detail = await self.api.lookup_algo(name, missing["parent"], missing["request"], missing["role"])
                        found = await self._project_algos(detail, regular)
                        if not any(str(report.client_order_id) == missing["client"] for report in found.values()):
                            raise ValueError("HTX conditional order outside history has no verified outcome")
                        reports.update(found)
        for row in rows:
            if not self._scope(row) or (command.instrument_id and self._symbol(row) not in markets):
                continue
            child = self.algos.child(str(row.get("ordId") or row.get("order_id")))
            if child:
                canonical = VenueOrderId(algo_id(child["parent"], child["role"]))
                if canonical not in reports:
                    detail = await self.api.lookup_algo(self._symbol(row), child["parent"], None, child["role"])
                    reports.update(await self._project_algos(detail, regular))
                    if canonical not in reports:
                        raise ValueError("HTX missing conditional parent of a reported execution order")
                continue
            raw_id = str(row.get("ordId") or row.get("order_id"))
            if row.get("algoClOrdId") or row.get("order_source") in {"trigger", "tpsl", "trailing_stop", "algo"}:
                if raw_id not in self.external_children:
                    await self._algo_rows(self._symbol(row), self._window(command))
                    link = self.algos.child(raw_id)
                    if link:
                        detail = await self.api.lookup_algo(self._symbol(row), link["parent"], None, link["role"])
                        reports.update(await self._project_algos(detail, regular))
                        continue
                    if raw_id not in self.external_children:
                        raise ValueError("HTX execution order is waiting for its conditional parent")
            report = self._report(row, await self._item(self._symbol(row)))
            previous = reports.get(report.venue_order_id)
            if previous is not None and (previous.instrument_id, previous.order_side, previous.quantity) != (
                    report.instrument_id, report.order_side, report.quantity):
                raise ValueError(f"HTX conflicting order identity {report.venue_order_id}")
            if previous is None or previous.ts_last <= report.ts_last:
                reports[report.venue_order_id] = report
        return [report for report in reports.values() if not command.open_only or report.is_open]

    async def generate_fill_reports(self, command):
        return await self._fill_reports(command, resolve_algos=True)

    async def _fill_reports(self, command, *, resolve_algos):
        start, end = self._window(command)
        require_fill_window(start, end, self._clock.timestamp_ns(), self.api.fill_days)
        fills = []
        for name in sorted(self._markets(command)):
            item = await self._item(name)
            venue = str(command.venue_order_id) if command.venue_order_id else None
            if parent := parts(venue):
                venue = self.algos.child_for(*parent)
                if not venue:
                    continue
            rows = await self.api.fills(name, start, end, venue)
            if resolve_algos and any(
                not self.identities.by_venue.get(raw) and not self.algos.child(raw) and raw not in self.external_children
                for row in rows if (raw := str(row.get("ordId") or row.get("order_id")))):
                await self._algo_rows(name, (start, end))
            fills.extend(self._fill(row, item) for row in rows)
        return self._unique(fills)

    async def generate_position_status_reports(self, command):
        covered = set(self._markets(command))
        if not command.instrument_id:
            params = getattr(command, "params", None) or {}
            covered.update(wire_market(i, self.api.environment) for i in params.get("report_instrument_ids", ()))
        reports = {}
        for row in report_rows(await self.api.positions(), "positions"):
            if not self._scope(row):
                continue
            name = self._symbol(row)
            if command.instrument_id and name not in covered:
                continue
            if name in reports:
                raise ValueError(f"HTX conflicting positions for {name}")
            reports[name] = position_report(row, await self._item(name), self.account_id, self._clock.timestamp_ns())
        for name in covered - reports.keys():
            reports[name] = position_report(None, await self._item(name), self.account_id, self._clock.timestamp_ns())
        return list(reports.values())

    async def generate_mass_status(self, lookback_mins=None):
        end = self._clock.utc_now()
        start = end - timedelta(minutes=lookback_mins or 120)
        if self.reconciliation_fill_start is not None:
            start = self.reconciliation_fill_start(start)
        request = SimpleNamespace(instrument_id=None, venue_order_id=None, start=start,
                                  end=end, open_only=False)
        first, last = self._window(request)
        require_fill_window(first, last, self._clock.timestamp_ns(), self.api.fill_days)
        orders = await self._list_orders(request)
        fills = await self._fill_reports(request, resolve_algos=False)
        positions = await self.generate_position_status_reports(request)
        by_order = {}
        for fill in fills:
            by_order.setdefault(fill.venue_order_id, []).append(fill)
        for order in orders:
            have = sum((f.last_qty.as_decimal() for f in by_order.get(order.venue_order_id, [])), Decimal(0))
            if have != order.filled_qty.as_decimal():
                item = await self._item(wire_market(order.instrument_id, self.api.environment))
                by_order[order.venue_order_id] = await self._per_order_fills(order, item)
            if order.client_order_id:
                self.pending.discard(str(order.client_order_id))
        mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=HTX, report_id=UUID4(),
                                   ts_init=self._clock.timestamp_ns())
        mass.add_fill_reports(self._unique(f for group in by_order.values() for f in group))
        mass.add_order_reports(orders)
        mass.add_position_reports(positions)
        return mass

    def _deny(self, order, reason):
        self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                                   client_order_id=order.client_order_id, reason=reason, ts_event=self._clock.timestamp_ns())

    def _expire_leg(self, client):
        waiting = self.waiting_legs.pop(client, None)
        if waiting:
            order, timer = waiting
            timer.cancel()
            self._deny(order, "Matching HTX OCO leg did not reach execution")

    async def _collect_oco(self, order, item):
        peers = order.linked_order_ids or ()
        if (order.contingency_type != ContingencyType.OCO or len(peers) != 1 or peers[0] == order.client_order_id
                or not order.is_reduce_only or not order.order_list_id or order.parent_order_id is not None):
            self._deny(order, "HTX supports reciprocal OCO exits; OUO partial-fill updates are unavailable")
            return
        if order.client_order_id in self.waiting_legs:
            return
        waiting = self.waiting_legs.pop(peers[0], None)
        if waiting is None:
            peer = self._cache.order(peers[0])
            if peer is not None and peer.is_closed:
                self._deny(order, "Matching HTX OCO leg is closed")
                return
            timer = self._loop.call_later(5.0, self._expire_leg, order.client_order_id)
            self.waiting_legs[order.client_order_id] = order, timer
            return
        peer, timer = waiting
        timer.cancel()
        await self._submit_algos((peer, order), item)

    async def _submit_algos(self, orders, item):
        error = pair_error(*orders, item) if len(orders) == 2 else terms_error(orders[0], item)
        if not self.algo_path:
            error = "HTX conditional orders require the account's persistent order journal"
        if error:
            for order in orders:
                self._deny(order, error)
            return
        if any(self.algos.client(str(order.client_order_id)) for order in orders):
            self.algo_updates += 1
            self.wake.set()
            return
        legs = sorted((leg_terms(order, item) for order in orders), key=lambda leg: leg["role"])
        key = self.algos.remember(legs)
        body = self.api.algo_body(item.raw_symbol.value, key, legs)
        for order in orders:
            self.pending.add(str(order.client_order_id))
            self.generate_order_submitted(strategy_id=order.strategy_id, instrument_id=item.id,
                                          client_order_id=order.client_order_id, ts_event=self._clock.timestamp_ns())
        reply, = await asyncio.gather(self.api.write_algo(body), return_exceptions=True)
        if isinstance(reply, HtxError) and not reply.outcome_unknown:
            self.algos.reject(key)
            for order in orders:
                self.pending.discard(str(order.client_order_id))
                self.generate_order_rejected(strategy_id=order.strategy_id, instrument_id=item.id,
                                             client_order_id=order.client_order_id, reason=str(reply), ts_event=self._clock.timestamp_ns())
            return
        if isinstance(reply, asyncio.CancelledError):
            raise reply
        if isinstance(reply, Exception):
            self._log.warning(f"HTX conditional submission outcome unknown for {key}: {reply}")
        else:
            self.algos.bind_receipts(key, reply)
            if len(reply) == 1 and (len(orders) == 1 or self.api.environment == "demo"):
                for order in orders:
                    role = leg_terms(order, item)["role"]
                    venue = algo_id(reply[0], role)
                    self.identities.bind(str(order.client_order_id), venue, item.id, order.side.name.lower())
                    self.pending.discard(str(order.client_order_id))
                    if not order.is_closed and order.venue_order_id is None:
                        self.generate_order_accepted(strategy_id=order.strategy_id, instrument_id=item.id,
                            client_order_id=order.client_order_id, venue_order_id=VenueOrderId(venue), ts_event=self._clock.timestamp_ns())
        self.algo_updates += 1
        self.wake.set()

    async def _submit_order(self, command):
        order = command.order
        client = str(order.client_order_id)
        if order.is_closed or client in self.pending or client in self.identities.venue_ids:
            return
        item = await self._item(wire_market(order.instrument_id, self.api.environment))
        error = terms_error(order, item)
        if order.contingency_type not in (ContingencyType.NO_CONTINGENCY, ContingencyType.OCO):
            error = "HTX cannot maintain the requested linked order on partial fills"
        permitted = (self.trading_permission is True and self.is_connected) if order.is_reduce_only else self.opening_health_ok()
        if error or not permitted:
            self._deny(order, error or "HTX trading permission or reconciliation pending")
            return
        if order.contingency_type != ContingencyType.NO_CONTINGENCY or order.linked_order_ids or order.parent_order_id:
            await self._collect_oco(order, item)
            return
        if order.order_type in CONDITIONAL:
            await self._submit_algos((order,), item)
            return
        now = self._clock.timestamp_ns()
        price = order.price.as_decimal() if order.order_type == OrderType.LIMIT else None
        side = order.side.name.lower()
        intent = Intent(client, str(item.id), side, order.quantity.as_decimal(), now, order.order_type.name, price)
        existing = self.identities.by_wire.get(wire_id(client))
        if existing is not None and existing.client_id != client:
            self._deny(order, "HTX client order ID collision")
            return
        key = self.identities.add(intent)
        name = item.raw_symbol.value
        body = self.api.order_body(name, key, side, intent.order_type, order.time_in_force.name,
                                   order.is_post_only, order.is_reduce_only, order_size(item, order.quantity),
                                   format(price, "f") if price is not None else None)
        self.pending.add(client)
        self.generate_order_submitted(strategy_id=order.strategy_id, instrument_id=item.id, client_order_id=order.client_order_id,
                                      ts_event=now)
        value, = await asyncio.gather(self.api.write(body), return_exceptions=True)
        if isinstance(value, HtxError) and not value.outcome_unknown:
            self.pending.discard(client)
            self.generate_order_rejected(strategy_id=order.strategy_id, instrument_id=item.id,
                                         client_order_id=order.client_order_id, reason=str(value), ts_event=self._clock.timestamp_ns())
        elif isinstance(value, BaseException):
            self._log.warning(f"HTX submission outcome unknown for {client}; reconciling by its original ID")
        else:
            self.identities.bind(client, value, item.id, side)
            self.pending.discard(client)
            if not order.is_closed and order.venue_order_id is None:
                self.generate_order_accepted(strategy_id=order.strategy_id, instrument_id=item.id,
                                             client_order_id=order.client_order_id, venue_order_id=VenueOrderId(value),
                                             ts_event=self._clock.timestamp_ns())

    async def _submit_order_list(self, command):
        orders = command.order_list.orders
        if len(orders) == 2:
            item = await self._item(wire_market(orders[0].instrument_id, self.api.environment))
            error = pair_error(*orders, item)
            if error is None and self.is_connected and self.trading_permission is True:
                await self._submit_algos(orders, item)
                return
        else:
            error = "HTX accepts a native OCO pair of reduce-only exits"
        for order in orders:
            self._deny(order, error or "HTX private trading permission or connection unavailable")

    async def _modify_order(self, command):
        self.generate_order_modify_rejected(strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                                            client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                                            reason="HTX modification is unsupported", ts_event=self._clock.timestamp_ns())

    async def _cancel_protection(self, name, parent, saved, client):
        report = await self._sync_algo(name, parent, saved, None, client, False)
        if not report.is_open:
            return
        parent = parts(report.venue_order_id)
        child = self.algos.child_for(*parent)
        if child:
            await self.api.cancel(name, child, None)
            return
        reply, = await asyncio.gather(self.api.cancel_algo(name, parent[0]), return_exceptions=True)
        if reply is None:
            return
        if isinstance(reply, asyncio.CancelledError):
            raise reply
        # 条件单在撤单到达前触发时，核实同一笔执行单并撤掉剩余数量。
        current = await self._sync_algo(name, parent, saved, None, client, False)
        if current.is_open:
            child = self.algos.child_for(*parent)
            if not child:
                raise reply
            await self.api.cancel(name, child, None)

    async def _cancel_order(self, command):
        client = str(command.client_order_id)
        if command.client_order_id in self.waiting_legs:
            self._expire_leg(command.client_order_id)
            return
        name = wire_market(command.instrument_id, self.api.environment)
        venue = str(command.venue_order_id) if command.venue_order_id else self.identities.venue_ids.get(client)
        parent = parts(venue)
        saved = self.algos.client(client)
        if parent or saved:
            result, = await asyncio.gather(self._cancel_protection(name, parent, saved, client), return_exceptions=True)
            if isinstance(result, HtxError) and not result.outcome_unknown:
                self.generate_order_cancel_rejected(strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                    client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                    reason=str(result), ts_event=self._clock.timestamp_ns())
            elif isinstance(result, asyncio.CancelledError):
                raise result
            elif isinstance(result, Exception):
                self._log.warning(f"HTX conditional cancel outcome unknown for {client}: {result}")
            self.algo_updates += 1
            self.wake.set()
            return
        result, = await asyncio.gather(self.api.cancel(name, venue, wire_id(client)), return_exceptions=True)
        if isinstance(result, HtxError) and not result.outcome_unknown:
            self.generate_order_cancel_rejected(strategy_id=command.strategy_id, instrument_id=command.instrument_id,
                                                client_order_id=command.client_order_id, venue_order_id=command.venue_order_id,
                                                reason=str(result), ts_event=self._clock.timestamp_ns())
        elif isinstance(result, BaseException):
            await self._sync_order(name, venue, client)
        else:
            pending = self.updates.setdefault((name, result), [0, []])
            pending[0] += 1
            self.wake.set()

    async def _cancel_all_orders(self, command):
        for order in self._cache.orders_open(venue=HTX, instrument_id=command.instrument_id, strategy_id=command.strategy_id):
            if command.order_side in (OrderSide.NO_ORDER_SIDE, order.side):
                await self._cancel_order(order)

    async def _batch_cancel_orders(self, command):
        for cancel in command.cancels:
            await self._cancel_order(cancel)
