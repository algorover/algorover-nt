import asyncio
import time
from collections import OrderedDict
from contextlib import AsyncExitStack
from datetime import timedelta
from decimal import Decimal
from functools import partial
from types import SimpleNamespace
from weakref import WeakValueDictionary

from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import ExecutionMassStatus, PositionStatusReport
from nautilus_trader.live.execution_client import LiveExecutionClient
from nautilus_trader.model.currencies import USDC
from nautilus_trader.model.enums import AccountType, ContingencyType, OmsType, OrderSide, OrderType, PositionSide
from nautilus_trader.model.identifiers import AccountId, ClientId, ClientOrderId, VenueOrderId
from nautilus_trader.model.objects import AccountBalance, MarginBalance, Money

from nautilus_trader.adapters.coinbase_intl.constants import COINBASE_INTL, COINBASE_INTL_VENUE
from nautilus_trader.adapters.coinbase_intl.history import order_history, remember_order, trade_history, triggered_execution_id
from nautilus_trader.adapters.coinbase_intl.orders import (
    GroupEdit, LIMIT_TYPES, LINK_CONDITIONS, ORDER_TYPES, SEND_TRIGGERS, TRIGGER_TYPES,
    amend_parameters, amended_terms_match, order_parameters, protection_parameters,
)
from nautilus_trader.adapters.coinbase_intl.protection import ProtectionJournal, expected_terms, report_linkage
from nautilus_trader.adapters.coinbase_intl.reports import SIDES, account_amounts, fill_report, filled_amount, order_report, position_report, required_id
from nautilus_trader.adapters.coinbase_intl.sdk import CoinbaseRest, CoinbaseStream, permission_refusal, private_channels, sdk_result
from nautilus_trader.adapters.coinbase_intl.symbol import coinbase_instrument_id, instrument_name

def __getattr__(name):
    # 保留旧调用方的频道常量，单独导入订单转换函数时无需安装 SDK。
    if name == "PRIVATE_CHANNELS":
        return private_channels()
    raise AttributeError(name)


def match_order_label(rows, name, label, expected, known_id=None, exchange_group=None):
    matches = [row for row in rows if row.get("label") == label and row["instrument_name"] == name]
    verified_parent = False
    if known_id is not None:
        children = [r for r in matches if str(r.get("trigger_order_id") or "") == str(known_id)]
        matches = children or [r for r in matches if required_id(r, "order_id") == str(known_id)]
    elif len(matches) == 2:
        parents = [r for r in matches if not r.get("trigger_order_id")]
        if len(parents) == 1:
            parent = parents[0]
            match_order_label([parent], name, label, expected, exchange_group=exchange_group)
            matches = [r for r in matches if str(r.get("trigger_order_id") or "") == required_id(parent, "order_id")]
            verified_parent = True
    if len(matches) != 1 or expected is None:
        raise ValueError("Coinbase order label is missing or ambiguous")
    row = matches[0]
    kind = ORDER_TYPES[row.get("original_order_type") or row["order_type"]]
    child = bool(row.get("trigger_order_id")) and (known_id is not None or verified_parent)
    if exchange_group is not None and str(row.get("oco_ref")) != exchange_group and not child:
        raise ValueError("Coinbase order label belongs to a different protection group")
    expected_kind = OrderType[expected["order_type"]]
    valid_kinds = {expected_kind}
    if child and expected_kind in TRIGGER_TYPES:
        valid_kinds.add(OrderType.LIMIT if expected_kind in LIMIT_TYPES else OrderType.MARKET)
    if (row["direction"].upper() != expected["side"] or kind not in valid_kinds
            or int(row["creation_timestamp"]) < expected["created_ms"]):
        raise ValueError("Coinbase order label does not identify the local intent")
    # 已确认的场所编号允许合法的改单和交易所联动减量。首次仅凭标签认领必须核对原条款。
    if known_id is None and not child:
        qty, requested = Decimal(str(row["amount"])), Decimal(str(expected["quantity"]))
        linked_reduction = (exchange_group is not None and str(row.get("oco_ref")) == exchange_group
                            and row.get("reduce_only") is True and 0 < qty <= requested)
        if qty != requested and not linked_reduction:
            raise ValueError("Coinbase order quantity does not identify the local intent")
        if ("reduce_only" in expected and (row.get("reduce_only") is True) != expected["reduce_only"]
                or "time_in_force" in expected and row["time_in_force"] != expected["time_in_force"]):
            raise ValueError("Coinbase order flags do not identify the local intent")
        if expected_kind in LIMIT_TYPES and Decimal(str(row["price"])) != Decimal(str(expected["price"])):
            raise ValueError("Coinbase order price does not identify the local intent")
        if expected_kind in TRIGGER_TYPES:
            field = "trigger_offset" if expected_kind == OrderType.TRAILING_STOP_MARKET else "trigger_price"
            if expected.get(field) is None or Decimal(str(row[field])) != Decimal(str(expected[field])) or row.get("trigger") != expected.get("trigger"):
                raise ValueError("Coinbase trigger does not identify the local intent")
    return row


class CoinbaseIntlExecutionClient(LiveExecutionClient):
    def __init__(self, loop, provider, name, config, msgbus, cache, clock):
        super().__init__(loop=loop, client_id=ClientId(name or COINBASE_INTL), venue=COINBASE_INTL_VENUE,
            oms_type=OmsType.NETTING, account_type=AccountType.MARGIN, base_currency=USDC,
            instrument_provider=provider, msgbus=msgbus, cache=cache, clock=clock, config=config)
        self._provider = provider
        self._rest = CoinbaseRest(config.proxy_url, api_key=config.api_key, api_secret=config.api_secret)
        # 余额查询使用独立会话，避免排在订单和成交历史分页后面。
        self._balance_rest = CoinbaseRest(config.proxy_url, api_key=config.api_key, api_secret=config.api_secret)
        self._stream = CoinbaseStream(loop, config.proxy_url, self._notification, self._restore, self._log,
                                      api_key=config.api_key, api_secret=config.api_secret)
        self._private_channels = private_channels()
        self._report_ids = {coinbase_instrument_id(instrument_name(str(i))) for i in config.report_instrument_ids}
        self._pending = {}
        self._unknown = set()
        self._protection_path = config.protection_state_path
        self._protection = None
        self._waiting_legs = {}
        self._settled = {}
        self._group_sizes = {}
        self._unclaimed = {}
        self._control_locks = WeakValueDictionary()
        self._disconnecting = False
        self._bound = OrderedDict()
        self._delivered = OrderedDict()
        self._writes = set()
        self._tickets = {}
        self._change = asyncio.Event()
        self._changed_orders = {}
        self._changed_positions = {}
        self._revision = 0
        self._sync_lock = asyncio.Lock()
        self._maintain = None
        self._healthy_at = 0.0
        self._last_full = 0.0
        self._trade_allowed = None
        self._report_start = None
        self._journal_orders = {}
        self._startup_reconciliation_pending = False

    @property
    def trading_permission(self) -> bool | None:
        return self._trade_allowed

    def opening_health_ok(self):
        return (not self._startup_reconciliation_pending and self._healthy_at > 0
                and self._stream.ready and self._trade_allowed is True and not self._unknown and not self._group_sizes
                and time.monotonic() - self._healthy_at < 65)

    def configure_protection_journal(self, path):
        if self._protection is not None:
            raise RuntimeError("Coinbase protection storage is already open")
        self._protection_path = path

    def configure_startup_reconciliation(self, orders):
        # Host 在连接前提供同账户已确认的编号。保留原单身份，订单对象由完整对账正常创建。
        if self.is_connected:
            raise RuntimeError("Coinbase startup reconciliation must be configured before connecting")
        identities = {}
        for row in orders:
            venue_id = VenueOrderId(row["venue_order_id"])
            binding = (instrument_name(row["instrument_id"]), row["side"], ClientOrderId(row["client_order_id"]))
            if venue_id in identities and identities[venue_id] != binding:
                raise ValueError("Conflicting Coinbase journal order identities")
            identities[venue_id] = binding
        self._journal_orders = identities
        self._startup_reconciliation_pending = True

    async def complete_startup_reconciliation(self):
        if not self._startup_reconciliation_pending:
            return
        self._startup_reconciliation_pending = False
        if self._change.is_set() or self._unknown:
            # 长窗口已应用，补读其间到达的私流更新和待确认保护单。
            await self._sync_account(full=True)
        else:
            self._healthy_at = self._last_full = time.monotonic()

    async def _connect(self):
        self._disconnecting = False
        async with AsyncExitStack() as cleanup:
            cleanup.push_async_callback(self._provider.client.close)
            cleanup.push_async_callback(self._rest.close)
            cleanup.push_async_callback(self._balance_rest.close)
            cleanup.push_async_callback(self._stream.close)
            await self._provider.initialize()
            await self._account()
            await self._stream.start(self._private_channels)
            await self._await_account_registered()
            self._maintain = self.create_task(self._watch_account())
            cleanup.pop_all()

    async def _disconnect(self):
        self._healthy_at = 0
        self._disconnecting = True
        for event in self._settled.values():
            event.set()
        for client in tuple(self._waiting_legs):
            self._expire_leg(client)
        if self._maintain is not None:
            self._maintain.cancel()
            await asyncio.gather(self._maintain, return_exceptions=True)
        await self._stream.close()
        if self._writes:
            await asyncio.gather(*tuple(self._writes), return_exceptions=True)
        await self._rest.close()
        await self._balance_rest.close()
        await self._provider.client.close()
        if self._protection is not None:
            self._protection.close()
            self._protection = None

    async def _account(self):
        summary = await self.account_summary()
        account = AccountId(f"{COINBASE_INTL}-{required_id(summary, 'id')}")
        if self.account_id is None:
            self._set_account_id(account)
        elif self.account_id != account:
            raise ValueError("Coinbase credentials now identify another account")
        if self._protection_path is not None and self._protection is None:
            self._protection = ProtectionJournal(self._protection_path, account)
            self._unknown.update(self._protection.unconfirmed())
        total, available, initial, maintenance = account_amounts(summary)
        self.generate_account_state(
            balances=[AccountBalance(Money(total, USDC), Money(total - available, USDC), Money(available, USDC))],
            margins=[MarginBalance(Money(initial, USDC), Money(maintenance, USDC))],
            reported=True, ts_event=self._clock.timestamp_ns())

    async def _query_account(self, command):
        await self._account()

    async def account_summary(self):
        return await self._balance_rest.read(self._balance_rest.client.private_get_account_summary, currency="USDC", extended=True)

    def _notification(self, channel, data):
        if not isinstance(data, dict):
            self._healthy_at = 0
            raise ValueError("Invalid Coinbase private notification")
        self._revision += 1
        self._change.set()
        if self._startup_reconciliation_pending:
            return
        if channel == self._private_channels[0]:
            self._healthy_at = 0
            for row in data.get("orders", ()):
                remember_order(self._changed_orders, row)
                self._awaiting_owner(row)
            for row in data.get("positions", ()):
                self._changed_positions[row["instrument_name"]] = row
            if len(self._changed_orders) + len(self._changed_positions) > 20_000:
                self._healthy_at = self._last_full = 0
                self._changed_orders.clear()
                self._changed_positions.clear()
            for row in data.get("trades", ()):
                identity = coinbase_instrument_id(row["instrument_name"])
                item = self._provider.find(identity)
                if item is not None:
                    client = self._client_for(row)
                    if client is None and (self._awaiting_owner(row) or
                            (row.get("label") and ClientOrderId(row["label"]) in self._pending)):
                        continue
                    self._deliver_fill(fill_report(row, item, self.account_id, client, self._clock.timestamp_ns()))

    async def _watch_account(self):
        while True:
            await asyncio.sleep(2)
            if not self._stream.ready:
                self._stream.schedule_restore()
            elif not self._startup_reconciliation_pending and (
                self._change.is_set() or time.monotonic() - self._healthy_at >= 30
            ):
                result, = await asyncio.gather(self._sync_account(full=time.monotonic() - self._last_full >= 120),
                                               return_exceptions=True)
                if isinstance(result, Exception):
                    self._healthy_at = 0
                    self._log.warning(f"Coinbase account reconciliation failed ({type(result).__name__})")

    async def _restore(self):
        self._trade_allowed = await self._stream.trade_permission()
        if self._startup_reconciliation_pending:
            if self.is_connected:
                self._change.set()
            return
        await self._sync_account(full=True)

    async def _sync_account(self, *, full):
        async with self._sync_lock:
            generation, revision = self._stream.generation, self._revision
            self._change.clear()
            updates, positions = self._changed_orders, self._changed_positions
            self._changed_orders, self._changed_positions = {}, {}
            await self._account()
            reads = [self._sync_order(order.instrument_id, client_id, self._known_venue(client_id))
                     for client_id, (_, order, _) in tuple(self._pending.items())]
            for client in tuple(self._group_sizes):
                if client not in self._pending:
                    local = self._cache.order(client)
                    if local is None or local.is_closed:
                        self._group_sizes.pop(client, None)
                    else:
                        reads.append(self._sync_order(local.instrument_id, client, self._known_venue(client)))
            if self._protection is not None:
                for client in self._protection.unconfirmed():
                    if client not in self._pending:
                        record = self._protection.get(client)
                        reads.append(self._sync_order(coinbase_instrument_id(record["params"]["instrument_name"]), client, None))
            for result in await asyncio.gather(*reads, return_exceptions=True):
                if isinstance(result, Exception):
                    self._log.warning(f"Coinbase order remains unresolved ({type(result).__name__})")
            if full:
                mass = await self.generate_mass_status(lookback_mins=120)
                self._send_mass_status_report(mass)
                self._last_full = time.monotonic()
            else:
                for row, client in self._order_rows(updates.values()):
                    identity = coinbase_instrument_id(row["instrument_name"])
                    if client is not None and filled_amount(row) > 0:
                        await self._sync_order(identity, client, VenueOrderId(required_id(row, "order_id")))
                    else:
                        item = await self._instrument(identity)
                        status = self._report(row, item, client)
                        self._publish_terms(status)
                        self._send_order_status_report(status)
                for name, row in positions.items():
                    item = await self._instrument(coinbase_instrument_id(name))
                    self._send_position_status_report(position_report(row, item, self.account_id, self._clock.timestamp_ns()))
            if generation == self._stream.generation:
                self._healthy_at = time.monotonic()
            if revision != self._revision:
                self._change.set()

    def _known_venue(self, client_id):
        known = self._bound.get(client_id)
        if known is None and self._protection is not None:
            record = self._protection.get(client_id)
            if record and record["venue_id"]:
                known = VenueOrderId(record["venue_id"])
        return known or self._cache.venue_order_id(client_id)

    def _awaiting_owner(self, row):
        # 名称和账户与未确认请求相符时暂缓发布。成交有时只带场所编号。
        if self._protection is None:
            return False
        raw = required_id(row, "order_id")
        label = row.get("label") or self._unclaimed.get(raw)
        record = self._protection.get(label) if label else None
        if (record is None or record["state"] != "submitting" or row["instrument_name"] != record["params"]["instrument_name"]
                or row["direction"].upper() != record["side"]
                or int(row.get("creation_timestamp", row.get("timestamp", record["created_ms"]))) < record["created_ms"]):
            self._unclaimed.pop(raw, None)
            return False
        if "order_state" in row:
            self._unclaimed[raw] = record["client"]
        return True

    def _client_for(self, row):
        venue_id = VenueOrderId(required_id(row, "order_id"))
        cached = self._cache.client_order_id(venue_id)
        journal = self._journal_orders.get(venue_id)
        if journal and (row["instrument_name"] != journal[0] or row["direction"].upper() != journal[1]):
            raise ValueError("Coinbase report disagrees with its journaled instrument or side")
        protected = self._protection.client_for(venue_id) if self._protection is not None else None
        label = row.get("label")
        reported = ClientOrderId(label) if label else None
        if (self._protection is not None and protected is None and "order_state" in row
                and row.get("trigger_order_id") and reported is not None):
            parent = self._protection.client_for(row["trigger_order_id"])
            if parent is not None and parent == reported:
                if (cached is not None and cached != parent) or (journal and journal[2] != parent):
                    raise ValueError("Conflicting Coinbase trigger execution identity")
                self._protection.bind(self._protection.get(parent), row)
                protected = parent
        local = journal[2] if journal else protected
        if reported is not None and self._bound.get(reported) == venue_id:
            if local is not None and local != reported:
                raise ValueError("Coinbase venue ID conflicts with its owner label")
            local = reported
        if local is not None:
            if (protected is not None and protected != local) or (cached is not None and cached != local):
                raise ValueError("Coinbase venue order is already owned by another client ID")
            cached = local
        if cached is None and self._protection is not None:
            if "order_state" in row and reported is not None and self._awaiting_owner(row):
                record = self._protection.get(row["label"])
                if record and record["state"] == "submitting":
                    peer = self._protection.get(record["links"][0]) if record["links"] else None
                    if peer and not peer["oco_ref"]:
                        return None
                    group = peer["oco_ref"] if peer else None
                    match_order_label([row], record["params"]["instrument_name"], record["client"],
                                      expected_terms(record), exchange_group=group)
                    self._protection.bind(record, row)
                    cached = ClientOrderId(record["client"])
                    self._unknown.discard(cached)
        if cached is not None:
            if reported is not None and reported != cached:
                # 外部单在 Nautilus 冷启动时取得本地临时编号。交易所原标签并非该编号的凭据。
                order = self._cache.order(cached)
                external = (local is None and cached not in self._bound and order is not None
                            and order.strategy_id.is_external() and "VENUE" in (order.tags or ()) and order.venue_order_id == venue_id
                            and order.instrument_id == coinbase_instrument_id(row["instrument_name"])
                            and order.side == SIDES[row["direction"]])
                if not external:
                    raise ValueError("Coinbase venue ID conflicts with its owner label")
            return cached
        return None

    def _order_rows(self, rows):
        # 先认领触发单，再认领有父编号的执行单。乱序或历史列表中的旧触发状态不能覆盖子单。
        owned = []
        for child in (False, True):
            for row in rows:
                if bool(row.get("trigger_order_id")) != child:
                    continue
                client = self._client_for(row)
                if child and client is not None and (local := self._cache.order(client)) is not None:
                    self._bind(row, local)
                owned.append((row, client))
        for row, client in owned:
            if client is None and self._awaiting_owner(row):
                continue
            record = self._protection.get(client) if self._protection is not None else None
            if record and record["trigger_id"] == str(row["order_id"]) and record["venue_id"] != record["trigger_id"]:
                continue
            yield row, client

    def _bind(self, row, order):
        raw = VenueOrderId(required_id(row, "order_id"))
        if row["instrument_name"] != instrument_name(str(order.instrument_id)) or row.get("label") != str(order.client_order_id):
            raise ValueError("Coinbase order identity mismatch")
        bound = self._known_venue(order.client_order_id)
        record = self._protection.get(order.client_order_id) if self._protection is not None else None
        transition = bound is not None and raw != bound and order.order_type in TRIGGER_TYPES and str(row.get("trigger_order_id") or "") == str(bound)
        if (bound is not None and raw != bound and not transition) or SIDES[row["direction"]] != order.side:
            raise ValueError("Conflicting Coinbase order identity")
        existing = self._cache.client_order_id(raw)
        if existing is not None and existing != order.client_order_id:
            raise ValueError("Coinbase venue order is already owned by another client ID")
        if record is not None:
            self._protection.bind(record, row)
        if order.venue_order_id is not None and raw != order.venue_order_id and str(row.get("trigger_order_id") or "") == str(order.venue_order_id):
            self.generate_order_updated(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=raw, quantity=order.quantity,
                price=getattr(order, "price", None), trigger_price=getattr(order, "trigger_price", None),
                ts_event=int(row["last_update_timestamp"]) * 1_000_000, venue_order_id_modified=True)
        self._bound[order.client_order_id] = raw
        self._bound.move_to_end(order.client_order_id)
        if len(self._bound) > 20_000:
            oldest, old_id = next(iter(self._bound.items()))
            if oldest in self._pending or self._cache.venue_order_id(oldest) != old_id:
                raise ValueError("Coinbase unresolved order identity cache is full")
            self._bound.pop(oldest)
        return raw

    async def _instrument(self, identity):
        item = self._provider.find(identity)
        if item is None:
            await self._provider.load_async(identity)
            item = self._provider.find(identity)
        return item

    async def _label_history(self, name, label, since):
        rows = await self._rest.read(self._rest.client.private_get_order_state_by_label, currency="USDC", label=label)
        if not isinstance(rows, list):
            raise ValueError("Invalid Coinbase label response")
        if not any(row.get("label") == label and row["instrument_name"] == name for row in rows) and since is not None:
            archived = await order_history(self._rest, name, since, self._clock.timestamp_ns() // 1_000_000)
            return [row for row in archived if row.get("label") == label]
        return rows

    async def _read_order(self, identity, client_id, venue_id, expected=None):
        local = self._cache.order(client_id) if client_id is not None else None
        record = self._protection.get(client_id) if self._protection is not None else None
        if record:
            expected = expected_terms(record)
            if record["venue_id"] and (venue_id is None or str(venue_id) == record["trigger_id"]):
                venue_id = VenueOrderId(record["venue_id"])
        elif local is not None:
            expected = {"side": local.side.name, "order_type": local.order_type.name,
                        "quantity": local.quantity.as_decimal(), "price": str(getattr(local, "price", "")),
                        "created_ms": local.ts_init // 1_000_000}
            if local.order_type in TRIGGER_TYPES:
                expected.update(trigger=SEND_TRIGGERS.get(local.trigger_type), trigger_price=getattr(local, "trigger_price", None),
                                trigger_offset=getattr(local, "trailing_offset", None))
        trigger = expected and expected["order_type"] in {k.name for k in TRIGGER_TYPES}
        if venue_id is not None and not (client_id is not None and trigger and not (record and record["trigger_id"])):
            row = await self._rest.read(self._rest.client.private_get_order_state, order_id=str(venue_id))
            if required_id(row, "order_id") != str(venue_id) and not (trigger and str(row.get("trigger_order_id") or "") == str(venue_id)):
                raise ValueError("Coinbase returned another venue order ID")
        else:
            if client_id is None:
                raise ValueError("Coinbase lookup requires a client or venue order ID")
            name = instrument_name(str(identity))
            rows = await self._label_history(name, str(client_id), expected["created_ms"] if expected and venue_id is None else None)
            if venue_id is not None and not any(
                row.get("label") == str(client_id) and row["instrument_name"] == name
                and str(row.get("trigger_order_id") or "") == str(venue_id) for row in rows
            ) and not any(row.get("label") == str(client_id) and str(row["order_id"]) == str(venue_id)
                          and row.get("order_state") == "untriggered" and not row.get("triggered") for row in rows):
                child = await triggered_execution_id(self._rest, name, venue_id)
                resolved = await self._rest.read(self._rest.client.private_get_order_state, order_id=child or str(venue_id))
                if required_id(resolved, "order_id") != (child or str(venue_id)):
                    raise ValueError("Coinbase returned a different trigger history execution")
                if child:
                    if resolved.get("trigger_order_id") is not None and str(resolved["trigger_order_id"]) != str(venue_id):
                        raise ValueError("Coinbase trigger history conflicts with the execution order")
                    resolved = {**resolved, "trigger_order_id": str(venue_id)}
                rows = [resolved]
            group = None
            if record and record["links"] and venue_id is None:
                peer = self._protection.get(record["links"][0])
                group = peer["oco_ref"]
                if group is None:
                    peers = await self._label_history(name, peer["client"], peer["created_ms"])
                    refs = {str(r["oco_ref"]) for r in rows if r.get("label") == str(client_id) and r.get("oco_ref") is not None}
                    refs &= {str(r["oco_ref"]) for r in peers if r.get("label") == peer["client"] and r.get("oco_ref") is not None}
                    if len(refs) != 1:
                        raise ValueError("Coinbase cannot uniquely recover the exchange protection group")
                    group, = refs
                    peer_row = match_order_label(peers, name, peer["client"], expected_terms(peer), exchange_group=group)
                    row = match_order_label(rows, name, str(client_id), expected, exchange_group=group)
                    self._protection.bind_pair((row, peer_row))
            row = match_order_label(rows, name, str(client_id), expected, venue_id, exchange_group=group)
        if row["instrument_name"] != instrument_name(str(identity)) or (client_id is not None and row.get("label") != str(client_id)):
            raise ValueError("Coinbase lookup does not match the requested order")
        if local is not None:
            self._bind(row, local)
        elif record is not None:
            self._protection.bind(record, row)
        return row

    def _report(self, row, item, client):
        record = self._protection.get(client) if self._protection is not None else None
        if record and row.get("trigger_order_id") and str(row["trigger_order_id"]) == record["trigger_id"]:
            terms = record["params"]
            row = {**{k: terms[k] for k in ("trigger", "trigger_price", "trigger_offset") if k in terms},
                   **record.get("last_trigger", {}), **row, "original_order_type": terms["type"]}
        return order_report(row, item, self.account_id, client, self._clock.timestamp_ns(), **report_linkage(record))

    def _deliver_fill(self, report):
        local = self._cache.order(report.client_order_id) if report.client_order_id is not None else None
        if local is None:
            self._send_fill_report(report)
        elif report.trade_id not in local.trade_ids and report.trade_id not in self._delivered:
            item = self._provider.find(report.instrument_id)
            self.generate_order_filled(strategy_id=local.strategy_id, instrument_id=report.instrument_id,
                client_order_id=local.client_order_id, venue_order_id=report.venue_order_id, venue_position_id=None,
                trade_id=report.trade_id, order_side=report.order_side, order_type=local.order_type,
                last_qty=report.last_qty, last_px=report.last_px, quote_currency=item.quote_currency,
                commission=report.commission, liquidity_side=report.liquidity_side, ts_event=report.ts_event)
            self._delivered[report.trade_id] = None
            if len(self._delivered) > 20_000:
                self._delivered.popitem(last=False)

    async def _sync_order(self, identity, client_id, venue_id, expected=None):
        row = await self._read_order(identity, client_id, venue_id, expected)
        item = await self._instrument(identity)
        status = self._report(row, item, client_id)
        self._publish_terms(status)
        if status.filled_qty.as_decimal() > 0:
            trades = await self._order_trades(str(status.venue_order_id), status.filled_qty.as_decimal())
            if sum((Decimal(str(t["amount"])) for t in trades), Decimal(0)) != status.filled_qty.as_decimal():
                raise ValueError("Coinbase order fills are incomplete")
            for trade in trades:
                self._deliver_fill(fill_report(trade, item, self.account_id, client_id, self._clock.timestamp_ns()))
        self._send_order_status_report(status)
        self._resolve_pending(client_id, row)
        if client_id not in self._pending:
            self._unknown.discard(client_id)
        return status

    def _publish_terms(self, report):
        if report.client_order_id is None:
            return
        local = self._cache.order(report.client_order_id)
        target = self._group_sizes.get(report.client_order_id)
        confirmed = target is not None and report.quantity.as_decimal() <= target
        if confirmed or local is None or local.is_closed:
            self._group_sizes.pop(report.client_order_id, None)
        if local is None or local.is_closed:
            return
        if (confirmed or local.quantity != report.quantity or getattr(local, "price", None) != report.price
                or (report.trigger_price is not None and getattr(local, "trigger_price", None) != report.trigger_price)):
            self.generate_order_updated(strategy_id=local.strategy_id, instrument_id=report.instrument_id,
                client_order_id=report.client_order_id, venue_order_id=report.venue_order_id,
                quantity=report.quantity, price=report.price, trigger_price=report.trigger_price, ts_event=report.ts_last)

    def _resolve_pending(self, client_id, row):
        pending = self._pending.get(client_id)
        if pending is None:
            return
        action, _, params = pending
        terminal = row["order_state"] in {"filled", "cancelled", "expired", "rejected"}
        amended = action == "modify" and amended_terms_match(row, params)
        if action == "submit" or terminal or amended:
            self._finish_write(client_id)

    def _finish_write(self, client):
        self._pending.pop(client, None)
        self._tickets.pop(client, None)
        self._unknown.discard(client)
        event = self._settled.pop(client, None)
        if event is not None:
            event.set()

    async def _wait_for_write(self, client):
        while client in self._pending and not self._disconnecting:
            event = self._settled.setdefault(client, asyncio.Event())
            self._change.set()
            await event.wait()

    async def _order_trades(self, venue_id, expected):
        trades = {}
        for archival in (False, True):
            rows = await self._rest.read(self._rest.client.private_get_user_trades_by_order, order_id=venue_id, historical=archival)
            if not isinstance(rows, list):
                raise ValueError("Invalid Coinbase order fill response")
            for row in rows:
                if required_id(row, "order_id") != venue_id:
                    raise ValueError("Coinbase returned a fill for another order")
                trades[required_id(row, "trade_id")] = row
            if sum((Decimal(str(t["amount"])) for t in trades.values()), Decimal(0)) == expected:
                break
        if sum((Decimal(str(t["amount"])) for t in trades.values()), Decimal(0)) != expected:
            raise ValueError("Coinbase order fills are incomplete")
        return sorted(trades.values(), key=lambda r: (int(r["timestamp"]), int(r["trade_seq"])))

    async def generate_order_status_report(self, command):
        expected = (command.params or {}).get("coinbase_intent")
        return await self._sync_order(command.instrument_id, command.client_order_id, command.venue_order_id, expected)

    def _markets(self, command):
        if command.instrument_id is not None:
            return {command.instrument_id}
        return self._report_ids | set(self._provider.get_all())

    def _window(self, command):
        end = int(command.end.timestamp() * 1000) if command.end else self._clock.timestamp_ns() // 1_000_000
        start = int(command.start.timestamp() * 1000) if command.start else end - 2 * 3600_000
        return start, end

    async def generate_order_status_reports(self, command):
        rows = await self._rest.read(self._rest.client.private_get_open_orders_by_currency, currency="USDC", kind="future")
        if not isinstance(rows, list):
            raise ValueError("Invalid Coinbase open order list")
        merged = {}
        markets = self._markets(command)
        for row in rows:
            identity = coinbase_instrument_id(row["instrument_name"])
            if command.instrument_id is None or command.instrument_id == identity:
                markets.add(identity)
                remember_order(merged, row)
        self._report_start = min((int(r["creation_timestamp"]) for r in merged.values()
                                  if filled_amount(r) > 0), default=None)
        if not getattr(command, "open_only", False):
            start, end = self._window(command)
            for identity in markets:
                for row in await order_history(self._rest, instrument_name(str(identity)), start, end):
                    remember_order(merged, row)
        reports = []
        for row, client in self._order_rows(merged.values()):
            item = await self._instrument(coinbase_instrument_id(row["instrument_name"]))
            reports.append(self._report(row, item, client))
        return reports

    async def generate_fill_reports(self, command):
        start, end = self._window(command)
        if self._report_start is not None:
            start = min(start, self._report_start)
        rows = []
        if command.venue_order_id is not None:
            client = self._protection.client_for(command.venue_order_id) if self._protection is not None else None
            if client is not None:
                record = self._protection.get(client)
                identity = command.instrument_id or coinbase_instrument_id(record["params"]["instrument_name"])
                order = await self._read_order(identity, client, command.venue_order_id)
            else:
                order = await self._rest.read(self._rest.client.private_get_order_state, order_id=str(command.venue_order_id))
                if required_id(order, "order_id") != str(command.venue_order_id):
                    raise ValueError("Coinbase fill lookup returned a different order")
            rows = await self._order_trades(required_id(order, "order_id"), filled_amount(order))
        else:
            for identity in self._markets(command):
                rows.extend(await trade_history(self._rest, instrument_name(str(identity)), start, end))
        result = []
        for row in rows:
            item = await self._instrument(coinbase_instrument_id(row["instrument_name"]))
            if start <= int(row["timestamp"]) <= end:
                client = self._client_for(row)
                if client is not None or not self._awaiting_owner(row):
                    result.append(fill_report(row, item, self.account_id, client, self._clock.timestamp_ns()))
        return sorted(result, key=lambda report: report.ts_event)

    async def generate_position_status_reports(self, command):
        rows = await self._rest.read(self._rest.client.private_get_positions, currency="USDC", kind="future")
        if not isinstance(rows, list):
            raise ValueError("Invalid Coinbase position list")
        result, seen = [], set()
        for row in rows:
            identity = coinbase_instrument_id(row["instrument_name"])
            if command.instrument_id is not None and command.instrument_id != identity:
                continue
            if identity in seen:
                raise ValueError("Coinbase returned duplicate positions for one net market")
            seen.add(identity)
            item = await self._instrument(identity)
            result.append(position_report(row, item, self.account_id, self._clock.timestamp_ns()))
        for identity in self._markets(command) - seen:
            item = await self._instrument(identity)
            now = self._clock.timestamp_ns()
            result.append(PositionStatusReport(account_id=self.account_id, instrument_id=identity,
                position_side=PositionSide.FLAT, quantity=item.make_qty(0), report_id=UUID4(), ts_last=now, ts_init=now))
        return result

    async def generate_mass_status(self, lookback_mins=None):
        since = self._clock.utc_now() - timedelta(minutes=lookback_mins) if lookback_mins else None
        request = SimpleNamespace(instrument_id=None, venue_order_id=None, start=since, end=None, open_only=False)
        mass = ExecutionMassStatus(client_id=self.id, account_id=self.account_id, venue=self.venue,
                                  report_id=UUID4(), ts_init=self._clock.timestamp_ns())
        mass.add_order_reports(await self.generate_order_status_reports(request))
        mass.add_fill_reports(await self.generate_fill_reports(request))
        mass.add_position_reports(await self.generate_position_status_reports(request))
        return mass

    def _reject(self, action, order, reason, venue_id=None):
        common = dict(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                      client_order_id=order.client_order_id, reason=reason, ts_event=self._clock.timestamp_ns())
        if action == "submit":
            self.generate_order_rejected(**common)
        elif action == "modify":
            self.generate_order_modify_rejected(venue_order_id=venue_id, **common)
        else:
            self.generate_order_cancel_rejected(venue_order_id=venue_id, **common)

    def _write(self, action, order, method, params, *, confirm=None):
        client = order.client_order_id
        if client in self._pending:
            self._change.set()
            if self._pending[client][0] != action:
                self._reject(action, order, "Previous Coinbase request still needs reconciliation", self._known_venue(client))
            return
        self._pending[client] = (action, order, params if confirm is None else confirm)
        task = self._loop.create_task(sdk_result(method, **params))
        self._tickets[client] = task
        self._writes.add(task)
        task.add_done_callback(partial(self._write_done, action, order))

    def _write_done(self, action, order, task):
        if self._tickets.get(order.client_order_id) is not task:
            self._writes.discard(task)
            if not task.cancelled():
                task.exception()
            self._change.set()
            return
        if self._write_failed(action, (order,), task):
            return
        reply = task.result()
        row = reply if action == "cancel" else reply["order"]
        self._acknowledge(action, order, row, reply.get("trades", ()))

    def _write_failed(self, action, orders, task):
        from coinbase.deribit.errors import DeribitInsufficientFundsError, DeribitInvalidParamsError
        from coinbase.deribit.errors import DeribitMatchingQueueFullError, DeribitRateLimitError

        self._writes.discard(task)
        self._healthy_at = 0
        self._change.set()
        if task.cancelled():
            self._unknown.update(order.client_order_id for order in orders)
            return True
        error = task.exception()
        if error is not None:
            refused = permission_refusal(error)
            if refused:
                self._trade_allowed = None
                self._stream.invalidate()
            if refused or isinstance(error, (DeribitInsufficientFundsError, DeribitInvalidParamsError,
                                             DeribitMatchingQueueFullError, DeribitRateLimitError)):
                if action == "submit" and self._protection is not None:
                    self._protection.rejected(order.client_order_id for order in orders)
                for order in orders:
                    self._finish_write(order.client_order_id)
                    self._reject(action, order, f"Coinbase RPC error {error.code}", self._known_venue(order.client_order_id))
            else:
                self._unknown.update(order.client_order_id for order in orders)
                self._log.warning(f"Coinbase {action} outcome needs reconciliation ({type(error).__name__})")
            return True
        return False

    def _acknowledge(self, action, order, row, trades):
        record = self._protection.get(order.client_order_id) if self._protection is not None else None
        if record and (record["trigger_id"] == str(row["order_id"]) and record["venue_id"] != record["trigger_id"]
                       or int(row["last_update_timestamp"]) < record.get("updated_ms", -1)):
            self._change.set()
            return
        venue_id = self._bind(row, order)
        if action == "submit" and order.venue_order_id is None:
            self.generate_order_accepted(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=venue_id,
                ts_event=int(row["creation_timestamp"]) * 1_000_000)
        item = self._provider.find(order.instrument_id)
        status = self._report(row, item, order.client_order_id)
        if action == "modify":
            self._publish_terms(status)
        for trade in trades:
            if required_id(trade, "order_id") != str(venue_id):
                raise ValueError("Coinbase acknowledgement contains a fill for another order")
            self._deliver_fill(fill_report(trade, item, self.account_id, order.client_order_id, self._clock.timestamp_ns()))
        if filled_amount(row) == 0:
            self._send_order_status_report(status)
            self._resolve_pending(order.client_order_id, row)

    def _deny(self, order, reason):
        self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
            client_order_id=order.client_order_id, reason=reason, ts_event=self._clock.timestamp_ns())

    def _expire_leg(self, client):
        waiting = self._waiting_legs.pop(client, None)
        if waiting is not None:
            order, timer = waiting
            timer.cancel()
            self._deny(order, "Matching Coinbase protection leg did not reach execution")

    def _collect_protection(self, order, item):
        if (self._protection is None or order.contingency_type not in LINK_CONDITIONS or not order.is_reduce_only
                or order.parent_order_id is not None or order.order_list_id is None or len(order.linked_order_ids or ()) != 1
                or order.linked_order_ids[0] == order.client_order_id):
            self._deny(order, "Coinbase requires a recoverable, reciprocal pair of reduce-only exits")
            return
        if order.client_order_id in self._waiting_legs:
            return
        peer_id = order.linked_order_ids[0]
        waiting = self._waiting_legs.pop(peer_id, None)
        if waiting is None:
            peer = self._cache.order(peer_id)
            if peer is not None and peer.is_closed:
                self._deny(order, "Matching Coinbase protection leg is already closed")
                return
            # 只有两条腿都经过各自的风控并来到执行端，才向交易所发送一组。
            timer = self._loop.call_later(5.0, self._expire_leg, order.client_order_id)
            self._waiting_legs[order.client_order_id] = (order, timer)
            return
        peer, timer = waiting
        timer.cancel()
        pair = protection_parameters(peer, order, item)
        if isinstance(pair, str):
            self._deny(peer, pair)
            self._deny(order, pair)
            return
        primary, secondary, request = pair
        primary_terms = {key: val for key, val in request.items() if key not in {"otoco_config", "linked_order_type", "trigger_fill_condition"}}
        child_terms = {key: val for key, val in request["otoco_config"][0].items() if key != "direction"}
        child_terms["instrument_name"] = request["instrument_name"]
        legs = ((primary, primary_terms), (secondary, child_terms))
        self._protection.remember(legs)
        for leg, terms in legs:
            self._pending[leg.client_order_id] = ("submit", leg, terms)
            self._unknown.add(leg.client_order_id)
            self.generate_order_submitted(strategy_id=leg.strategy_id, instrument_id=leg.instrument_id,
                                          client_order_id=leg.client_order_id, ts_event=self._clock.timestamp_ns())
        method = self._stream.client.private_buy if primary.side == OrderSide.BUY else self._stream.client.private_sell
        task = self._loop.create_task(sdk_result(method, **request))
        for leg, _ in legs:
            self._tickets[leg.client_order_id] = task
        self._writes.add(task)
        task.add_done_callback(partial(self._protection_done, (primary, secondary)))

    def _protection_done(self, orders, task):
        active = [order for order in orders if self._tickets.get(order.client_order_id) is task]
        if self._write_failed("submit", active, task) or not active:
            return
        reply = task.result()
        rows = reply.get("oco_orders", ())
        by_label = {row.get("label"): row for row in rows}
        labels = {str(order.client_order_id) for order in orders}
        ids = {required_id(row, "order_id") for row in rows}
        groups = {str(row["oco_ref"]) for row in rows if row.get("oco_ref") is not None}
        trades = reply.get("trades", ())
        if (len(rows) != 2 or set(by_label) != labels or len(ids) != 2 or len(groups) > 1
                or any(required_id(trade, "order_id") not in ids for trade in trades)
                or any(by_label[str(order.client_order_id)]["direction"] != order.side.name.lower()
                       or by_label[str(order.client_order_id)]["instrument_name"] != instrument_name(str(order.instrument_id))
                       for order in orders)):
            self._log.warning("Coinbase protection acknowledgement incomplete; reconciling both orders by identity")
            return
        self._protection.bind_pair(rows)
        for order in active:
            row = by_label[str(order.client_order_id)]
            record = self._protection.get(order.client_order_id)
            if record["venue_id"] != required_id(row, "order_id") or int(row["last_update_timestamp"]) < record["updated_ms"]:
                continue
            fills = [trade for trade in trades if required_id(trade, "order_id") == required_id(row, "order_id")]
            self._acknowledge("submit", order, row, fills)

    async def _submit_order(self, command):
        await self._submit(command.order)

    async def _submit(self, order):
        if order.is_closed:
            return
        if order.client_order_id in self._pending or self._known_venue(order.client_order_id) is not None:
            self._change.set()
            return
        if self._trade_allowed is not True or (not order.is_reduce_only and not self.opening_health_ok()):
            self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason="Coinbase private recovery or trading permission pending",
                ts_event=self._clock.timestamp_ns())
            return
        record = self._protection.get(order.client_order_id) if self._protection is not None else None
        if record is not None:
            if record["state"] == "rejected":
                self._deny(order, "Coinbase has already rejected this request identity")
                return
            self._unknown.add(order.client_order_id)
            self._pending[order.client_order_id] = ("submit", order, record["params"])
            self._change.set()
            return
        item = await self._instrument(order.instrument_id)
        if order.contingency_type != ContingencyType.NO_CONTINGENCY:
            self._collect_protection(order, item)
            return
        params = order_parameters(order, item)
        if isinstance(params, str):
            self.generate_order_denied(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, reason=params, ts_event=self._clock.timestamp_ns())
            return
        if self._protection is not None and order.order_type in TRIGGER_TYPES:
            self._protection.remember(((order, params),))
        method = self._stream.client.private_buy if order.side == OrderSide.BUY else self._stream.client.private_sell
        self.generate_order_submitted(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                                      client_order_id=order.client_order_id, ts_event=self._clock.timestamp_ns())
        self._write("submit", order, method, params)

    async def _submit_order_list(self, command):
        orders = command.order_list.orders
        if len(orders) == 2 and all(order.contingency_type in LINK_CONDITIONS for order in orders):
            item = await self._instrument(orders[0].instrument_id)
            pair = protection_parameters(*orders, item)
            if not isinstance(pair, str):
                for order in orders:
                    await self._submit(order)
                return
        for order in orders:
            self._deny(order, "Coinbase order lists require a reciprocal pair of reduce-only exits")

    async def _modify_order(self, command):
        async with self._control_locks.setdefault(command.client_order_id, asyncio.Lock()):
            await self._wait_for_write(command.client_order_id)
            await self._edit_confirmed(command)

    async def _edit_confirmed(self, command):
        order = self._cache.order(command.client_order_id)
        if order is None:
            raise ValueError("Unknown local Coinbase order")
        venue_id = self._known_venue(order.client_order_id) or command.venue_order_id
        if (venue_id is None or order.is_closed or self._disconnecting or self._trade_allowed is not True
                or (not order.is_reduce_only and not self.opening_health_ok())):
            self._reject("modify", order, "Coinbase modify requires an identified open order and trading permission", venue_id)
            return
        item = await self._instrument(command.instrument_id)
        record = self._protection.get(order.client_order_id) if self._protection is not None else None
        current = None
        amount = order.quantity.as_decimal()
        revision = self._revision
        if (record and record["links"]) or order.order_type in TRIGGER_TYPES:
            current = await self._read_order(order.instrument_id, order.client_order_id, venue_id)
            venue_id = VenueOrderId(required_id(current, "order_id"))
            if current["order_state"] in {"filled", "cancelled", "expired", "rejected"}:
                self._reject("modify", order, "Coinbase order already closed", venue_id)
                return
            amount = Decimal(str(current["amount"]))
        if current and (current.get("trigger_order_id") or current.get("triggered")) and command.trigger_price is not None:
            self._reject("modify", order, "Coinbase order has already triggered", venue_id)
            return
        linked = bool(record and record["links"])
        protected_total = None
        if linked:
            peer_id = ClientOrderId(record["links"][0])
            peer = await self._read_order(order.instrument_id, peer_id, self._known_venue(peer_id))
            protected_total = Decimal(str(record["params"]["amount"])) - Decimal(str(filled_amount(peer)))
            if (command.price is not None or command.trigger_price is not None) and revision != self._revision:
                self._reject("modify", order, "Coinbase group changed during the price amendment check", venue_id)
                self._change.set()
                return
        params = amend_parameters(order, item, venue_id, command, amount, protected_total=protected_total, current=current)
        if isinstance(params, str):
            self._reject("modify", order, params, venue_id)
            return
        if params is GroupEdit.AWAITING_VENUE:
            self._group_sizes[order.client_order_id] = protected_total
            self._change.set()
            return
        if params is GroupEdit.CONFIRMED:
            status = self._report(current, item, order.client_order_id)
            self.generate_order_updated(strategy_id=order.strategy_id, instrument_id=order.instrument_id,
                client_order_id=order.client_order_id, venue_order_id=venue_id, quantity=status.quantity,
                price=status.price, trigger_price=status.trigger_price, ts_event=status.ts_last)
            return
        confirm = {k: v for k, v in params.items() if k != "amount"} if linked and command.quantity is None else params
        self._write("modify", order, self._stream.client.private_edit, params, confirm=confirm)

    async def _cancel_order(self, command):
        async with self._control_locks.setdefault(command.client_order_id, asyncio.Lock()):
            if command.client_order_id in self._waiting_legs:
                self._expire_leg(command.client_order_id)
                return
            await self._wait_for_write(command.client_order_id)
            await self._cancel_confirmed(command)

    async def _cancel_confirmed(self, command):
        order = self._cache.order(command.client_order_id)
        if order is None:
            raise ValueError("Unknown local Coinbase order")
        if order.is_closed or self._disconnecting:
            return
        venue_id = self._known_venue(order.client_order_id) or command.venue_order_id
        record = self._protection.get(order.client_order_id) if self._protection is not None else None
        if venue_id is None or (record and record["links"]) or order.order_type in TRIGGER_TYPES:
            row = await self._read_order(order.instrument_id, order.client_order_id, venue_id)
            venue_id = VenueOrderId(required_id(row, "order_id"))
            if row["order_state"] in {"filled", "cancelled", "expired", "rejected"}:
                await self._sync_order(order.instrument_id, order.client_order_id, venue_id)
                return
        self._write("cancel", order, self._stream.client.private_cancel, {"order_id": str(venue_id)})

    async def _cancel_all_orders(self, command):
        for order in self._cache.orders_open(venue=self.venue, instrument_id=command.instrument_id,
                                             strategy_id=command.strategy_id):
            if command.order_side in (OrderSide.NO_ORDER_SIDE, order.side):
                await self._cancel_order(order)

    async def _batch_cancel_orders(self, command):
        for cancel in command.cancels:
            await self._cancel_order(cancel)
