import json
import sqlite3
import time
from dataclasses import dataclass
from decimal import Decimal

from nautilus_trader.adapters.htx.order_ids import wire_id
from nautilus_trader.adapters.htx.providers import base_quantity, number
from nautilus_trader.adapters.htx.reports import SIDES
from nautilus_trader.core.uuid import UUID4
from nautilus_trader.execution.reports import OrderStatusReport
from nautilus_trader.model.enums import ContingencyType, OrderStatus, OrderType, TimeInForce, TrailingOffsetType, TriggerType
from nautilus_trader.model.identifiers import ClientOrderId, OrderListId, VenueOrderId
from nautilus_trader.model.objects import Quantity


def algo_id(parent, role):
    return f"HTX-A-{parent}-{role}"


def parts(identity):
    if identity and str(identity).startswith("HTX-A-"):
        parent, role = str(identity)[6:].split("-")
        if not parent.isdigit() or role not in {"sl", "tp", "trailing", "trigger"}:
            raise ValueError("HTX invalid conditional order identity")
        return parent, role
    return None


@dataclass(frozen=True)
class ExternalAlgoOrder:
    instrument_id: object
    venue_order_id: VenueOrderId
    order_side: object
    quantity: Quantity
    filled_qty: Quantity
    reduce_only: bool
    client_order_id: None = None
    order_status: OrderStatus = OrderStatus.ACCEPTED


def external_open(row, item, parent, size):
    flag = row.get("reduceOnly", row.get("reduce_only"))
    if flag is None:
        reduce = row.get("type") in {"tp", "sl", "tpsl", "tp_sl"}
    else:
        reduce = {"true": True, "1": True, "false": False, "0": False}[str(flag).lower()]
    return ExternalAlgoOrder(item.id, VenueOrderId("HTX-X-" + parent), SIDES[row["side"]],
                             base_quantity(item, size), Quantity.zero(item.size_precision), reduce)


class AlgoJournal:
    def __init__(self, path, owner):
        self.owner = owner
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS legs (
            owner TEXT, request TEXT, role TEXT, client TEXT, terms TEXT NOT NULL,
            submitted_ns INTEGER NOT NULL, settled INTEGER NOT NULL DEFAULT 0,
            rejected INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(owner, client), UNIQUE(owner, request, role));
          CREATE TABLE IF NOT EXISTS receipts (
            owner TEXT, parent TEXT, request TEXT NOT NULL, PRIMARY KEY(owner, parent), UNIQUE(owner, request));
          CREATE TABLE IF NOT EXISTS children (
            owner TEXT, child TEXT, parent TEXT NOT NULL, role TEXT NOT NULL, market TEXT NOT NULL, side TEXT NOT NULL,
            PRIMARY KEY(owner, child), UNIQUE(owner, parent, role));
        """)

    def remember(self, legs):
        request = wire_id(legs[0]["client"])
        submitted = time.time_ns()
        with self.db:
            for leg in legs:
                self.db.execute("INSERT INTO legs(owner, request, role, client, terms, submitted_ns) VALUES(?,?,?,?,?,?)",
                                (self.owner, request, leg["role"], leg["client"], json.dumps(leg), submitted))
        return request

    def client(self, client):
        return self.db.execute("SELECT request, rejected FROM legs WHERE owner=? AND client=?",
                               (self.owner, client)).fetchone()

    def legs(self, request):
        rows = self.db.execute("SELECT terms, submitted_ns FROM legs WHERE owner=? AND request=? AND rejected=0",
                               (self.owner, str(request)))
        legs = {}
        for row in rows:
            leg = json.loads(row["terms"])
            legs[leg["role"]] = {**leg, "submitted_ns": row["submitted_ns"]}
        return legs

    def awaiting_before(self, cutoff):
        return self.db.execute("SELECT l.client, l.role, l.request, l.terms, r.parent FROM legs l LEFT JOIN receipts r "
                               "ON r.owner=l.owner AND r.request=l.request WHERE l.owner=? AND l.submitted_ns<? "
                               "AND l.rejected=0 AND l.settled=0", (self.owner, cutoff)).fetchall()

    def settle(self, client):
        with self.db:
            self.db.execute("UPDATE legs SET settled=1 WHERE owner=? AND client=? AND settled=0", (self.owner, client))

    def reject(self, request):
        with self.db:
            self.db.execute("UPDATE legs SET rejected=1 WHERE owner=? AND request=?", (self.owner, request))

    def bind_receipts(self, request, parents):
        with self.db:
            for parent in parents:
                self.db.execute("INSERT OR IGNORE INTO receipts VALUES(?,?,?)", (self.owner, parent, request))
                if self.request_for(parent) != request:
                    raise ValueError("HTX conditional receipt belongs to a different request")

    def request_for(self, parent):
        row = self.db.execute("SELECT request FROM receipts WHERE owner=? AND parent=?", (self.owner, parent)).fetchone()
        return row["request"] if row else None

    def observe(self, parent, echo):
        known = self.request_for(parent)
        if known and echo and str(echo) != known:
            raise ValueError("HTX conditional order has conflicting client and venue IDs")
        return self.legs(known or echo) if known or echo else {}

    def bind_child(self, parent, role, child, market, side):
        values = (self.owner, child, parent, role, market, side)
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO children VALUES(?,?,?,?,?,?)", values)
            row = self.child(child)
            if row is None or tuple(row) != values:
                raise ValueError("HTX conditional child conflicts with another order")

    def child(self, child):
        return self.db.execute("SELECT * FROM children WHERE owner=? AND child=?", (self.owner, child)).fetchone()

    def child_for(self, parent, role):
        row = self.db.execute("SELECT child FROM children WHERE owner=? AND parent=? AND role=?",
                              (self.owner, parent, role)).fetchone()
        return row["child"] if row else None


def _v6(row):
    kind = row["algoOrdType"]
    roles = {"oco": ["sl", "tp"], "trigger": ["trigger"], "trailing_stop": ["trailing"]}
    if kind == "conditional":
        active = [role for role in ("sl", "tp") if row.get(role + "TrigPx") or role == "tp" and row.get("tpOrdKind") == "limit"]
        if len(active) != 1:
            raise ValueError("HTX V6 one-way TP/SL must report one leg")
    else:
        active = roles[kind]
    children = [str(entry["ordId"]) for entry in row.get("ordList", ())]
    return (str(row["algoId"]), row.get("algoClOrdId"), active, children, row.get("actualSide"),
            row["sz"], int(row["cTime"]) * 1000, int(row.get("uTime") or row["cTime"]) * 1000)


def _v5(row):
    kind = row["type"]
    if kind in {"tpsl", "tp_sl"}:
        active = [role for role in ("sl", "tp") if row.get(role + "_trigger_price") not in ("", None, "0")]
    else:
        active = [{"trailing_stop": "trailing", "sl": "sl", "tp": "tp", "trigger": "trigger"}[kind]]
    child = str(row.get("relation_order_id") or "")
    children = [child] if child not in ("", "0", "-1") else []
    return (str(row["algo_id"]), row.get("algo_client_order_id"), active, children, row.get("actual_side"),
            row["volume"], int(row["created_time"]) * 10**6, int(row.get("updated_time") or row["created_time"]) * 10**6)


def metadata(row, item):
    return _v6(row) if item.info["environment"] == "demo" else _v5(row)


def _external_leg(row, role, demo):
    if role == "trigger":
        raise ValueError("HTX external trigger order does not identify stop versus touched semantics")
    source, trigger, price, offset, offset_type = "last", None, None, None, None
    if role == "trailing":
        if not demo:
            raise ValueError("HTX V5 external trailing order has a bounded child price")
        kind = "TRAILING_STOP_MARKET"
        offset = row.get("callbackSpread")
        offset_type = "PRICE" if offset else "BASIS_POINTS"
        if not offset:
            offset = number(row["callbackRatio"]) * 10_000
    else:
        trigger = row.get(role + ("TrigPx" if demo else "_trigger_price"))
        source = row.get(role + ("TrigPxType" if demo else "_trigger_price_type")) or "last"
        price = row.get(role + ("OrdPx" if demo else "_order_price"))
        if not demo and row.get(role + "_type") in ("optimal_5", "optimal_10", "optimal_20"):
            raise ValueError("HTX optimal-price TP/SL child has no equivalent fixed price")
        price = price if price not in (None, "", "-1", "0", 0) else None
        kind = ("STOP_LIMIT" if price else "STOP_MARKET") if role == "sl" else (
            "LIMIT" if demo and row.get("tpOrdKind") == "limit" else "LIMIT_IF_TOUCHED" if price else "MARKET_IF_TOUCHED")
    reduce = {"true": True, "false": False}[str(row["reduceOnly"]).lower()] if demo else role in ("sl", "tp")
    return {"kind": kind, "source": source, "trigger": trigger, "price": price, "offset": offset,
            "offset_type": offset_type, "reduce": reduce,
            "client": None, "linked": [], "list": None}


def algo_reports(row, item, account, book, now):
    demo = item.info["environment"] == "demo"
    parent, echo, roles, children, actual, size, created, updated = metadata(row, item)
    if not parent.isdigit() or not roles or any(not child.isdigit() for child in children) or len(children) > 1:
        raise ValueError("HTX conditional order has unrecognized identities or child count")
    state = {"active": OrderStatus.ACCEPTED, "effective": OrderStatus.TRIGGERED,
             "failed": OrderStatus.REJECTED, "canceled": OrderStatus.CANCELED}[row["state"]]
    if state == OrderStatus.TRIGGERED and not children:
        raise ValueError("HTX triggered conditional order is waiting for its execution order ID")
    owned = book.observe(parent, echo)
    if owned and set(roles) != set(owned):
        raise ValueError("HTX conditional order has different legs from its request")
    if owned and ((row["tdMode"], row["posSide"]) if demo else (row["margin_mode"], row["position_side"])) != (
            ("cross", "net") if demo else ("cross", "both")):
        raise ValueError("HTX conditional account mode conflicts with its owner")
    winner = roles[0] if len(roles) == 1 else actual
    if children and winner not in roles:
        raise ValueError("HTX triggered pair did not identify the executed leg")
    reports = []
    for role in roles:
        if owned and role not in owned:
            raise ValueError("HTX venue reported the wrong leg for its client order ID")
        actual_terms = _external_leg(row, role, demo)
        leg = owned[role] if owned else actual_terms
        if owned:
            if not book.request_for(parent) and created < leg["submitted_ns"] - 5_000_000_000:
                raise ValueError("HTX echoed client ID belongs to an earlier conditional order")
            if (leg["instrument"] != str(item.id) or leg["side"] != row["side"] or number(leg["size"]) != number(size)):
                raise ValueError("HTX conditional order terms conflict with its owner")
            if (leg["kind"], leg["source"], leg["reduce"], leg["offset_type"]) != (
                    actual_terms["kind"], actual_terms["source"], actual_terms["reduce"], actual_terms["offset_type"]):
                raise ValueError("HTX conditional execution terms differ from the submitted order")
            for field in ("trigger", "price", "offset"):
                expected, reported = leg[field], actual_terms[field]
                if (expected is None) != (reported in (None, "")) or (expected is not None and number(expected) != number(reported)):
                    raise ValueError(f"HTX conditional {field} differs from the submitted order")
            if leg["activation"] and number(row["activePx"]) != number(leg["activation"]):
                raise ValueError("HTX trailing activation price differs from the submitted order")
        status = OrderStatus.CANCELED if state == OrderStatus.TRIGGERED and role != winner else state
        child = children[0] if children and role == winner else None
        report = OrderStatusReport(account_id=account, instrument_id=item.id, venue_order_id=VenueOrderId(algo_id(parent, role)),
            client_order_id=ClientOrderId(leg["client"]) if owned else None, order_side=SIDES[row["side"]],
            order_type=OrderType[leg["kind"]], order_status=status, time_in_force=TimeInForce.GTC,
            quantity=base_quantity(item, size), filled_qty=Quantity.zero(item.size_precision),
            price=item.make_price(number(leg["price"])) if leg["price"] else None,
            trigger_price=item.make_price(number(leg["trigger"])) if leg["trigger"] else None,
            trigger_type={"last": TriggerType.LAST_PRICE, "mark": TriggerType.MARK_PRICE, "index": TriggerType.INDEX_PRICE}[leg["source"]]
                         if leg["kind"] != "LIMIT" else TriggerType.NO_TRIGGER,
            trailing_offset=Decimal(leg["offset"]) if leg["offset"] is not None else None,
            trailing_offset_type=TrailingOffsetType[leg["offset_type"]] if leg["offset_type"] else TrailingOffsetType.NO_TRAILING_OFFSET,
            reduce_only=leg["reduce"], contingency_type=ContingencyType.OCO if leg["linked"] else ContingencyType.NO_CONTINGENCY,
            linked_order_ids=[ClientOrderId(peer) for peer in leg["linked"]] or None,
            order_list_id=OrderListId(leg["list"]) if leg["list"] else None, report_id=UUID4(), ts_accepted=created,
            ts_last=updated, ts_init=now, cancel_reason=row.get("failCode") or row.get("fail_reason"))
        reports.append((report, child))
    return reports
