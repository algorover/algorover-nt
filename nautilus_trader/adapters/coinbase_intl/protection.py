import json
import os
import sqlite3
from pathlib import Path

from nautilus_trader.model.enums import ContingencyType
from nautilus_trader.model.identifiers import ClientOrderId, OrderListId
from nautilus_trader.adapters.coinbase_intl.reports import required_id


class ProtectionJournal:
    def __init__(self, path, account):
        self.account = str(account)
        path = Path(path)
        if path.is_symlink() or (path.exists() and not path.is_file()):
            raise ValueError("Coinbase protection storage must be a regular file")
        if not path.exists():
            os.close(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600))
        self.db = sqlite3.connect(path)
        path.chmod(0o600)
        self.db.row_factory = sqlite3.Row
        self.db.execute("""CREATE TABLE IF NOT EXISTS protections (
            account TEXT NOT NULL, client TEXT NOT NULL, terms TEXT NOT NULL,
            venue_id TEXT, trigger_id TEXT, oco_ref TEXT, state TEXT NOT NULL DEFAULT 'submitting',
            PRIMARY KEY (account, client), UNIQUE (account, venue_id), UNIQUE (account, trigger_id))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS unconfirmed_protections ON protections(account) WHERE state='submitting'")

    def close(self):
        self.db.close()

    def remember(self, orders):
        # 同一事务先记下两条保护腿。结果未知时只能查询；重启不能再次发送同组订单。
        with self.db:
            for order, params in orders:
                terms = {"params": params, "side": order.side.name, "kind": order.order_type.name,
                         "created_ms": order.ts_init // 1_000_000, "strategy": str(order.strategy_id),
                         "list": str(order.order_list_id) if order.order_list_id else None,
                         "links": [str(link) for link in order.linked_order_ids or ()],
                         "contingency": order.contingency_type.name}
                self.db.execute("INSERT INTO protections(account,client,terms) VALUES(?,?,?)",
                                (self.account, str(order.client_order_id), json.dumps(terms, separators=(",", ":"))))

    def get(self, client):
        if client is None:
            return None
        row = self.db.execute("SELECT * FROM protections WHERE account=? AND client=?",
                              (self.account, str(client))).fetchone()
        if row is None:
            return None
        return {**json.loads(row["terms"]), "client": row["client"], "venue_id": row["venue_id"],
                "trigger_id": row["trigger_id"], "oco_ref": row["oco_ref"], "state": row["state"]}

    def unconfirmed(self):
        rows = self.db.execute("SELECT client FROM protections WHERE account=? AND state='submitting'", (self.account,))
        return [ClientOrderId(row["client"]) for row in rows]

    def rejected(self, clients):
        with self.db:
            self.db.executemany("UPDATE protections SET state='rejected' WHERE account=? AND client=? AND venue_id IS NULL",
                                ((self.account, str(client)) for client in clients))

    def client_for(self, venue_id):
        row = self.db.execute("SELECT client FROM protections WHERE account=? AND (venue_id=? OR trigger_id=?)",
                              (self.account, str(venue_id), str(venue_id))).fetchone()
        return ClientOrderId(row["client"]) if row else None

    def bind(self, record, row):
        with self.db:
            self._bind(record, row)

    def bind_pair(self, rows):
        with self.db:
            records = [self.get(row["label"]) for row in rows]
            if (len(records) != 2 or any(record is None for record in records)
                    or records[0]["links"] != [records[1]["client"]] or records[1]["links"] != [records[0]["client"]]):
                raise ValueError("Coinbase acknowledgement does not identify both recorded protection legs")
            for record, row in zip(records, rows, strict=True):
                self._bind(record, row, pair_reply=True)

    def _bind(self, record, row, *, pair_reply=False):
        if record is None:
            raise ValueError("Coinbase protection acknowledgement contains an unrecorded label")
        client = record["client"]
        venue_id = required_id(row, "order_id")
        parent = str(row["trigger_order_id"]) if row.get("trigger_order_id") is not None else None
        current, trigger = record["venue_id"], record["trigger_id"]
        if (row.get("label") != client or row["instrument_name"] != record["params"]["instrument_name"]
                or row["direction"].upper() != record["side"] or record["state"] == "rejected"):
            raise ValueError("Coinbase protection identity conflicts with the recorded request")
        wire_type = row.get("original_order_type") or row["order_type"]
        original = record["params"]["type"]
        if wire_type != original:
            child_types = {"stop_market": "market", "take_market": "market", "trailing_stop": "market",
                           "stop_limit": "limit", "take_limit": "limit"}
            if not parent or child_types.get(original) != wire_type:
                raise ValueError("Coinbase execution type conflicts with the recorded trigger")
        for identity in (venue_id, parent):
            owner = self.client_for(identity) if identity is not None else None
            if owner is not None and str(owner) != client:
                raise ValueError("Coinbase protection ID is already owned by another order")
        prior_trigger = current is not None and trigger == venue_id and current != venue_id
        if current is not None and venue_id != current and not prior_trigger:
            if venue_id == trigger or parent != current or record["params"]["type"] in {"market", "limit"}:
                raise ValueError("Coinbase protection order ID changed without its trigger identity")
        if parent is not None and trigger is not None and parent != trigger:
            raise ValueError("Coinbase protection has conflicting trigger order IDs")
        group = str(row["oco_ref"]) if row.get("oco_ref") is not None else None
        if record["links"] and (row.get("reduce_only") is not True or (not pair_reply and not group and not current)):
            raise ValueError("Coinbase has not confirmed this reduce-only protection group")
        if record["links"] and row.get("trigger_fill_condition") is not None:
            expected = "incremental" if record["contingency"] == "OUO" else "first_hit"
            if row["trigger_fill_condition"] != expected:
                raise ValueError("Coinbase protection fill condition differs from the requested group")
        if record["oco_ref"] is not None and group is not None and group != record["oco_ref"]:
            raise ValueError("Coinbase protection has conflicting exchange groups")
        if record["links"] and group:
            peer = self.get(record["links"][0])
            if peer is None or peer["oco_ref"] not in (None, group):
                raise ValueError("Coinbase protection legs belong to different exchange groups")
        # 原组请求的迟到回执可以证明另一条腿；不能把已触发的执行单改回旧单号。
        if prior_trigger:
            return
        terms = record.copy()
        timestamp = int(row["last_update_timestamp"])
        confirmed = {key: row[key] for key in ("trigger", "trigger_price", "trigger_offset") if row.get(key) is not None}
        if confirmed and timestamp > record.get("updated_ms", -1):
            terms["last_trigger"] = {**record.get("last_trigger", {}), **confirmed}
        terms["updated_ms"] = max(timestamp, record.get("updated_ms", -1))
        if (current, trigger, record["oco_ref"], record.get("last_trigger"), record.get("updated_ms")) == (
                venue_id, trigger or parent, record["oco_ref"] or group, terms.get("last_trigger"), terms["updated_ms"]):
            return
        for key in ("client", "venue_id", "trigger_id", "oco_ref", "state"):
            del terms[key]
        self.db.execute("""UPDATE protections SET venue_id=?, trigger_id=COALESCE(trigger_id,?),
                        oco_ref=COALESCE(oco_ref,?), terms=?, state='bound' WHERE account=? AND client=?""",
                        (venue_id, parent, group, json.dumps(terms, separators=(",", ":")), self.account, client))


def expected_terms(record):
    terms = record["params"]
    return {**terms, "side": record["side"], "order_type": record["kind"],
            "quantity": terms["amount"], "created_ms": record["created_ms"]}


def report_linkage(record):
    if not record or record["state"] != "bound" or not record["links"]:
        return {}
    return {"order_list_id": OrderListId(record["list"]),
            "linked_order_ids": [ClientOrderId(link) for link in record["links"]],
            "contingency_type": ContingencyType[record["contingency"]]}
