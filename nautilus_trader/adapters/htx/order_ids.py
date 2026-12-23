import hashlib
from dataclasses import dataclass, replace
from decimal import Decimal

from nautilus_trader.model.identifiers import ClientOrderId


def wire_id(client_id):
    raw = str(client_id).encode("utf-8")
    digest = hashlib.blake2b(raw, digest_size=8, person=b"htx-order-id-v1").digest()
    return str(1 + int.from_bytes(digest, "big") % (2**63 - 1))


def account_fingerprint(environment, uid):
    if not str(uid).isascii() or not str(uid).isdigit() or int(uid) <= 0:
        raise ValueError("HTX invalid account UID")
    return hashlib.sha256(f"HTX:{environment.lower()}:{uid}".encode("ascii")).hexdigest()


@dataclass(frozen=True)
class Intent:
    client_id: str
    instrument: str
    side: str
    quantity: Decimal
    created_ns: int
    order_type: str
    price: Decimal | None


class OrderIdentities:
    def __init__(self):
        self.by_wire = {}
        self.by_venue = {}
        self.venue_ids = {}
        self.bound_terms = {}

    def add(self, intent, venue_id=None):
        key = wire_id(intent.client_id)
        previous = self.by_wire.get(key)
        # 接受意图和发往交易所的时间分别由账本和执行端记录，重连只复核同一单的原始交易条款。
        if previous is not None and replace(intent, created_ns=previous.created_ns) != previous:
            raise ValueError("HTX client order ID collision or changed original terms")
        if previous is None:
            self.by_wire[key] = intent
        if venue_id:
            self.bind(intent.client_id, str(venue_id), intent.instrument, intent.side)
        return key

    def bind(self, client_id, venue_id, instrument=None, side=None):
        other = self.by_venue.get(venue_id)
        known = self.venue_ids.get(client_id)
        if (known is not None and known != venue_id) or (other is not None and other != client_id):
            raise ValueError("HTX conflicting exchange order identity")
        if instrument is not None:
            terms = (str(instrument), side)
            if self.bound_terms.setdefault(venue_id, terms) != terms:
                raise ValueError("HTX exchange order ID has conflicting instrument or side")
        self.by_venue[venue_id] = client_id
        self.venue_ids[client_id] = venue_id

    def resolve(self, venue_id, echoed, instrument, side, quantity=None, created_ns=None,
                order_type=None, price=None):
        owner = self.by_venue.get(venue_id)
        candidate = self.by_wire.get(str(echoed))
        if owner:
            if venue_id in self.bound_terms and self.bound_terms[venue_id] != (str(instrument), side):
                raise ValueError("HTX reported instrument or side conflicts with its exchange order ID")
            if echoed not in (None, "", 0, "0") and str(echoed) != wire_id(owner):
                raise ValueError("HTX echoed client order ID conflicts with exchange order ID")
            return ClientOrderId(owner)
        if candidate is None:
            return None
        if quantity is None or created_ns is None:
            return None
        if (candidate.instrument != str(instrument) or candidate.side != side
                or candidate.quantity != quantity or candidate.order_type != order_type
                or candidate.price != price or created_ns < candidate.created_ns - 5_000_000_000
                or created_ns > candidate.created_ns + 8 * 3600 * 10**9):
            raise ValueError("HTX client order ID matched different order terms or creation time")
        self.bind(candidate.client_id, venue_id, instrument, side)
        return ClientOrderId(candidate.client_id)
