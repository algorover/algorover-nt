# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
# -------------------------------------------------------------------------------------------------
"""
Nautilus ``ClientOrderId`` <-> Lighter integer ``client_order_index`` mapping.

The index is a pure function of the client order ID string (BLAKE2b, masked
to 31 positive bits, never ``0``), so it is identical across processes,
platforms and wheel builds. After a restart the mapping is rebuilt from the
cached orders without any extra persistence, and reconciliation reports that
echo the numeric index resolve back to the original ``ClientOrderId``.

A derived index that collides with a *different* live order is refused (the
order is rejected) instead of probing to another value, because a probed
value would not be reproducible after restart.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable

from nautilus_trader.adapters.lighter.constants import LIGHTER_CLIENT_ORDER_INDEX_MAX
from nautilus_trader.model.identifiers import ClientOrderId


def derive_client_order_index(client_order_id: ClientOrderId | str) -> int:
    """
    Return the deterministic Lighter ``client_order_index`` for a client order ID.

    Parameters
    ----------
    client_order_id : ClientOrderId or str
        The Nautilus client order ID.

    Returns
    -------
    int
        Value in ``[1, 2**31 - 1]``.

    """
    value = client_order_id.value if isinstance(client_order_id, ClientOrderId) else client_order_id
    digest = hashlib.blake2b(value.encode("utf-8"), digest_size=8, person=b"lighter-cloid").digest()
    index = int.from_bytes(digest, "big") & LIGHTER_CLIENT_ORDER_INDEX_MAX
    return index or 1


class ClientOrderIndexCollisionError(ValueError):
    """
    Raised when a derived index is already bound to a different live order.
    """


class LighterClientOrderIndexMap:
    """
    Bidirectional map between ``ClientOrderId`` and Lighter ``client_order_index``.
    """

    def __init__(self) -> None:
        self._by_index: dict[int, ClientOrderId] = {}
        self._by_cloid: dict[ClientOrderId, int] = {}

    def __len__(self) -> int:
        return len(self._by_index)

    def register(self, client_order_id: ClientOrderId) -> int:
        """
        Register ``client_order_id`` and return its venue index.

        Raises
        ------
        ClientOrderIndexCollisionError
            If the derived index is bound to a different client order ID.

        """
        index = derive_client_order_index(client_order_id)
        existing = self._by_index.get(index)
        if existing is not None and existing != client_order_id:
            raise ClientOrderIndexCollisionError(
                f"Lighter client_order_index {index} for {client_order_id!r} collides with "
                f"live order {existing!r}; resubmit with a different client order ID",
            )
        self._by_index[index] = client_order_id
        self._by_cloid[client_order_id] = index
        return index

    def index(self, client_order_id: ClientOrderId) -> int | None:
        return self._by_cloid.get(client_order_id)

    def resolve(self, value: ClientOrderId | str | int | None) -> ClientOrderId | None:
        """
        Resolve a venue numeric client index (or its string echo) to the Nautilus ID.
        """
        if value is None:
            return None
        if isinstance(value, ClientOrderId):
            value = value.value
        try:
            index = int(value)
        except (TypeError, ValueError):
            return None
        return self._by_index.get(index)

    def remove(self, client_order_id: ClientOrderId) -> None:
        index = self._by_cloid.pop(client_order_id, None)
        if index is not None and self._by_index.get(index) == client_order_id:
            del self._by_index[index]

    def rebuild(self, client_order_ids: Iterable[ClientOrderId]) -> int:
        """
        Rebuild the map from (cached) client order IDs; returns the number mapped.

        Earlier IDs win on (astronomically unlikely) collisions.
        """
        self._by_index.clear()
        self._by_cloid.clear()
        count = 0
        for client_order_id in client_order_ids:
            try:
                self.register(client_order_id)
                count += 1
            except ClientOrderIndexCollisionError:
                continue
        return count
