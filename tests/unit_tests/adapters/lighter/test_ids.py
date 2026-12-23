"""Lighter ClientOrderId <-> client_order_index mapping (restart-stable)."""

from __future__ import annotations

import unittest

from nautilus_trader.adapters.lighter.ids import ClientOrderIndexCollisionError
from nautilus_trader.adapters.lighter.ids import LighterClientOrderIndexMap
from nautilus_trader.adapters.lighter.ids import derive_client_order_index
from nautilus_trader.model.identifiers import ClientOrderId


CLOID = ClientOrderId("O-20260101-000000-001-001-1")


class DeriveClientOrderIndexTests(unittest.TestCase):
    def test_golden_value_is_stable_across_processes_and_platforms(self) -> None:
        # Pinned: changing the derivation would orphan open orders after upgrade.
        assert derive_client_order_index(CLOID) == 2070423855
        assert derive_client_order_index(CLOID.value) == 2070423855

    def test_range_is_positive_31_bit(self) -> None:
        for i in range(2_000):
            index = derive_client_order_index(f"O-{i}")
            assert index >= 1
            assert index <= 2147483647


class ClientOrderIndexMapTests(unittest.TestCase):
    def test_register_resolve_and_remove(self) -> None:
        mapping = LighterClientOrderIndexMap()
        index = mapping.register(CLOID)
        assert index == derive_client_order_index(CLOID)
        assert mapping.register(CLOID) == index  # Idempotent
        assert mapping.resolve(str(index)) == CLOID
        assert mapping.resolve(ClientOrderId(str(index))) == CLOID
        assert mapping.resolve(index) == CLOID
        assert mapping.resolve("not-a-number") is None
        assert mapping.resolve(None) is None
        mapping.remove(CLOID)
        assert mapping.resolve(index) is None
        assert len(mapping) == 0

    def test_collision_with_different_live_order_is_refused(self) -> None:
        mapping = LighterClientOrderIndexMap()
        index = mapping.register(CLOID)
        other = ClientOrderId("O-OTHER")
        mapping._by_index[derive_client_order_index(other)] = ClientOrderId("O-SQUATTER")
        with self.assertRaises(ClientOrderIndexCollisionError):  # noqa: PT027 - 支持标准库独立测试入口
            mapping.register(other)
        assert mapping.resolve(index) == CLOID  # Existing mapping untouched

    def test_rebuild_after_restart_resolves_numeric_echo(self) -> None:
        cached = [ClientOrderId(f"O-20260101-000000-001-001-{i}") for i in range(1, 50)]
        fresh = LighterClientOrderIndexMap()  # New process, no persistence
        assert fresh.rebuild(cached) == len(cached)
        for cloid in cached:
            assert fresh.resolve(str(derive_client_order_index(cloid))) == cloid


if __name__ == "__main__":
    unittest.main()
