"""Gate.io adapter enumerations."""

from __future__ import annotations

from enum import Enum
from enum import unique


@unique
class GateioEnvironment(Enum):
    """Gate.io trading environment (DEMO maps to official testnet)."""

    LIVE = "LIVE"
    DEMO = "DEMO"

    @property
    def is_demo(self) -> bool:
        return self == GateioEnvironment.DEMO


@unique
class GateioProductType(Enum):
    """Product categories encoded into Nautilus instrument IDs."""

    SPOT = "SPOT"
    PERP = "PERP"

    @property
    def settle(self) -> str | None:
        if self == GateioProductType.PERP:
            return "usdt"
        return None


def resolve_gateio_environment(
    environment: GateioEnvironment | str | None,
    *,
    demo: bool = False,
) -> GateioEnvironment:
    """Resolve DEMO/LIVE; `environment` wins over legacy `demo` bool."""
    if environment is None:
        return GateioEnvironment.DEMO if demo else GateioEnvironment.LIVE
    if isinstance(environment, GateioEnvironment):
        return environment
    return GateioEnvironment[str(environment).upper()]
