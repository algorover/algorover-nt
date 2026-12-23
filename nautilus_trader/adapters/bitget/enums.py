"""Bitget adapter enumerations."""

from __future__ import annotations

from enum import Enum
from enum import unique


@unique
class BitgetEnvironment(Enum):
    """Bitget trading environment (aligned with AlgoRover DEMO/LIVE injection)."""

    LIVE = "LIVE"
    DEMO = "DEMO"

    @property
    def is_demo(self) -> bool:
        return self == BitgetEnvironment.DEMO


@unique
class BitgetProductType(Enum):
    """Bitget UTA product categories used by Basic Mode."""

    SPOT = "SPOT"
    USDT_FUTURES = "USDT-FUTURES"
    USDC_FUTURES = "USDC-FUTURES"
    MARGIN = "MARGIN"
    COIN_FUTURES = "COIN-FUTURES"

    @property
    def ws_inst_type(self) -> str:
        return {
            BitgetProductType.SPOT: "spot",
            BitgetProductType.USDT_FUTURES: "usdt-futures",
            BitgetProductType.USDC_FUTURES: "usdc-futures",
            BitgetProductType.MARGIN: "margin",
            BitgetProductType.COIN_FUTURES: "coin-futures",
        }[self]


def resolve_bitget_environment(
    environment: BitgetEnvironment | str | None,
    *,
    demo: bool = False,
) -> BitgetEnvironment:
    """Resolve DEMO/LIVE; `environment` wins over legacy `demo` bool."""
    if environment is None:
        return BitgetEnvironment.DEMO if demo else BitgetEnvironment.LIVE
    if isinstance(environment, BitgetEnvironment):
        return environment
    return BitgetEnvironment[str(environment).upper()]
