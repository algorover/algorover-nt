"""Kalshi adapter enumerations."""

from __future__ import annotations

from enum import Enum
from enum import unique


@unique
class KalshiEnvironment(Enum):
    """Kalshi trading environment; the demo exchange has its own hosts and credentials."""

    DEMO = "DEMO"
    LIVE = "LIVE"

    @property
    def is_demo(self) -> bool:
        return self == KalshiEnvironment.DEMO


def resolve_kalshi_environment(value: KalshiEnvironment | str) -> KalshiEnvironment:
    if isinstance(value, KalshiEnvironment):
        return value
    return KalshiEnvironment(str(value).strip().upper())
