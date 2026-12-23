"""Alpaca environment enumerations."""

from __future__ import annotations

import os
from enum import Enum
from enum import unique


@unique
class AlpacaEnvironment(Enum):
    """Alpaca trading environment (aligned with AlgoRover DEMO/LIVE injection)."""

    LIVE = "LIVE"
    DEMO = "DEMO"

    @property
    def is_demo(self) -> bool:
        return self == AlpacaEnvironment.DEMO


def resolve_alpaca_environment(
    environment: AlpacaEnvironment | str | None,
    *,
    demo: bool = False,
) -> AlpacaEnvironment:
    """Resolve DEMO/LIVE; `environment` wins over legacy `demo` bool."""
    if environment is None:
        return AlpacaEnvironment.DEMO if demo else AlpacaEnvironment.LIVE
    if isinstance(environment, AlpacaEnvironment):
        return environment
    return AlpacaEnvironment[str(environment).upper()]


def resolve_alpaca_api_credentials(
    api_key: str | None,
    api_secret: str | None,
    *,
    demo: bool,
) -> tuple[str | None, str | None]:
    """Fill missing keys from `ALPACA_DEMO_*` or `ALPACA_LIVE_*`."""
    prefix = "ALPACA_DEMO" if demo else "ALPACA_LIVE"
    return (
        api_key or os.environ.get(f"{prefix}_API_KEY"),
        api_secret or os.environ.get(f"{prefix}_API_SECRET"),
    )
