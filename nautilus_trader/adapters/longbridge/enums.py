"""Longbridge environment and SDK enum mappings."""

from __future__ import annotations

import os
from enum import Enum
from enum import unique
from typing import Any

from nautilus_trader.model.enums import OrderSide
from nautilus_trader.model.enums import OrderStatus
from nautilus_trader.model.enums import OrderType
from nautilus_trader.model.enums import TimeInForce


@unique
class LongbridgeEnvironment(Enum):
    """Longbridge real or official paper-trading environment."""

    LIVE = "LIVE"
    DEMO = "DEMO"

    @property
    def is_demo(self) -> bool:
        return self == LongbridgeEnvironment.DEMO


def resolve_longbridge_environment(
    environment: LongbridgeEnvironment | str | None,
) -> LongbridgeEnvironment:
    """Resolve a case-insensitive Longbridge environment value."""
    if environment is None:
        return LongbridgeEnvironment.LIVE
    if isinstance(environment, LongbridgeEnvironment):
        return environment
    return LongbridgeEnvironment[str(environment).upper()]


def resolve_longbridge_api_credentials(
    app_key: str | None,
    app_secret: str | None,
    access_token: str | None,
    *,
    demo: bool,
) -> tuple[str | None, str | None, str | None]:
    """Fill missing credentials from environment-specific variables."""
    prefix = "LONGBRIDGE_DEMO" if demo else "LONGBRIDGE_LIVE"
    return (
        app_key or os.environ.get(f"{prefix}_APP_KEY"),
        app_secret or os.environ.get(f"{prefix}_APP_SECRET"),
        access_token or os.environ.get(f"{prefix}_ACCESS_TOKEN"),
    )


def longbridge_enum_name(value: Any) -> str:
    """Return the terminal name of a Longbridge SDK enum or fixture value."""
    text = str(value).strip()
    if not text:
        raise ValueError("Longbridge enum value is empty")
    return text.rsplit(".", 1)[-1]


def parse_order_side(value: Any) -> OrderSide:
    """Map a Longbridge order side into Nautilus."""
    name = longbridge_enum_name(value).lower()
    try:
        return {"buy": OrderSide.BUY, "sell": OrderSide.SELL}[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported Longbridge order side {value!s}") from exc


def parse_order_type(value: Any) -> OrderType:
    """Map supported Longbridge stock order types into Nautilus."""
    name = longbridge_enum_name(value).upper()
    try:
        return {
            "LO": OrderType.LIMIT,
            "ELO": OrderType.LIMIT,
            "MO": OrderType.MARKET,
        }[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported Longbridge order type {value!s}") from exc


def parse_time_in_force(value: Any) -> TimeInForce:
    """Map supported Longbridge time-in-force values into Nautilus."""
    name = longbridge_enum_name(value).lower()
    try:
        return {
            "day": TimeInForce.DAY,
            "goodtilcanceled": TimeInForce.GTC,
            "goodtildate": TimeInForce.GTD,
        }[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported Longbridge time in force {value!s}") from exc


def parse_order_status(value: Any) -> OrderStatus:
    """Map every non-conditional Longbridge order lifecycle state into Nautilus."""
    name = longbridge_enum_name(value).lower()
    try:
        return {
            "notreported": OrderStatus.SUBMITTED,
            "replacednotreported": OrderStatus.SUBMITTED,
            "protectednotreported": OrderStatus.SUBMITTED,
            "varietiesnotreported": OrderStatus.SUBMITTED,
            "waittonew": OrderStatus.SUBMITTED,
            "new": OrderStatus.ACCEPTED,
            "waittoreplace": OrderStatus.PENDING_UPDATE,
            "pendingreplace": OrderStatus.PENDING_UPDATE,
            "replaced": OrderStatus.ACCEPTED,
            "partialfilled": OrderStatus.PARTIALLY_FILLED,
            "waittocancel": OrderStatus.PENDING_CANCEL,
            "pendingcancel": OrderStatus.PENDING_CANCEL,
            "rejected": OrderStatus.REJECTED,
            "canceled": OrderStatus.CANCELED,
            "expired": OrderStatus.EXPIRED,
            "partialwithdrawal": OrderStatus.CANCELED,
            "filled": OrderStatus.FILLED,
        }[name]
    except KeyError as exc:
        raise ValueError(f"Unsupported Longbridge order status {value!s}") from exc
