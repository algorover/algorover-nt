"""The OMS a live execution client should use for one strategy."""

from __future__ import annotations

from nautilus_trader.model.enums import OmsType


def oms_from_config(value: object, default: OmsType) -> OmsType:
    """``HEDGING`` or ``NETTING`` from an exec-client config, else ``default``.

    A strategy names one mode. Dual-mode venues send that mode's order fields;
    the historical constructor value remains the default when the config omits it.
    """
    if value is None or value == "":
        return default
    if isinstance(value, OmsType):
        chosen = value
    else:
        try:
            chosen = OmsType[str(value).upper()]
        except KeyError as exc:
            raise ValueError(f"oms_type must be HEDGING or NETTING, was {value}") from exc
    if chosen not in (OmsType.HEDGING, OmsType.NETTING):
        raise ValueError(f"oms_type must be HEDGING or NETTING, was {value}")
    return chosen


def hedge_leg(position_id: str | None, order_side: str, reduce_only: bool) -> str | None:
    """``long`` or ``short`` for a hedge-mode order field.

    A position id that already names the leg wins. Otherwise an opening buy is long
    and an opening sell is short; a reduce-only order closes the opposite leg.
    """
    text = (position_id or "").upper()
    if text.endswith("LONG"):
        return "long"
    if text.endswith("SHORT"):
        return "short"
    side = order_side.upper()
    if side == "BUY":
        return "short" if reduce_only else "long"
    if side == "SELL":
        return "long" if reduce_only else "short"
    return None
