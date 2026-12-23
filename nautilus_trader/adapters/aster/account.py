"""Aster 保证金账户：由交易所折算抵押资产，统一凭证检查与执行端的资金口径。"""

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

from nautilus_trader.adapters.aster.http import AsterError


@dataclass(frozen=True)
class AccountAmounts:
    """全部金额以 USDT 计价；例如权益 620、浮盈 20、现金 600、可用保证金 590。"""

    equity: Decimal
    unrealized_pnl: Decimal
    available: Decimal
    initial_margin: Decimal
    maintenance_margin: Decimal

    @property
    def cash(self) -> Decimal:
        # Nautilus 会另外计算持仓浮盈；联合保证金权益须先扣掉同一份浮盈。
        return self.equity - self.unrealized_pnl


async def read_margin_mode(http: Any) -> bool:
    """只接受交易所明确的布尔模式；字段缺失或字符串不能隐式降级为单资产。"""
    payload = await http.request("GET", "/fapi/v3/multiAssetsMargin", private=True)
    if not isinstance(payload, dict) or type(payload.get("multiAssetsMargin")) is not bool:
        raise AsterError("invalid_account_response")
    return payload["multiAssetsMargin"]


def account_amounts(payload: dict[str, Any]) -> AccountAmounts:
    """使用账户汇总金额；不得累加 assets 中 BTC、ETH 等不同币种的原始数量。"""
    fields = ("totalMarginBalance", "totalUnrealizedProfit", "availableBalance",
              "totalInitialMargin", "totalMaintMargin")
    try:
        values = [Decimal(str(payload[name])) for name in fields]
    except (KeyError, TypeError, ValueError, InvalidOperation):
        raise AsterError("invalid_account_response") from None
    if not all(value.is_finite() for value in values) or any(value < 0 for value in values[3:]):
        raise AsterError("invalid_account_response")
    # 亏损或负可用保证金仍如实返回，由上层资金门禁阻止开仓，不伪装为零余额。
    return AccountAmounts(*values)


async def read_account(http: Any) -> dict[str, Any]:
    """按模式读取权威视图；联合保证金失败时不回退到遗漏抵押资产的普通视图。"""
    multi_asset = await read_margin_mode(http)
    endpoint = "/fapi/v3/accountWithJoinMargin" if multi_asset else "/fapi/v3/account"
    payload = await http.request("GET", endpoint, private=True)
    if not isinstance(payload, dict):
        raise AsterError("invalid_account_response")
    account_amounts(payload)
    return payload
