"""独立场所身份与公开历史网关，不复用 DERIBIT 场所。"""
from nautilus_trader.model.identifiers import Venue

COINBASE_INTL = "COINBASE_INTL"
COINBASE_INTL_VENUE = Venue(COINBASE_INTL)
HTTP_BASE_URL = "https://drb.coinbase.com/api/v2"
# 仅登记已验证的源周期；4h、UTC 日线从 1h 合成。
CANDLE_MINUTES = (1, 3, 5, 10, 15, 30, 60)
