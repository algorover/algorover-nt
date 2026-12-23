"""Aster 场所身份与公开历史网关。"""
from nautilus_trader.model.identifiers import Venue

ASTER = "ASTER"
ASTER_VENUE = Venue(ASTER)
# 历史回测固定读取主网公开接口；测试网的数据深度不能作为回测来源。
ASTER_HTTP_BASE_URL = "https://fapi.asterdex.com/fapi/v3"
