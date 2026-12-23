# Coinbase 国际永续公开样本

公开来源为 `https://drb.coinbase.com/api/v2/public`，2026-11-03 抓取，不包含账户数据。

- `btc.json`：`get_instrument?instrument_name=BTC_USDC-PERPETUAL` 的解析所需字段，保留原始数值。
- `chart-1h.json`：`get_tradingview_chart_data` 响应的前三条并行数组，参数与来源随样本保存。ticks 为开盘毫秒，必须在 Live 下载层加一小时后作为回测事件；volume 为基础币量。

时间含义由同区间 60 根 1m 与 1h OHLCV 比对确认。样本仅说明当前网关返回的历史，不证明迁移前旧 INTX 的数据血缘。完整下载验收由策略仓接入记录保存；测试不依赖网络。
