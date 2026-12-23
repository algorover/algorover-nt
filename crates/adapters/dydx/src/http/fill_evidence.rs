// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! dYdX 模拟盘只读成交证据解析，不发单也不修改账本。

use chrono::DateTime;
use rust_decimal::Decimal;
use std::future::Future;

// Indexer 默认最大 offset 为 25,000；每页 1,000 条时最多读取 26 页。
// 服务端配置更低、分页发生变化或数据超过上限时均返回错误，不能当作完整数据。
const MAX_FILL_ROWS: u64 = 26_000;
const MAX_FILL_PAGES: u32 = 26;

/// 校验服务端分页合同；总数只反映该次响应中 Indexer 已处理的数据。
fn checked_page<'a>(
    raw: &'a serde_json::Value,
    page_limit: u32,
    expected_offset: u64,
    expected_total: Option<u64>,
) -> anyhow::Result<(u64, &'a Vec<serde_json::Value>)> {
    let rows = raw
        .get("fills")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing fills"))?;
    let page_size = raw
        .get("pageSize")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing pageSize"))?;
    let total = raw
        .get("totalResults")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing totalResults"))?;
    let offset = raw
        .get("offset")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing offset"))?;
    if total > MAX_FILL_ROWS {
        anyhow::bail!("dYdX fill evidence exceeds 26,000 rows; bounded query required");
    }
    if page_size == 0
        || page_size != u64::from(page_limit)
        || offset != expected_offset
        || expected_total.is_some_and(|prior| prior != total)
        || offset > total
        || rows.len() as u64 != page_size.min(total - offset)
    {
        anyhow::bail!("dYdX fill evidence is incomplete, paginated or inconsistent");
    }
    Ok((total, rows))
}

/// 模拟盘基线只需要成交 ID；不将费用或额外元数据变成新下单前置条件。
pub(super) async fn collect_fill_ids<Get, Fut>(
    page_limit: u32,
    mut get_page: Get,
) -> anyhow::Result<Vec<String>>
where
    Get: FnMut(u32) -> Fut,
    Fut: Future<Output = anyhow::Result<serde_json::Value>>,
{
    let mut ids = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut expected_total = None;
    let mut last_height = 0_u64;
    for page in 1..=MAX_FILL_PAGES {
        let raw = get_page(page).await?;
        let (total, rows) = checked_page(&raw, page_limit, ids.len() as u64, expected_total)?;
        expected_total = Some(total);
        for row in rows {
            let id = row
                .get("id")
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.is_empty() && value.trim() == *value && value.len() <= 128)
                .ok_or_else(|| anyhow::anyhow!("dYdX fill baseline missing ID"))?;
            let height = row
                .get("createdAtHeight")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| anyhow::anyhow!("dYdX fill baseline missing height"))?
                .parse::<u64>()?;
            if height == 0 || height < last_height || !seen.insert(id.to_owned()) {
                anyhow::bail!("dYdX fill baseline changed across pages");
            }
            last_height = height;
            ids.push(id.to_owned());
        }
        if ids.len() as u64 == total {
            return Ok(ids);
        }
    }
    anyhow::bail!("dYdX fill baseline exceeds the maximum page count")
}

/// 按 Indexer 的 eventId 顺序合并有界分页；跨页变化或截断不返回部分数据。
pub(super) async fn collect_fill_evidence<Get, Fut, Instrument>(
    expected_subaccount_number: u32,
    page_limit: u32,
    mut get_page: Get,
    instrument_id: Instrument,
) -> anyhow::Result<Vec<serde_json::Value>>
where
    Get: FnMut(u32) -> Fut,
    Fut: Future<Output = anyhow::Result<serde_json::Value>>,
    Instrument: Fn(&str) -> String,
{
    let mut records = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut expected_total = None;
    let mut last_height = 0_u64;
    for page in 1..=MAX_FILL_PAGES {
        let raw = get_page(page).await?;
        let (total, rows) = parse_fill_evidence(
            &raw,
            expected_subaccount_number,
            page_limit,
            records.len() as u64,
            expected_total,
            &instrument_id,
        )?;
        expected_total = Some(total);
        for row in rows {
            let trade_id = row["trade_id"]
                .as_str()
                .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing trade ID"))?;
            let height = row["created_at_height"]
                .as_u64()
                .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing height"))?;
            if !seen.insert(trade_id.to_owned()) || height < last_height {
                anyhow::bail!("dYdX fill evidence changed across pages");
            }
            last_height = height;
            records.push(row);
        }
        if records.len() as u64 == total {
            return Ok(records);
        }
    }
    anyhow::bail!("dYdX fill evidence exceeds the maximum page count")
}

/// 将 Indexer 单页成交转换为保留精度的证据；绝不将查询参数当作返回的账户字段。
pub(super) fn parse_fill_evidence<F>(
    raw: &serde_json::Value,
    expected_subaccount_number: u32,
    page_limit: u32,
    expected_offset: u64,
    expected_total: Option<u64>,
    instrument_id: F,
) -> anyhow::Result<(u64, Vec<serde_json::Value>)>
where
    F: Fn(&str) -> String,
{
    let (total, rows) = checked_page(raw, page_limit, expected_offset, expected_total)?;
    let mut seen = std::collections::HashSet::new();
    let mut result = Vec::with_capacity(rows.len());
    for row in rows {
        let required = |key: &str| -> anyhow::Result<&str> {
            row.get(key)
                .and_then(serde_json::Value::as_str)
                .filter(|value| !value.is_empty() && value.trim() == *value)
                .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing or invalid {key}"))
        };
        let id = required("id")?;
        let order_id = required("orderId")?;
        if id.len() > 128 || order_id.len() > 128 || !seen.insert(id) {
            anyhow::bail!("dYdX fill evidence has invalid or duplicate ID");
        }
        let number = row
            .get("subaccountNumber")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence missing subaccountNumber"))?;
        if number != u64::from(expected_subaccount_number) {
            anyhow::bail!("dYdX fill evidence subaccount mismatch");
        }
        let side = required("side")?;
        let liquidity = required("liquidity")?;
        let fill_type = required("type")?;
        let market = required("market")?;
        if !matches!(side, "BUY" | "SELL")
            || !matches!(liquidity, "MAKER" | "TAKER")
            || !matches!(
                fill_type,
                "LIMIT"
                    | "MARKET"
                    | "LIQUIDATED"
                    | "LIQUIDATION"
                    | "DELEVERAGED"
                    | "OFFSETTING"
                    | "TWAP_SUBORDER"
            )
            || required("marketType")? != "PERPETUAL"
            || market.len() > 64
            || !market
                .bytes()
                .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'-')
        {
            anyhow::bail!("dYdX fill evidence has unsupported type, market or side");
        }
        let quantity = required("size")?;
        let price = required("price")?;
        let fee = required("fee")?;
        if Decimal::from_str_exact(quantity)? <= Decimal::ZERO
            || Decimal::from_str_exact(price)? <= Decimal::ZERO
        {
            anyhow::bail!("dYdX fill evidence has invalid quantity or price");
        }
        Decimal::from_str_exact(fee)?;
        let metadata = required("clientMetadata")?.parse::<u32>()?;
        let height = required("createdAtHeight")?.parse::<u64>()?;
        let time = DateTime::parse_from_rfc3339(required("createdAt")?)?
            .timestamp_nanos_opt()
            .filter(|value| *value > 0)
            .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence has invalid timestamp"))?;
        if height == 0 {
            anyhow::bail!("dYdX fill evidence has invalid height");
        }
        // 附加费用独立返回；字段缺失保持 null，不能推断为零或并入交易手续费。
        let optional_fee = |key: &str| -> anyhow::Result<Option<&str>> {
            match row.get(key) {
                None | Some(serde_json::Value::Null) => Ok(None),
                Some(value) => {
                    let raw = value
                        .as_str()
                        .ok_or_else(|| anyhow::anyhow!("dYdX fill evidence invalid {key}"))?;
                    Decimal::from_str_exact(raw)?;
                    Ok(Some(raw))
                }
            }
        };
        result.push(serde_json::json!({
            "trade_id": id,
            "venue_order_id": order_id,
            "created_at_height": height,
            "liquidity_side": liquidity,
            "instrument_id": instrument_id(market),
            "side": side,
            "quantity": quantity,
            "price": price,
            "commission": format!("{fee} USDC"),
            "ts_event_ns": time,
            "subaccount_number": number,
            "client_metadata": metadata,
            "fill_type": fill_type,
            "builder_fee": optional_fee("builderFee")?,
            "order_router_fee": optional_fee("orderRouterFee")?,
        }));
    }
    Ok((total, result))
}
