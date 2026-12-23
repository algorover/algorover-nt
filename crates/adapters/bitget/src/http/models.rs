//! Data transfer objects for Bitget HTTP API responses.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Standard Bitget API response envelope.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetApiResponse<T> {
    /// Bitget result code (`00000` indicates success).
    pub code: String,
    /// Human-readable result message.
    pub msg: String,
    /// Endpoint-specific payload.
    pub data: T,
}

/// Instrument returned by `GET /api/v3/market/instruments`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetInstrument {
    /// Native Bitget symbol.
    pub symbol: String,
    /// Product category when present.
    #[serde(default)]
    pub category: Option<String>,
    /// Base asset.
    pub base_coin: String,
    /// Quote asset.
    pub quote_coin: String,
    /// Instrument status.
    pub status: String,
    /// Futures type (`perpetual` / `delivery`) when present.
    #[serde(default, rename = "type")]
    pub contract_type: Option<String>,
    /// Price decimal places.
    #[serde(default)]
    pub price_precision: Option<String>,
    /// Quantity decimal places.
    #[serde(default)]
    pub quantity_precision: Option<String>,
    /// Quote amount decimal places.
    #[serde(default)]
    pub quote_precision: Option<String>,
    /// Futures price tick / multiplier.
    #[serde(default)]
    pub price_multiplier: Option<String>,
    /// Futures quantity step / multiplier.
    #[serde(default)]
    pub quantity_multiplier: Option<String>,
    /// Minimum order quantity (base coin).
    #[serde(default)]
    pub min_order_qty: Option<String>,
    /// Maximum order quantity (base coin); `0` means unlimited.
    #[serde(default)]
    pub max_order_qty: Option<String>,
    /// Minimum order notional in quote coin.
    #[serde(default)]
    pub min_order_amount: Option<String>,
    /// Maker fee rate when present.
    #[serde(default)]
    pub maker_fee_rate: Option<String>,
    /// Taker fee rate when present.
    #[serde(default)]
    pub taker_fee_rate: Option<String>,
}

/// Order book snapshot returned by `GET /api/v3/market/orderbook`.
#[derive(Clone, Debug, Deserialize)]
pub struct BitgetOrderBook {
    /// Ask levels as `[price, quantity]`.
    #[serde(rename = "a")]
    pub asks: Vec<[f64; 2]>,
    /// Bid levels as `[price, quantity]`.
    #[serde(rename = "b")]
    pub bids: Vec<[f64; 2]>,
    /// Snapshot timestamp in milliseconds.
    pub ts: String,
}

/// Ticker returned by `GET /api/v3/market/tickers`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetTicker {
    /// Product category.
    pub category: String,
    /// Native Bitget symbol.
    pub symbol: String,
    /// Exchange timestamp in milliseconds.
    pub ts: String,
    /// Last traded price.
    pub last_price: String,
    /// Best ask price.
    pub ask1_price: String,
    /// Best bid price.
    pub bid1_price: String,
    /// Best bid quantity.
    pub bid1_size: String,
    /// Best ask quantity.
    pub ask1_size: String,
    /// Rolling 24-hour volume.
    pub volume_24h: String,
}

/// Public fill returned by `GET /api/v3/market/fills`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetFill {
    /// Exchange execution identifier.
    pub exec_id: String,
    /// Trade price.
    pub price: String,
    /// Trade quantity.
    pub size: String,
    /// Aggressor side.
    pub side: String,
    /// Trade timestamp in milliseconds.
    pub ts: String,
}

/// Candlestick returned by `GET /api/v3/market/candles`.
#[derive(Clone, Debug, Deserialize)]
#[serde(from = "[String; 7]")]
pub struct BitgetCandle {
    /// Candle opening timestamp in milliseconds.
    pub ts: String,
    /// Open price.
    pub open: String,
    /// High price.
    pub high: String,
    /// Low price.
    pub low: String,
    /// Close price.
    pub close: String,
    /// Base-asset volume.
    pub volume: String,
    /// Quote-asset turnover.
    pub turnover: String,
}

impl From<[String; 7]> for BitgetCandle {
    fn from(value: [String; 7]) -> Self {
        let [ts, open, high, low, close, volume, turnover] = value;
        Self {
            ts,
            open,
            high,
            low,
            close,
            volume,
            turnover,
        }
    }
}

/// Current funding rate returned by `GET /api/v3/market/current-fund-rate`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetCurrentFundingRate {
    /// Native Bitget symbol.
    pub symbol: String,
    /// Current funding rate.
    pub funding_rate: String,
    /// Funding interval in hours.
    pub funding_rate_interval: String,
    /// Next funding update timestamp in milliseconds.
    pub next_update: String,
}

/// Historical funding-rate row.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetFundingRateHistory {
    /// Native Bitget symbol.
    pub symbol: String,
    /// Applied funding rate.
    pub funding_rate: String,
    /// Funding timestamp in milliseconds.
    pub funding_rate_timestamp: String,
}

/// Payload returned by `GET /api/v3/market/history-fund-rate`.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetFundingRateHistoryData {
    /// Historical rows.
    pub result_list: Vec<BitgetFundingRateHistory>,
}

/// Account settings returned by `GET /api/v3/account/settings`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetAccountSettings {
    /// Account UID.
    pub uid: String,
    /// Account mode (`hybrid`, `unified`, ...).
    pub account_mode: String,
    /// Account level (`basic`, `advanced`, ...).
    pub account_level: String,
    /// Holding mode (`one_way_mode` / `hedge_mode`).
    pub hold_mode: String,
}

/// Place-order acknowledgement.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetPlaceOrderResult {
    /// Exchange order id.
    pub order_id: String,
    /// Client order id when provided.
    #[serde(default)]
    pub client_oid: String,
}

/// Order details / pending-order row.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetOrder {
    /// Exchange order id.
    pub order_id: String,
    /// Client order id.
    #[serde(default)]
    pub client_oid: String,
    /// Native symbol.
    pub symbol: String,
    /// Order status (`orderStatus` in UTA payloads).
    #[serde(alias = "status", rename = "orderStatus")]
    pub order_status: String,
    /// Limit price when present.
    #[serde(default)]
    pub price: String,
    /// Order quantity.
    #[serde(default)]
    pub qty: String,
    /// Remaining response fields.
    ///
    /// Order queries serialize this struct back to the Python parser. Without
    /// this map, `side`, `orderType` and `timeInForce` are dropped on the way out.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// Order-list payload from `GET /api/v3/trade/unfilled-orders` and
/// `GET /api/v3/trade/history-orders`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BitgetOpenOrdersData {
    /// Open orders.
    pub list: Vec<BitgetOrder>,
    /// Cursor and any other list-envelope fields.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn order_round_trip_keeps_fields_the_report_parser_needs() {
        let raw = json!({
            "orderId": "111",
            "clientOid": "cid-1",
            "symbol": "BTCUSDT",
            "orderStatus": "live",
            "price": "50000",
            "qty": "0.001",
            "side": "buy",
            "orderType": "limit",
            "timeInForce": "gtc",
            "cumExecQty": "0",
            "avgPrice": "0",
            "reduceOnly": "NO",
            "createdTime": "1730295766596",
            "updatedTime": "1730295766691"
        });
        let envelope = json!({
            "code": "00000",
            "msg": "success",
            "data": { "list": [raw], "cursor": "111" }
        });
        let parsed: BitgetApiResponse<BitgetOpenOrdersData> =
            serde_json::from_value(envelope).unwrap();
        let out = serde_json::to_value(&parsed).unwrap();
        let row = &out["data"]["list"][0];

        assert_eq!(row["side"], "buy");
        assert_eq!(row["orderType"], "limit");
        assert_eq!(row["timeInForce"], "gtc");
        assert_eq!(row["orderStatus"], "live");
        assert_eq!(row["reduceOnly"], "NO");
        assert_eq!(row["createdTime"], "1730295766596");
        assert_eq!(out["data"]["cursor"], "111");
    }

    #[test]
    fn missing_order_payload_null_decodes_as_absent() {
        let raw = json!({
            "code": "00000",
            "msg": "success",
            "data": null
        });
        let parsed: BitgetApiResponse<Option<BitgetOrder>> =
            serde_json::from_value(raw).unwrap();

        assert!(parsed.data.is_none());
        assert!(serde_json::to_value(&parsed).unwrap()["data"].is_null());
    }
}
