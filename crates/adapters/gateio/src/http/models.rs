//! Gate.io APIv4 HTTP response models.
//!
//! Gate does not wrap successful responses in an envelope: `2xx` bodies contain the payload
//! directly, while failures return `{"label": ..., "message": ...}` with a non-`2xx` status.

use std::num::ParseFloatError;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Numeric field that Gate encodes as either a JSON number or a decimal string.
///
/// Futures size fields switch between the two depending on the `X-Gate-Size-Decimal`
/// request header, so all numeric payload fields are normalized to their string form.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(from = "Value")]
pub struct GateioNumber(pub String);

impl From<Value> for GateioNumber {
    fn from(value: Value) -> Self {
        Self(match value {
            Value::String(value) => value,
            Value::Number(value) => value.to_string(),
            Value::Bool(value) => value.to_string(),
            Value::Null => String::new(),
            other => other.to_string(),
        })
    }
}

impl GateioNumber {
    /// Returns the raw decimal string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns whether the field was absent or null.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Parses the field as a floating-point value.
    ///
    /// # Errors
    ///
    /// Returns an error when the field is not a valid decimal number.
    pub fn parse_f64(&self) -> Result<f64, ParseFloatError> {
        self.0.parse()
    }
}

impl std::fmt::Display for GateioNumber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Error body returned by Gate.io for non-success statuses.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct GateioErrorResponse {
    /// Machine-readable error label (e.g. `ORDER_NOT_FOUND`).
    #[serde(default)]
    pub label: String,
    /// Human-readable message.
    #[serde(default)]
    pub message: String,
    /// Optional additional detail.
    #[serde(default)]
    pub detail: Option<String>,
}

/// Futures contract from `GET /futures/{settle}/contracts`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioFuturesContract {
    /// Native contract name, e.g. `BTC_USDT`.
    pub name: String,
    /// Contract quotation type (`direct` for linear, `inverse` for coin-margined).
    #[serde(default, rename = "type")]
    pub quote_type: Option<String>,
    /// Base amount per contract (contract size).
    #[serde(default)]
    pub quanto_multiplier: GateioNumber,
    /// Order price tick size.
    #[serde(default)]
    pub order_price_round: GateioNumber,
    /// Mark price tick size.
    #[serde(default)]
    pub mark_price_round: GateioNumber,
    /// Minimum order size in contracts.
    #[serde(default)]
    pub order_size_min: GateioNumber,
    /// Maximum order size in contracts.
    #[serde(default)]
    pub order_size_max: GateioNumber,
    /// Maximum market-order size in contracts.
    #[serde(default)]
    pub market_order_size_max: GateioNumber,
    /// Whether fractional contract sizes are accepted.
    #[serde(default)]
    pub enable_decimal: Option<bool>,
    /// Minimum leverage.
    #[serde(default)]
    pub leverage_min: GateioNumber,
    /// Maximum leverage.
    #[serde(default)]
    pub leverage_max: GateioNumber,
    /// Maintenance margin rate.
    #[serde(default)]
    pub maintenance_rate: GateioNumber,
    /// Maker fee rate (may be negative).
    #[serde(default)]
    pub maker_fee_rate: GateioNumber,
    /// Taker fee rate.
    #[serde(default)]
    pub taker_fee_rate: GateioNumber,
    /// Current funding rate.
    #[serde(default)]
    pub funding_rate: GateioNumber,
    /// Funding interval in seconds.
    #[serde(default)]
    pub funding_interval: Option<i64>,
    /// Next funding application time in seconds.
    #[serde(default)]
    pub funding_next_apply: Option<f64>,
    /// Last traded price.
    #[serde(default)]
    pub last_price: GateioNumber,
    /// Current mark price.
    #[serde(default)]
    pub mark_price: GateioNumber,
    /// Current index price.
    #[serde(default)]
    pub index_price: GateioNumber,
    /// Whether the contract is being delisted.
    #[serde(default)]
    pub in_delisting: Option<bool>,
    /// Contract status (`trading`, `delisting`, ...).
    #[serde(default)]
    pub status: Option<String>,
}

impl GateioFuturesContract {
    /// Returns whether the contract is tradable (not delisting, status `trading` when present).
    #[must_use]
    pub fn is_tradable(&self) -> bool {
        if self.in_delisting == Some(true) {
            return false;
        }
        match self.status.as_deref() {
            None | Some("") => true,
            Some(status) => status.eq_ignore_ascii_case("trading"),
        }
    }
}

/// One order book level from `GET /futures/{settle}/order_book`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioOrderBookLevel {
    /// Size in contracts.
    #[serde(rename = "s")]
    pub size: GateioNumber,
    /// Price.
    #[serde(rename = "p")]
    pub price: GateioNumber,
}

/// Order book snapshot from `GET /futures/{settle}/order_book`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioOrderBook {
    /// Order book update id (only present when `with_id=true`).
    #[serde(default)]
    pub id: Option<i64>,
    /// Response generation time in seconds (fractional).
    #[serde(default)]
    pub current: Option<f64>,
    /// Order book update time in seconds (fractional).
    #[serde(default)]
    pub update: Option<f64>,
    /// Ask levels, ascending by price.
    #[serde(default)]
    pub asks: Vec<GateioOrderBookLevel>,
    /// Bid levels, descending by price.
    #[serde(default)]
    pub bids: Vec<GateioOrderBookLevel>,
}

/// Public trade from `GET /futures/{settle}/trades`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioTrade {
    /// Trade id.
    pub id: i64,
    /// Native contract name.
    #[serde(default)]
    pub contract: String,
    /// Trade time in seconds (fractional).
    #[serde(default)]
    pub create_time: Option<f64>,
    /// Trade time in milliseconds (fractional).
    #[serde(default)]
    pub create_time_ms: Option<f64>,
    /// Signed size in contracts; negative means the taker sold.
    #[serde(default)]
    pub size: GateioNumber,
    /// Trade price.
    #[serde(default)]
    pub price: GateioNumber,
}

/// Futures ticker from `GET /futures/{settle}/tickers`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioTicker {
    /// Native contract name.
    pub contract: String,
    /// Last traded price.
    #[serde(default)]
    pub last: GateioNumber,
    /// Best ask price.
    #[serde(default)]
    pub lowest_ask: GateioNumber,
    /// Best ask size in contracts.
    #[serde(default)]
    pub lowest_size: GateioNumber,
    /// Best bid price.
    #[serde(default)]
    pub highest_bid: GateioNumber,
    /// Best bid size in contracts.
    #[serde(default)]
    pub highest_size: GateioNumber,
    /// Mark price.
    #[serde(default)]
    pub mark_price: GateioNumber,
    /// Index price.
    #[serde(default)]
    pub index_price: GateioNumber,
    /// Current funding rate.
    #[serde(default)]
    pub funding_rate: GateioNumber,
    /// Rolling 24-hour volume in contracts.
    #[serde(default)]
    pub volume_24h: GateioNumber,
    /// Rolling 24-hour volume in base currency.
    #[serde(default)]
    pub volume_24h_base: GateioNumber,
    /// Rolling 24-hour turnover in quote currency.
    #[serde(default)]
    pub volume_24h_quote: GateioNumber,
    /// Open interest in contracts.
    #[serde(default)]
    pub total_size: GateioNumber,
}

/// Candlestick from `GET /futures/{settle}/candlesticks`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioCandle {
    /// Candle opening time in seconds.
    pub t: i64,
    /// Traded volume in contracts.
    #[serde(default)]
    pub v: GateioNumber,
    /// Open price.
    #[serde(default)]
    pub o: GateioNumber,
    /// High price.
    #[serde(default)]
    pub h: GateioNumber,
    /// Low price.
    #[serde(default)]
    pub l: GateioNumber,
    /// Close price.
    #[serde(default)]
    pub c: GateioNumber,
    /// Turnover in settle currency.
    #[serde(default)]
    pub sum: GateioNumber,
}

/// Historical funding rate row from `GET /futures/{settle}/funding_rate`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioFundingRate {
    /// Funding application time in seconds.
    pub t: i64,
    /// Applied funding rate.
    #[serde(default)]
    pub r: GateioNumber,
}

/// Futures account from `GET /futures/{settle}/accounts`.
///
/// Classic single-currency margin exposes both cross and isolated figures; the adapter reads
/// both and trades the account as configured on the venue.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct GateioFuturesAccount {
    /// Settle currency of the account.
    #[serde(default)]
    pub currency: String,
    /// Wallet balance, excluding unrealised PnL.
    #[serde(default)]
    pub total: GateioNumber,
    /// Unrealised PnL across positions.
    #[serde(default)]
    pub unrealised_pnl: GateioNumber,
    /// Balance available for isolated orders.
    #[serde(default)]
    pub available: GateioNumber,
    /// Margin locked by isolated positions.
    #[serde(default)]
    pub position_margin: GateioNumber,
    /// Margin locked by isolated open orders.
    #[serde(default)]
    pub order_margin: GateioNumber,
    /// Balance available for cross orders.
    #[serde(default)]
    pub cross_available: GateioNumber,
    /// Cross margin balance.
    #[serde(default)]
    pub cross_margin_balance: GateioNumber,
    /// Margin locked by cross positions.
    #[serde(default)]
    pub cross_initial_margin: GateioNumber,
    /// Cross maintenance margin.
    #[serde(default)]
    pub cross_maintenance_margin: GateioNumber,
    /// Margin locked by cross open orders.
    #[serde(default)]
    pub cross_order_margin: GateioNumber,
    /// Cross unrealised PnL.
    #[serde(default)]
    pub cross_unrealised_pnl: GateioNumber,
    /// Cross maintenance margin ratio.
    #[serde(default)]
    pub cross_mmr: GateioNumber,
    /// Whether the account is in dual (hedge) position mode.
    #[serde(default, alias = "dual_mode")]
    pub in_dual_mode: Option<bool>,
}

/// Futures position from `GET /futures/{settle}/positions`
/// or `GET /futures/{settle}/dual_comp/positions/{contract}`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioPosition {
    /// Native contract name.
    pub contract: String,
    /// Signed position size in contracts; negative means short.
    #[serde(default)]
    pub size: GateioNumber,
    /// Position mode: `single`, `dual_long` or `dual_short`.
    #[serde(default)]
    pub mode: Option<String>,
    /// Isolated leverage; `0` means the position is cross-margined.
    #[serde(default)]
    pub leverage: GateioNumber,
    /// Cross leverage limit, used when `leverage` is `0`.
    #[serde(default)]
    pub cross_leverage_limit: GateioNumber,
    /// Average entry price.
    #[serde(default)]
    pub entry_price: GateioNumber,
    /// Current mark price.
    #[serde(default)]
    pub mark_price: GateioNumber,
    /// Estimated liquidation price.
    #[serde(default)]
    pub liq_price: GateioNumber,
    /// Unrealised PnL.
    #[serde(default)]
    pub unrealised_pnl: GateioNumber,
    /// Realised PnL.
    #[serde(default)]
    pub realised_pnl: GateioNumber,
    /// Position margin.
    #[serde(default)]
    pub margin: GateioNumber,
    /// Position notional value.
    #[serde(default)]
    pub value: GateioNumber,
    /// Last update time in seconds.
    #[serde(default)]
    pub update_time: Option<i64>,
}

impl GateioPosition {
    /// Returns whether the position is cross-margined (`leverage == 0`).
    #[must_use]
    pub fn is_cross_margin(&self) -> bool {
        matches!(self.leverage.as_str(), "" | "0" | "0.0")
    }
}

/// Futures order from `GET /futures/{settle}/orders` and the WS trade API.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioOrder {
    /// Exchange order id.
    #[serde(default)]
    pub id: GateioNumber,
    /// User-supplied order text; client order ids are prefixed with `t-`.
    #[serde(default)]
    pub text: Option<String>,
    /// Native contract name.
    #[serde(default)]
    pub contract: String,
    /// Order status: `open` or `finished`.
    #[serde(default)]
    pub status: Option<String>,
    /// Terminal reason when `status == finished` (`filled`, `cancelled`, `liquidated`, ...).
    #[serde(default)]
    pub finish_as: Option<String>,
    /// Signed order size in contracts; negative means sell.
    #[serde(default)]
    pub size: GateioNumber,
    /// Signed unfilled size in contracts.
    #[serde(default)]
    pub left: GateioNumber,
    /// Limit price; `0` combined with `tif=ioc` denotes a market order.
    #[serde(default)]
    pub price: GateioNumber,
    /// Average fill price.
    #[serde(default)]
    pub fill_price: GateioNumber,
    /// Time in force: `gtc`, `ioc`, `poc`, `fok`.
    #[serde(default)]
    pub tif: Option<String>,
    /// Whether the order only reduces an existing position.
    #[serde(default)]
    pub is_reduce_only: Option<bool>,
    /// Whether the order closes the position.
    #[serde(default)]
    pub is_close: Option<bool>,
    /// Creation time in seconds (fractional).
    #[serde(default)]
    pub create_time: Option<f64>,
    /// Last update time in seconds (fractional).
    #[serde(default)]
    pub update_time: Option<f64>,
    /// Finish time in seconds (fractional).
    #[serde(default)]
    pub finish_time: Option<f64>,
}

/// Private trade from `GET /futures/{settle}/my_trades`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct GateioMyTrade {
    /// Trade id.
    #[serde(default)]
    pub id: GateioNumber,
    /// Related exchange order id.
    #[serde(default)]
    pub order_id: GateioNumber,
    /// Native contract name.
    #[serde(default)]
    pub contract: String,
    /// Signed traded size in contracts; negative means sell.
    #[serde(default)]
    pub size: GateioNumber,
    /// Trade price.
    #[serde(default)]
    pub price: GateioNumber,
    /// Liquidity role: `taker` or `maker`.
    #[serde(default)]
    pub role: Option<String>,
    /// Order text as submitted.
    #[serde(default)]
    pub text: Option<String>,
    /// Fee paid in settle currency.
    #[serde(default)]
    pub fee: GateioNumber,
    /// Trade time in seconds (fractional).
    #[serde(default)]
    pub create_time: Option<f64>,
    /// Trade time in milliseconds (fractional).
    #[serde(default)]
    pub create_time_ms: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::{GateioCandle, GateioFuturesContract, GateioNumber, GateioOrderBook, GateioTrade};

    #[test]
    fn normalizes_number_and_string_encoded_fields() {
        let candle: GateioCandle =
            serde_json::from_str(r#"{"t":1786557600,"v":4390619,"o":"63447.8","c":"63365.6"}"#)
                .unwrap();
        assert_eq!(candle.v, GateioNumber("4390619".to_owned()));
        assert_eq!(candle.o.as_str(), "63447.8");
        assert!(candle.h.is_empty());

        let candle: GateioCandle =
            serde_json::from_str(r#"{"t":1786557600,"v":"4390619","o":"63447.8"}"#).unwrap();
        assert_eq!(candle.v.parse_f64().unwrap(), 4_390_619.0);
    }

    #[test]
    fn parses_futures_contract_precision_fields() {
        let contract: GateioFuturesContract = serde_json::from_str(
            r#"{"name":"BTC_USDT","type":"direct","quanto_multiplier":"0.0001",
                "order_price_round":"0.1","order_size_min":1,"order_size_max":12000000,
                "maker_fee_rate":"-0.0001","taker_fee_rate":"0.00075","leverage_max":"200",
                "in_delisting":false,"status":"trading","enable_decimal":false}"#,
        )
        .unwrap();

        assert_eq!(contract.name, "BTC_USDT");
        assert_eq!(contract.quanto_multiplier.as_str(), "0.0001");
        assert_eq!(contract.order_price_round.as_str(), "0.1");
        assert_eq!(contract.order_size_min.as_str(), "1");
        assert_eq!(contract.order_size_max.as_str(), "12000000");
        assert_eq!(contract.quote_type.as_deref(), Some("direct"));
        assert!(contract.is_tradable());
    }

    #[test]
    fn treats_delisting_contract_as_not_tradable() {
        let contract: GateioFuturesContract =
            serde_json::from_str(r#"{"name":"OLD_USDT","in_delisting":true}"#).unwrap();
        assert!(!contract.is_tradable());

        let contract: GateioFuturesContract =
            serde_json::from_str(r#"{"name":"OLD_USDT","status":"delisting"}"#).unwrap();
        assert!(!contract.is_tradable());
    }

    #[test]
    fn parses_order_book_and_trades() {
        let book: GateioOrderBook = serde_json::from_str(
            r#"{"id":1,"current":1786564153.782,"update":1786564153.776,
                "asks":[{"s":81306,"p":"63338.8"}],"bids":[{"s":4779,"p":"63338.7"}]}"#,
        )
        .unwrap();
        assert_eq!(book.asks[0].size.as_str(), "81306");
        assert_eq!(book.bids[0].price.as_str(), "63338.7");

        let trade: GateioTrade = serde_json::from_str(
            r#"{"id":807827413,"contract":"BTC_USDT","create_time_ms":1786564152.794,
                "size":-1,"price":"63338.7"}"#,
        )
        .unwrap();
        assert_eq!(trade.size.as_str(), "-1");
        assert_eq!(trade.id, 807_827_413);
    }
}
