//! Bitget API enumerations.

use serde::{Deserialize, Serialize};
use strum::{Display, EnumString};

/// Bitget Unified Trading Account product category.
#[derive(Clone, Copy, Debug, Display, EnumString, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum BitgetProductType {
    /// Spot markets.
    #[strum(serialize = "SPOT")]
    #[serde(rename = "SPOT")]
    Spot,
    /// USDT-margined perpetual futures.
    #[strum(serialize = "USDT-FUTURES")]
    #[serde(rename = "USDT-FUTURES")]
    UsdtFutures,
    /// USDC-margined perpetual futures.
    #[strum(serialize = "USDC-FUTURES")]
    #[serde(rename = "USDC-FUTURES")]
    UsdcFutures,
    /// Margin markets, reserved for Advanced Mode.
    #[strum(serialize = "MARGIN")]
    #[serde(rename = "MARGIN")]
    Margin,
    /// Coin-margined futures, reserved for Advanced Mode.
    #[strum(serialize = "COIN-FUTURES")]
    #[serde(rename = "COIN-FUTURES")]
    CoinFutures,
}

impl BitgetProductType {
    /// Returns the lowercase WebSocket `instType` used by UTA public/private channels.
    #[must_use]
    pub const fn ws_inst_type(self) -> &'static str {
        match self {
            Self::Spot => "spot",
            Self::UsdtFutures => "usdt-futures",
            Self::UsdcFutures => "usdc-futures",
            Self::Margin => "margin",
            Self::CoinFutures => "coin-futures",
        }
    }
}
