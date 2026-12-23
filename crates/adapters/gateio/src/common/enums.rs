//! Gate.io API enumerations.

use serde::{Deserialize, Serialize};
use strum::{Display, EnumString};

/// Product categories encoded into Nautilus instrument IDs.
///
/// Gate distinguishes perpetual (`/futures`) from delivery (`/delivery`), so
/// perpetuals use the `PERP` suffix (not `FUTURES`).
#[derive(Clone, Copy, Debug, Display, EnumString, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum GateioProductType {
    /// Spot markets (reserved; not hard-accepted in phase 1).
    #[strum(serialize = "SPOT")]
    #[serde(rename = "SPOT")]
    Spot,
    /// USDT-settled perpetual futures (`settle=usdt`).
    #[strum(serialize = "PERP")]
    #[serde(rename = "PERP")]
    Perp,
}

impl GateioProductType {
    /// Returns the Gate futures settle currency for this product, if any.
    #[must_use]
    pub const fn settle(self) -> Option<&'static str> {
        match self {
            Self::Spot => None,
            Self::Perp => Some("usdt"),
        }
    }
}
