//! Helpers for Gate.io symbols with product suffixes.

use std::fmt::Display;

use nautilus_model::identifiers::{InstrumentId, Symbol};
use ustr::Ustr;

use super::{consts::GATEIO_VENUE, enums::GateioProductType};

const PRODUCT_SUFFIXES: &[(&str, GateioProductType)] = &[
    ("-PERP", GateioProductType::Perp),
    ("-SPOT", GateioProductType::Spot),
];

/// A native Gate.io symbol augmented with its product category.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct GateioSymbol {
    value: Ustr,
    raw_len: usize,
    product_type: GateioProductType,
}

impl GateioSymbol {
    /// Creates a suffixed symbol from a native Gate contract/pair and product category.
    #[must_use]
    pub fn from_raw(raw_symbol: &str, product_type: GateioProductType) -> Self {
        let raw_symbol = raw_symbol.to_ascii_uppercase();
        let value = format!("{raw_symbol}-{product_type}");
        Self {
            value: Ustr::from(&value),
            raw_len: raw_symbol.len(),
            product_type,
        }
    }

    /// Parses a Gate.io symbol carrying a recognized product suffix.
    ///
    /// # Errors
    ///
    /// Returns an error when no supported product suffix is present.
    pub fn new(value: &str) -> anyhow::Result<Self> {
        let value = value.to_ascii_uppercase();
        let (suffix, product_type) = PRODUCT_SUFFIXES
            .iter()
            .find(|(suffix, _)| value.ends_with(suffix))
            .ok_or_else(|| {
                anyhow::anyhow!("invalid Gate.io symbol '{value}': missing product suffix")
            })?;
        let raw_len = value.len() - suffix.len();
        anyhow::ensure!(
            raw_len > 0,
            "invalid Gate.io symbol '{value}': empty native symbol"
        );
        Ok(Self {
            value: Ustr::from(&value),
            raw_len,
            product_type: *product_type,
        })
    }

    /// Returns the native Gate API symbol (e.g. `BTC_USDT`).
    #[must_use]
    pub fn raw_symbol(&self) -> &str {
        &self.value.as_str()[..self.raw_len]
    }

    /// Returns the encoded product category.
    #[must_use]
    pub const fn product_type(&self) -> GateioProductType {
        self.product_type
    }

    /// Returns the corresponding Nautilus instrument identifier.
    #[must_use]
    pub fn to_instrument_id(&self) -> InstrumentId {
        InstrumentId::new(Symbol::from_ustr_unchecked(self.value), *GATEIO_VENUE)
    }
}

impl Display for GateioSymbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.value.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::GateioSymbol;
    use crate::common::enums::GateioProductType;

    #[test]
    fn encodes_and_decodes_usdt_perp_symbol() {
        let symbol = GateioSymbol::from_raw("BTC_USDT", GateioProductType::Perp);

        assert_eq!(symbol.to_string(), "BTC_USDT-PERP");
        assert_eq!(
            symbol.to_instrument_id().to_string(),
            "BTC_USDT-PERP.GATEIO",
        );
        assert_eq!(symbol.raw_symbol(), "BTC_USDT");
        assert_eq!(symbol.product_type(), GateioProductType::Perp);
        assert_eq!(symbol.product_type().settle(), Some("usdt"));

        let decoded = GateioSymbol::new("BTC_USDT-PERP").unwrap();
        assert_eq!(decoded.raw_symbol(), "BTC_USDT");
        assert_eq!(decoded.product_type(), GateioProductType::Perp);
    }

    #[test]
    fn encodes_spot_reserved_suffix() {
        let spot = GateioSymbol::from_raw("BTC_USDT", GateioProductType::Spot);
        assert_eq!(spot.to_instrument_id().to_string(), "BTC_USDT-SPOT.GATEIO");
        assert_eq!(
            GateioSymbol::new("BTC_USDT-SPOT").unwrap().product_type(),
            GateioProductType::Spot,
        );
    }
}
