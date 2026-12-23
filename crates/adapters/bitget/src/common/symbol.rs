//! Helpers for Bitget symbols with product suffixes.

use std::fmt::Display;

use nautilus_model::identifiers::{InstrumentId, Symbol};
use ustr::Ustr;

use super::{consts::BITGET_VENUE, enums::BitgetProductType};

const PRODUCT_SUFFIXES: &[(&str, BitgetProductType)] = &[
    ("-USDT-FUTURES", BitgetProductType::UsdtFutures),
    ("-USDC-FUTURES", BitgetProductType::UsdcFutures),
    ("-COIN-FUTURES", BitgetProductType::CoinFutures),
    ("-MARGIN", BitgetProductType::Margin),
    ("-SPOT", BitgetProductType::Spot),
];

/// A native Bitget symbol augmented with its product category.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct BitgetSymbol {
    value: Ustr,
    raw_len: usize,
    product_type: BitgetProductType,
}

impl BitgetSymbol {
    /// Creates a suffixed symbol from a native Bitget symbol and product category.
    #[must_use]
    pub fn from_raw(raw_symbol: &str, product_type: BitgetProductType) -> Self {
        let raw_symbol = raw_symbol.to_ascii_uppercase();
        let value = format!("{raw_symbol}-{product_type}");
        Self {
            value: Ustr::from(&value),
            raw_len: raw_symbol.len(),
            product_type,
        }
    }

    /// Parses a Bitget symbol carrying a recognized product suffix.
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
                anyhow::anyhow!("invalid Bitget symbol '{value}': missing product suffix")
            })?;
        let raw_len = value.len() - suffix.len();
        anyhow::ensure!(
            raw_len > 0,
            "invalid Bitget symbol '{value}': empty native symbol"
        );
        Ok(Self {
            value: Ustr::from(&value),
            raw_len,
            product_type: *product_type,
        })
    }

    /// Returns the native Bitget API symbol.
    #[must_use]
    pub fn raw_symbol(&self) -> &str {
        &self.value.as_str()[..self.raw_len]
    }

    /// Returns the encoded product category.
    #[must_use]
    pub const fn product_type(&self) -> BitgetProductType {
        self.product_type
    }

    /// Returns the corresponding Nautilus instrument identifier.
    #[must_use]
    pub fn to_instrument_id(&self) -> InstrumentId {
        InstrumentId::new(Symbol::from_ustr_unchecked(self.value), *BITGET_VENUE)
    }
}

impl Display for BitgetSymbol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.value.as_str())
    }
}

#[cfg(test)]
mod tests {
    use crate::common::enums::BitgetProductType;

    use super::BitgetSymbol;

    #[test]
    fn encodes_and_decodes_usdt_futures_symbol() {
        let symbol = BitgetSymbol::from_raw("BTCUSDT", BitgetProductType::UsdtFutures);

        assert_eq!(symbol.to_string(), "BTCUSDT-USDT-FUTURES");
        assert_eq!(
            symbol.to_instrument_id().to_string(),
            "BTCUSDT-USDT-FUTURES.BITGET",
        );
        assert_eq!(symbol.raw_symbol(), "BTCUSDT");
        assert_eq!(symbol.product_type(), BitgetProductType::UsdtFutures);

        let decoded = BitgetSymbol::new("BTCUSDT-USDT-FUTURES").unwrap();
        assert_eq!(decoded.raw_symbol(), "BTCUSDT");
        assert_eq!(decoded.product_type(), BitgetProductType::UsdtFutures);
    }

    #[test]
    fn encodes_and_decodes_spot_and_usdc_futures_symbols() {
        let spot = BitgetSymbol::from_raw("BTCUSDT", BitgetProductType::Spot);
        assert_eq!(spot.to_instrument_id().to_string(), "BTCUSDT-SPOT.BITGET");
        assert_eq!(
            BitgetSymbol::new("BTCUSDT-SPOT").unwrap().product_type(),
            BitgetProductType::Spot,
        );

        let usdc = BitgetSymbol::from_raw("ETHUSDC", BitgetProductType::UsdcFutures);
        assert_eq!(
            usdc.to_instrument_id().to_string(),
            "ETHUSDC-USDC-FUTURES.BITGET",
        );
        assert_eq!(
            BitgetSymbol::new("ETHUSDC-USDC-FUTURES")
                .unwrap()
                .raw_symbol(),
            "ETHUSDC",
        );
    }
}
