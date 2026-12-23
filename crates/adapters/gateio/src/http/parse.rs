//! Parsing helpers that turn Gate.io APIv4 payloads into Nautilus domain objects.
//!
//! Gate futures quantities are **contract counts**, and each contract is worth
//! `quanto_multiplier` units of the base currency. The adapter therefore keeps Nautilus
//! quantities in contracts and carries `quanto_multiplier` as the instrument multiplier,
//! matching the native API and the ACTS controller.

use std::{num::ParseFloatError, str::FromStr};

use nautilus_core::nanos::UnixNanos;
use nautilus_model::{
    identifiers::Symbol,
    instruments::{CryptoPerpetual, InstrumentAny},
    types::{Currency, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::FromPrimitive};

use crate::{
    common::{enums::GateioProductType, symbol::GateioSymbol},
    http::models::{GateioFuturesContract, GateioNumber},
};

/// Parses a decimal string into a finite floating-point value.
///
/// # Errors
///
/// Returns an error when `value` is not a valid floating-point number.
pub fn parse_decimal(value: &str) -> Result<f64, ParseFloatError> {
    value.parse()
}

/// Converts fractional Unix seconds (Gate's timestamp encoding) to Unix nanoseconds.
///
/// Gate publishes at most millisecond resolution, and `f64` cannot hold nanosecond precision
/// for current epochs, so the value is rounded to the nearest millisecond.
///
/// # Errors
///
/// Returns an error when `seconds` is negative or not finite.
pub fn unix_nanos_from_secs_f64(seconds: f64) -> anyhow::Result<UnixNanos> {
    anyhow::ensure!(
        seconds.is_finite() && seconds >= 0.0,
        "invalid Gate.io timestamp '{seconds}'"
    );
    let millis = (seconds * 1_000.0).round();
    anyhow::ensure!(
        millis <= u64::MAX as f64 / 1_000_000.0,
        "Gate.io timestamp overflow: {seconds}"
    );
    Ok(UnixNanos::from(millis as u64 * 1_000_000))
}

/// Converts whole Unix seconds to Unix nanoseconds.
///
/// # Errors
///
/// Returns an error when `seconds` is negative or would overflow.
pub fn unix_nanos_from_secs(seconds: i64) -> anyhow::Result<UnixNanos> {
    let seconds = u64::try_from(seconds)
        .map_err(|_| anyhow::anyhow!("invalid Gate.io timestamp '{seconds}'"))?;
    Ok(UnixNanos::from(
        seconds
            .checked_mul(1_000_000_000)
            .ok_or_else(|| anyhow::anyhow!("Gate.io timestamp overflow: {seconds}"))?,
    ))
}

/// Returns the number of decimal places in a decimal string.
#[must_use]
pub fn decimal_places(value: &str) -> u8 {
    match value.split_once('.') {
        Some((_, fraction)) => {
            let trimmed = fraction.trim_end_matches('0');
            u8::try_from(trimmed.len()).unwrap_or(u8::MAX)
        }
        None => 0,
    }
}

fn increment_for_precision(precision: u8) -> String {
    if precision == 0 {
        "1".to_owned()
    } else {
        format!("0.{}1", "0".repeat(usize::from(precision - 1)))
    }
}

fn require_number(value: &GateioNumber, field: &str, contract: &str) -> anyhow::Result<String> {
    let raw = value.as_str().trim();
    anyhow::ensure!(!raw.is_empty(), "contract '{contract}' missing {field}");
    Ok(raw.to_owned())
}

fn optional_quantity(value: &GateioNumber, precision: u8) -> Option<Quantity> {
    let raw = value.as_str().trim();
    if raw.is_empty() {
        return None;
    }
    let parsed = Decimal::from_str(raw).ok()?;
    if parsed <= Decimal::ZERO {
        return None;
    }
    Quantity::from_decimal_dp(parsed, precision).ok()
}

fn optional_decimal(value: &GateioNumber) -> Option<Decimal> {
    let raw = value.as_str().trim();
    if raw.is_empty() {
        return None;
    }
    Decimal::from_str(raw).ok()
}

fn margin_init_from_leverage(leverage_max: &GateioNumber) -> Option<Decimal> {
    let leverage = optional_decimal(leverage_max)?;
    if leverage <= Decimal::ZERO {
        return None;
    }
    Decimal::from_f64(1.0).map(|one| one / leverage)
}

/// Splits a Gate futures contract name such as `BTC_USDT` into base and quote codes.
///
/// # Errors
///
/// Returns an error when the name does not carry a single `_` separator.
pub fn split_contract_name(name: &str) -> anyhow::Result<(&str, &str)> {
    let (base, quote) = name
        .split_once('_')
        .ok_or_else(|| anyhow::anyhow!("invalid Gate.io contract name '{name}'"))?;
    anyhow::ensure!(
        !base.is_empty() && !quote.is_empty() && !quote.contains('_'),
        "invalid Gate.io contract name '{name}'"
    );
    Ok((base, quote))
}

/// Parses a Gate.io USDT-settled futures contract into a Nautilus `CryptoPerpetual`.
///
/// # Errors
///
/// Returns an error for coin-margined (`inverse`) contracts, contracts not settled in the
/// requested currency, or when required precision fields are missing or invalid.
pub fn parse_futures_contract(
    contract: &GateioFuturesContract,
    settle: &str,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<InstrumentAny> {
    let name = contract.name.trim();
    anyhow::ensure!(!name.is_empty(), "Gate.io contract name is empty");

    if let Some(quote_type) = contract.quote_type.as_deref()
        && quote_type.eq_ignore_ascii_case("inverse")
    {
        anyhow::bail!("unsupported inverse Gate.io contract '{name}'");
    }

    let (base_code, quote_code) = split_contract_name(name)?;
    anyhow::ensure!(
        quote_code.eq_ignore_ascii_case(settle),
        "contract '{name}' is not settled in '{settle}'"
    );

    let gateio_symbol = GateioSymbol::from_raw(name, GateioProductType::Perp);
    let instrument_id = gateio_symbol.to_instrument_id();
    let raw_symbol = Symbol::new(gateio_symbol.raw_symbol());
    let base_currency = Currency::get_or_create_crypto(base_code.to_ascii_uppercase());
    let quote_currency = Currency::get_or_create_crypto(quote_code.to_ascii_uppercase());

    let price_round = require_number(&contract.order_price_round, "order_price_round", name)?;
    let price_precision = decimal_places(&price_round);
    let price_increment = Price::from_str(&price_round)
        .map_err(|err| anyhow::anyhow!("contract '{name}' invalid order_price_round: {err}"))?;
    anyhow::ensure!(
        price_increment.as_f64() > 0.0,
        "contract '{name}' has non-positive order_price_round '{price_round}'"
    );

    let size_min = require_number(&contract.order_size_min, "order_size_min", name)?;
    let size_precision = decimal_places(&size_min);
    let size_increment = Quantity::from_str(&increment_for_precision(size_precision))
        .map_err(|err| anyhow::anyhow!("contract '{name}' invalid size increment: {err}"))?;

    let multiplier_raw = require_number(&contract.quanto_multiplier, "quanto_multiplier", name)?;
    let multiplier = Quantity::from_str(&multiplier_raw)
        .map_err(|err| anyhow::anyhow!("contract '{name}' invalid quanto_multiplier: {err}"))?;
    anyhow::ensure!(
        multiplier.as_f64() > 0.0,
        "contract '{name}' has non-positive quanto_multiplier '{multiplier_raw}'"
    );

    let min_quantity = optional_quantity(&contract.order_size_min, size_precision);
    let max_quantity = optional_quantity(&contract.order_size_max, size_precision);

    let instrument = CryptoPerpetual::new(
        instrument_id,
        raw_symbol,
        base_currency,
        quote_currency,
        quote_currency, // Linear USDT perpetual settles in the quote currency
        false,
        price_precision,
        size_precision,
        price_increment,
        size_increment,
        Some(multiplier),
        Some(size_increment),
        max_quantity,
        min_quantity,
        None,
        None,
        None,
        None,
        margin_init_from_leverage(&contract.leverage_max),
        optional_decimal(&contract.maintenance_rate),
        optional_decimal(&contract.maker_fee_rate),
        optional_decimal(&contract.taker_fee_rate),
        None,
        None,
        ts_event,
        ts_init,
    );

    Ok(InstrumentAny::CryptoPerpetual(instrument))
}

#[cfg(test)]
mod tests {
    use nautilus_core::nanos::UnixNanos;
    use nautilus_model::instruments::Instrument;

    use super::{
        decimal_places, parse_decimal, parse_futures_contract, split_contract_name,
        unix_nanos_from_secs, unix_nanos_from_secs_f64,
    };
    use crate::http::models::GateioFuturesContract;

    fn btc_usdt_contract() -> GateioFuturesContract {
        serde_json::from_str(
            r#"{"name":"BTC_USDT","type":"direct","quanto_multiplier":"0.0001",
                "order_price_round":"0.1","mark_price_round":"0.01","order_size_min":1,
                "order_size_max":12000000,"leverage_min":"1","leverage_max":"200",
                "maintenance_rate":"0.003","maker_fee_rate":"-0.0001",
                "taker_fee_rate":"0.00075","in_delisting":false,"status":"trading"}"#,
        )
        .unwrap()
    }

    #[test]
    fn counts_decimal_places_ignoring_trailing_zeros() {
        assert_eq!(decimal_places("1"), 0);
        assert_eq!(decimal_places("0.1"), 1);
        assert_eq!(decimal_places("0.0001"), 4);
        assert_eq!(decimal_places("1.100"), 1);
        assert_eq!(decimal_places("12000000"), 0);
    }

    #[test]
    fn converts_gate_second_timestamps() {
        assert_eq!(unix_nanos_from_secs(1_786_557_600).unwrap().as_u64(), 1_786_557_600_000_000_000);
        assert_eq!(
            unix_nanos_from_secs_f64(1_786_564_152.794).unwrap().as_u64(),
            1_786_564_152_794_000_000,
        );
        assert!(unix_nanos_from_secs(-1).is_err());
        assert!(unix_nanos_from_secs_f64(f64::NAN).is_err());
        assert_eq!(parse_decimal("63338.7").unwrap(), 63_338.7);
    }

    #[test]
    fn splits_contract_names() {
        assert_eq!(split_contract_name("BTC_USDT").unwrap(), ("BTC", "USDT"));
        assert!(split_contract_name("BTCUSDT").is_err());
        assert!(split_contract_name("BTC_USDT_QUARTERLY").is_err());
    }

    #[test]
    fn parses_usdt_perpetual_with_contract_sized_quantities() {
        let instrument = parse_futures_contract(
            &btc_usdt_contract(),
            "usdt",
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap();

        assert_eq!(instrument.id().to_string(), "BTC_USDT-PERP.GATEIO");
        assert_eq!(instrument.raw_symbol().to_string(), "BTC_USDT");
        assert_eq!(instrument.price_precision(), 1);
        assert_eq!(instrument.size_precision(), 0);
        assert!((instrument.price_increment().as_f64() - 0.1).abs() < 1e-9);
        assert!((instrument.size_increment().as_f64() - 1.0).abs() < 1e-9);
        assert!((instrument.multiplier().as_f64() - 0.0001).abs() < 1e-12);
        assert_eq!(instrument.min_quantity().unwrap().as_f64(), 1.0);
        assert_eq!(instrument.max_quantity().unwrap().as_f64(), 12_000_000.0);
        assert_eq!(instrument.quote_currency().code.as_str(), "USDT");
        assert_eq!(instrument.settlement_currency().code.as_str(), "USDT");
        assert!(!instrument.is_inverse());
    }

    #[test]
    fn rejects_inverse_and_foreign_settle_contracts() {
        let mut contract = btc_usdt_contract();
        contract.quote_type = Some("inverse".to_owned());
        assert!(
            parse_futures_contract(
                &contract,
                "usdt",
                UnixNanos::default(),
                UnixNanos::default()
            )
            .is_err()
        );

        let contract = btc_usdt_contract();
        assert!(
            parse_futures_contract(&contract, "btc", UnixNanos::default(), UnixNanos::default())
                .is_err()
        );
    }

    #[test]
    fn rejects_contract_missing_precision_fields() {
        let contract: GateioFuturesContract =
            serde_json::from_str(r#"{"name":"BTC_USDT"}"#).unwrap();
        let error = parse_futures_contract(
            &contract,
            "usdt",
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("order_price_round"), "{error}");
    }
}
