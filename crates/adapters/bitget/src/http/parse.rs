//! Parsing helpers for Bitget public HTTP payloads.

use std::{
    num::{ParseFloatError, ParseIntError},
    str::FromStr,
};

use anyhow::Context;
use nautilus_core::nanos::UnixNanos;
use nautilus_model::{
    identifiers::Symbol,
    instruments::{CryptoPerpetual, CurrencyPair, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;

use crate::{
    common::{enums::BitgetProductType, symbol::BitgetSymbol},
    http::models::BitgetInstrument,
};

/// Parses a decimal string into a finite floating-point value.
///
/// # Errors
///
/// Returns an error when `value` is not a valid floating-point number.
pub fn parse_decimal(value: &str) -> Result<f64, ParseFloatError> {
    value.parse()
}

/// Parses a millisecond Unix timestamp represented as a string.
///
/// # Errors
///
/// Returns an error when `value` is not an unsigned integer.
pub fn parse_timestamp_ms(value: &str) -> Result<u64, ParseIntError> {
    value.parse()
}

fn get_currency(code: &str) -> Currency {
    Currency::get_or_create_crypto(code)
}

fn default_margin() -> Decimal {
    Decimal::new(1, 1)
}

fn non_empty(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|value| !value.is_empty())
}

fn increment_from_multiplier_or_precision(
    multiplier: Option<&str>,
    precision: Option<&str>,
    field: &str,
) -> anyhow::Result<(Price, u8)> {
    if let Some(multiplier) = non_empty(multiplier) {
        let price = Price::from_str(multiplier)
            .map_err(|err| anyhow::anyhow!("invalid {field} multiplier '{multiplier}': {err}"))?;
        return Ok((price, price.precision));
    }
    let precision = non_empty(precision)
        .ok_or_else(|| anyhow::anyhow!("missing {field} precision"))?
        .parse::<u8>()
        .with_context(|| format!("invalid {field} precision"))?;
    let raw = if precision == 0 {
        "1".to_owned()
    } else {
        format!("0.{}", "0".repeat(usize::from(precision - 1)) + "1")
    };
    let price = Price::from_str(&raw)
        .map_err(|err| anyhow::anyhow!("invalid derived {field} increment '{raw}': {err}"))?;
    Ok((price, precision))
}

fn quantity_increment_from_multiplier_or_precision(
    multiplier: Option<&str>,
    precision: Option<&str>,
    field: &str,
) -> anyhow::Result<(Quantity, u8)> {
    if let Some(multiplier) = non_empty(multiplier) {
        let qty = Quantity::from_str(multiplier)
            .map_err(|err| anyhow::anyhow!("invalid {field} multiplier '{multiplier}': {err}"))?;
        return Ok((qty, qty.precision));
    }
    let precision = non_empty(precision)
        .ok_or_else(|| anyhow::anyhow!("missing {field} precision"))?
        .parse::<u8>()
        .with_context(|| format!("invalid {field} precision"))?;
    let raw = if precision == 0 {
        "1".to_owned()
    } else {
        format!("0.{}", "0".repeat(usize::from(precision - 1)) + "1")
    };
    let qty = Quantity::from_str(&raw)
        .map_err(|err| anyhow::anyhow!("invalid derived {field} increment '{raw}': {err}"))?;
    Ok((qty, precision))
}

fn parse_optional_quantity(value: Option<&str>, field: &str) -> anyhow::Result<Option<Quantity>> {
    let Some(value) = non_empty(value) else {
        return Ok(None);
    };
    if value == "0" {
        return Ok(None);
    }
    Quantity::from_str(value)
        .map(Some)
        .map_err(|err| anyhow::anyhow!("invalid {field} '{value}': {err}"))
}

/// Parses `maxOrderQty`. A limit larger than `Quantity` can store is omitted.
///
/// Standard precision cannot represent Bitget's SHIB, PEPE, and 1000SATS caps.
/// Any order this runtime can construct is below those caps, and the exchange
/// rejects anything larger, so the instrument is loaded with no max quantity.
fn parse_max_quantity(symbol: &str, value: Option<&str>) -> anyhow::Result<Option<Quantity>> {
    let Some(value) = non_empty(value) else {
        return Ok(None);
    };
    if value == "0" {
        return Ok(None);
    }
    match Quantity::from_str(value) {
        Ok(quantity) => Ok(Some(quantity)),
        Err(err) if quantity_exceeds_range(&err) => {
            log::warn!(
                "Bitget {symbol} maxOrderQty {value} exceeds Quantity range; loading without a max quantity"
            );
            Ok(None)
        }
        Err(err) => Err(anyhow::anyhow!("invalid maxOrderQty '{value}': {err}")),
    }
}

fn quantity_exceeds_range(error: &str) -> bool {
    error.contains("exceeds QuantityRaw range") || error.contains("exceeds QUANTITY_RAW_MAX")
}

fn parse_optional_money(
    value: Option<&str>,
    currency: Currency,
    field: &str,
) -> anyhow::Result<Option<Money>> {
    let Some(value) = non_empty(value) else {
        return Ok(None);
    };
    let amount = value
        .parse::<f64>()
        .with_context(|| format!("invalid {field} '{value}'"))?;
    Ok(Some(Money::new(amount, currency)))
}

fn parse_optional_fee(value: Option<&str>) -> anyhow::Result<Option<Decimal>> {
    let Some(value) = non_empty(value) else {
        return Ok(None);
    };
    Ok(Some(
        Decimal::from_str(value).with_context(|| format!("invalid fee rate '{value}'"))?,
    ))
}

/// Parses a Bitget instrument definition into a Nautilus instrument.
///
/// # Errors
///
/// Returns an error when required precision fields are missing or invalid, or when the product
/// type is unsupported for Basic Mode private trading mapping.
pub fn parse_instrument(
    definition: &BitgetInstrument,
    product_type: BitgetProductType,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<InstrumentAny> {
    anyhow::ensure!(
        !definition.symbol.is_empty(),
        "instrument symbol is empty"
    );
    anyhow::ensure!(
        !definition.base_coin.is_empty() && !definition.quote_coin.is_empty(),
        "instrument '{}' missing base/quote coin",
        definition.symbol
    );

    let bitget_symbol = BitgetSymbol::from_raw(&definition.symbol, product_type);
    let instrument_id = bitget_symbol.to_instrument_id();
    let raw_symbol = Symbol::new(bitget_symbol.raw_symbol());
    let base_currency = get_currency(&definition.base_coin);
    let quote_currency = get_currency(&definition.quote_coin);

    let (price_increment, price_precision) = increment_from_multiplier_or_precision(
        definition.price_multiplier.as_deref(),
        definition.price_precision.as_deref(),
        "price",
    )?;
    let (size_increment, size_precision) = quantity_increment_from_multiplier_or_precision(
        definition.quantity_multiplier.as_deref(),
        definition.quantity_precision.as_deref(),
        "quantity",
    )?;

    let min_quantity =
        parse_optional_quantity(definition.min_order_qty.as_deref(), "minOrderQty")?;
    let max_quantity = parse_max_quantity(&definition.symbol, definition.max_order_qty.as_deref())?;
    let min_notional = parse_optional_money(
        definition.min_order_amount.as_deref(),
        quote_currency,
        "minOrderAmount",
    )?;
    let maker_fee = parse_optional_fee(definition.maker_fee_rate.as_deref())?;
    let taker_fee = parse_optional_fee(definition.taker_fee_rate.as_deref())?;

    match product_type {
        BitgetProductType::Spot | BitgetProductType::Margin => {
            let instrument = CurrencyPair::new(
                instrument_id,
                raw_symbol,
                base_currency,
                quote_currency,
                price_precision,
                size_precision,
                price_increment,
                size_increment,
                None,
                Some(size_increment),
                max_quantity,
                min_quantity,
                None,
                min_notional,
                None,
                None,
                Some(default_margin()),
                Some(default_margin()),
                maker_fee,
                taker_fee,
                None,
                None,
                ts_event,
                ts_init,
            );
            Ok(InstrumentAny::CurrencyPair(instrument))
        }
        BitgetProductType::UsdtFutures
        | BitgetProductType::UsdcFutures
        | BitgetProductType::CoinFutures => {
            let contract_type = definition
                .contract_type
                .as_deref()
                .unwrap_or("perpetual")
                .to_ascii_lowercase();
            anyhow::ensure!(
                contract_type == "perpetual" || contract_type.is_empty(),
                "unsupported Bitget futures type '{contract_type}' for {}",
                definition.symbol
            );
            let settlement = if product_type == BitgetProductType::CoinFutures {
                base_currency
            } else {
                quote_currency
            };
            let instrument = CryptoPerpetual::new(
                instrument_id,
                raw_symbol,
                base_currency,
                quote_currency,
                settlement,
                product_type == BitgetProductType::CoinFutures,
                price_precision,
                size_precision,
                price_increment,
                size_increment,
                None,
                Some(size_increment),
                max_quantity,
                min_quantity,
                None,
                min_notional,
                None,
                None,
                Some(default_margin()),
                Some(default_margin()),
                maker_fee,
                taker_fee,
                None,
                None,
                ts_event,
                ts_init,
            );
            Ok(InstrumentAny::CryptoPerpetual(instrument))
        }
    }
}

/// Parses online instruments for one product category.
///
/// An individual definition that cannot be parsed is skipped. Offline definitions
/// are ignored. The error is returned only when every online definition fails.
///
/// # Errors
///
/// Returns an error when every online instrument definition fails to parse.
pub(crate) fn parse_online_instruments(
    definitions: &[BitgetInstrument],
    product_type: BitgetProductType,
    ts_event: UnixNanos,
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<InstrumentAny>> {
    let mut instruments = Vec::new();
    let mut failures: Vec<(&str, anyhow::Error)> = Vec::new();

    for definition in definitions
        .iter()
        .filter(|definition| definition.status.eq_ignore_ascii_case("online"))
    {
        match parse_instrument(definition, product_type, ts_event, ts_init) {
            Ok(instrument) => instruments.push(instrument),
            Err(error) => failures.push((definition.symbol.as_str(), error)),
        }
    }

    for (symbol, error) in &failures {
        log::warn!("skipping Bitget {product_type} instrument {symbol}: {error}");
    }

    if instruments.is_empty() && !failures.is_empty() {
        let (symbol, error) = &failures[0];
        anyhow::bail!(
            "failed to parse any online {product_type} instruments ({} failed); first error: {symbol}: {error}",
            failures.len()
        );
    }

    Ok(instruments)
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use nautilus_core::nanos::UnixNanos;
    use nautilus_model::{
        instruments::Instrument,
        types::Quantity,
    };

    use super::{parse_decimal, parse_instrument, parse_online_instruments, parse_timestamp_ms};
    use crate::{
        common::enums::BitgetProductType,
        http::models::BitgetInstrument,
    };

    #[test]
    fn parses_decimal_and_millisecond_timestamp() {
        assert_eq!(parse_decimal("63797.4").unwrap(), 63_797.4);
        assert_eq!(
            parse_timestamp_ms("1786521600000").unwrap(),
            1_786_521_600_000,
        );
    }

    #[test]
    fn parses_spot_instrument_from_precision_fields() {
        let definition = BitgetInstrument {
            symbol: "BTCUSDT".to_owned(),
            category: Some("SPOT".to_owned()),
            base_coin: "BTC".to_owned(),
            quote_coin: "USDT".to_owned(),
            status: "online".to_owned(),
            contract_type: None,
            price_precision: Some("2".to_owned()),
            quantity_precision: Some("6".to_owned()),
            quote_precision: Some("8".to_owned()),
            price_multiplier: None,
            quantity_multiplier: None,
            min_order_qty: Some("0.000001".to_owned()),
            max_order_qty: Some("0".to_owned()),
            min_order_amount: Some("1".to_owned()),
            maker_fee_rate: None,
            taker_fee_rate: None,
        };
        let instrument = parse_instrument(
            &definition,
            BitgetProductType::Spot,
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap();
        assert_eq!(instrument.id().to_string(), "BTCUSDT-SPOT.BITGET");
        assert!(instrument.price_increment().as_f64() > 0.0);
        assert!(instrument.size_increment().as_f64() > 0.0);
    }

    #[test]
    fn parses_usdt_futures_instrument_from_multipliers() {
        let definition = BitgetInstrument {
            symbol: "BTCUSDT".to_owned(),
            category: Some("USDT-FUTURES".to_owned()),
            base_coin: "BTC".to_owned(),
            quote_coin: "USDT".to_owned(),
            status: "online".to_owned(),
            contract_type: Some("perpetual".to_owned()),
            price_precision: Some("1".to_owned()),
            quantity_precision: Some("4".to_owned()),
            quote_precision: None,
            price_multiplier: Some("0.1".to_owned()),
            quantity_multiplier: Some("0.0001".to_owned()),
            min_order_qty: Some("0.0001".to_owned()),
            max_order_qty: Some("1200".to_owned()),
            min_order_amount: Some("5".to_owned()),
            maker_fee_rate: Some("0.0002".to_owned()),
            taker_fee_rate: Some("0.0006".to_owned()),
        };
        let instrument = parse_instrument(
            &definition,
            BitgetProductType::UsdtFutures,
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap();
        assert_eq!(instrument.id().to_string(), "BTCUSDT-USDT-FUTURES.BITGET");
        assert!((instrument.price_increment().as_f64() - 0.1).abs() < f64::EPSILON);
    }

    fn usdt_perpetual(symbol: &str, max_order_qty: Option<&str>) -> BitgetInstrument {
        BitgetInstrument {
            symbol: symbol.to_owned(),
            category: Some("USDT-FUTURES".to_owned()),
            base_coin: symbol.trim_end_matches("USDT").to_owned(),
            quote_coin: "USDT".to_owned(),
            status: "online".to_owned(),
            contract_type: Some("perpetual".to_owned()),
            price_precision: Some("1".to_owned()),
            quantity_precision: Some("0".to_owned()),
            quote_precision: None,
            price_multiplier: Some("0.1".to_owned()),
            quantity_multiplier: Some("1".to_owned()),
            min_order_qty: Some("1".to_owned()),
            max_order_qty: max_order_qty.map(str::to_owned),
            min_order_amount: Some("5".to_owned()),
            maker_fee_rate: None,
            taker_fee_rate: None,
        }
    }

    #[test]
    fn oversized_max_order_qty_is_omitted() {
        let max_order_qty = "83000000000";
        let instrument = parse_instrument(
            &usdt_perpetual("SHIBUSDT", Some(max_order_qty)),
            BitgetProductType::UsdtFutures,
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap();

        assert_eq!(instrument.id().to_string(), "SHIBUSDT-USDT-FUTURES.BITGET");
        assert_eq!(
            instrument.max_quantity().is_some(),
            Quantity::from_str(max_order_qty).is_ok(),
        );
    }

    #[test]
    fn one_invalid_instrument_does_not_drop_later_online_instruments() {
        let mut broken = usdt_perpetual("BROKENUSDT", Some("10"));
        broken.base_coin.clear();
        let mut offline = usdt_perpetual("OFFLINEUSDT", Some("1"));
        offline.status = "offline".to_owned();
        let definitions = [
            usdt_perpetual("SHIBUSDT", Some("83000000000")),
            broken,
            usdt_perpetual("PEPEUSDT", Some("100000000000")),
            usdt_perpetual("1000SATSUSDT", Some("20000000000")),
            usdt_perpetual("SOLUSDT", Some("100000")),
            offline,
        ];

        let parsed = parse_online_instruments(
            &definitions,
            BitgetProductType::UsdtFutures,
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap();
        let ids: Vec<_> = parsed
            .iter()
            .map(|instrument| instrument.id().to_string())
            .collect();

        assert_eq!(
            ids,
            vec![
                "SHIBUSDT-USDT-FUTURES.BITGET".to_owned(),
                "PEPEUSDT-USDT-FUTURES.BITGET".to_owned(),
                "1000SATSUSDT-USDT-FUTURES.BITGET".to_owned(),
                "SOLUSDT-USDT-FUTURES.BITGET".to_owned(),
            ],
        );
    }

    #[test]
    fn online_instruments_error_when_every_definition_fails() {
        let mut broken = usdt_perpetual("BROKENUSDT", Some("10"));
        broken.base_coin.clear();
        let error = parse_online_instruments(
            &[broken],
            BitgetProductType::UsdtFutures,
            UnixNanos::default(),
            UnixNanos::default(),
        )
        .unwrap_err();

        assert!(error.to_string().contains("BROKENUSDT"));
    }
}
