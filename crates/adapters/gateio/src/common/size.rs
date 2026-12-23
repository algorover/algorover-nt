//! Gate.io order size encoding.
//!
//! Gate futures contracts that enable decimal sizes accept fractional contract counts such as
//! `0.5`. Sizes cross the Python boundary as decimal text so no digit is lost on the way.

use rust_decimal::Decimal;
use serde_json::Value;

/// Converts a signed decimal size into the JSON value of an order body.
///
/// A whole size stays a JSON integer, the encoding whole-contract orders have always used. A
/// fractional size becomes a JSON string, which keeps the exact decimal digits.
///
/// # Errors
///
/// Returns an error when `size` is not a decimal number or is zero. A zero size is never a
/// valid order, so it is refused here instead of being sent to the venue.
pub fn size_to_value(size: &str) -> Result<Value, String> {
    let text = size.trim();
    let parsed = Decimal::from_str_exact(text)
        .map_err(|err| format!("invalid Gate.io order size '{size}': {err}"))?;

    if parsed.is_zero() {
        return Err(format!("Gate.io order size must not be zero, got '{size}'"));
    }
    let normalized = parsed.normalize();

    if normalized.scale() == 0
        && let Ok(whole) = i64::try_from(normalized.mantissa())
    {
        return Ok(Value::from(whole));
    }
    Ok(Value::String(normalized.to_string()))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use serde_json::json;

    use super::size_to_value;

    #[rstest]
    #[case("1", json!(1))]
    #[case("-3", json!(-3))]
    #[case("10.0", json!(10))]
    #[case("0.5", json!("0.5"))]
    #[case("-0.5", json!("-0.5"))]
    #[case("1.50", json!("1.5"))]
    #[case("0.1", json!("0.1"))]
    fn test_size_keeps_every_digit(#[case] input: &str, #[case] expected: serde_json::Value) {
        assert_eq!(size_to_value(input).unwrap(), expected);
    }

    #[rstest]
    #[case("0")]
    #[case("0.0")]
    #[case("")]
    #[case("abc")]
    fn test_size_refuses_zero_and_garbage(#[case] input: &str) {
        assert!(size_to_value(input).is_err());
    }
}
