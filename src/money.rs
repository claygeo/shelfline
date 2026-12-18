//! Money is integer cents, parsed from the source's own decimal text.
//!
//! A price never passes through `f64`. `4.35` as a float is
//! `4.349999999999999...`, so `(4.35 * 100.0) as i64` is `434`. Across a
//! catalog that is a steady stream of one-cent errors that look exactly like
//! real price changes.

use thiserror::Error;

pub type Cents = i64;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum MoneyError {
    #[error("not a decimal amount: {0:?}")]
    NotDecimal(String),
    #[error("more than two decimal places: {0:?}")]
    SubCent(String),
    #[error("negative amount: {0:?}")]
    Negative(String),
}

/// Parse a decimal token such as `"12"`, `"12.5"` or `"12.99"` into cents.
///
/// Rejects anything with more than two decimal places instead of rounding it:
/// a sub-cent price means the source changed shape, and guessing hides that.
pub fn parse_cents(token: &str) -> Result<Cents, MoneyError> {
    let t = token.trim();
    if t.starts_with('-') {
        return Err(MoneyError::Negative(token.to_string()));
    }
    let (whole, frac) = match t.split_once('.') {
        Some((w, f)) => (w, f),
        None => (t, ""),
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let has_dot = t.contains('.');
    if !digits(whole) || (has_dot && !digits(frac)) || (!has_dot && !frac.is_empty()) {
        return Err(MoneyError::NotDecimal(token.to_string()));
    }
    if frac.len() > 2 {
        return Err(MoneyError::SubCent(token.to_string()));
    }
    let whole: i64 = whole.parse().map_err(|_| MoneyError::NotDecimal(token.to_string()))?;
    let frac_cents: i64 = match frac.len() {
        0 => 0,
        1 => frac.parse::<i64>().unwrap() * 10,
        _ => frac.parse::<i64>().unwrap(),
    };
    whole
        .checked_mul(100)
        .and_then(|c| c.checked_add(frac_cents))
        .ok_or_else(|| MoneyError::NotDecimal(token.to_string()))
}

/// Parse a JSON value that should be a price. With serde_json's
/// `arbitrary_precision` feature a JSON number keeps its original text, so
/// this reads the token the source actually sent.
pub fn parse_json(v: &serde_json::Value) -> Result<Option<Cents>, MoneyError> {
    match v {
        serde_json::Value::Null => Ok(None),
        serde_json::Value::Number(n) => parse_cents(&n.to_string()).map(Some),
        serde_json::Value::String(s) => parse_cents(s).map(Some),
        other => Err(MoneyError::NotDecimal(other.to_string())),
    }
}

/// Render cents as a decimal token, for the mock retailer and reports.
pub fn format_cents(c: Cents) -> String {
    format!("{}.{:02}", c / 100, c % 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_where_floats_are_not() {
        // The float path everyone writes first, and why it is banned here.
        let naive = |s: &str| (s.parse::<f64>().unwrap() * 100.0) as i64;
        assert_eq!(naive("4.35"), 434, "f64 truncation loses a cent");
        assert_eq!(naive("1.15"), 114);
        assert_eq!(naive("8.70"), 869);

        assert_eq!(parse_cents("4.35"), Ok(435));
        assert_eq!(parse_cents("1.15"), Ok(115));
        assert_eq!(parse_cents("8.70"), Ok(870));
    }

    #[test]
    fn every_two_decimal_price_round_trips() {
        for c in 0..=100_000 {
            assert_eq!(parse_cents(&format_cents(c)), Ok(c));
        }
    }

    #[test]
    fn short_and_whole_forms() {
        assert_eq!(parse_cents("12"), Ok(1200));
        assert_eq!(parse_cents("12.5"), Ok(1250));
        assert_eq!(parse_cents("0.07"), Ok(7));
    }

    #[test]
    fn refuses_to_guess() {
        assert!(matches!(parse_cents("12.999"), Err(MoneyError::SubCent(_))));
        assert!(matches!(parse_cents("-1.00"), Err(MoneyError::Negative(_))));
        assert!(matches!(parse_cents("1e2"), Err(MoneyError::NotDecimal(_))));
        assert!(matches!(parse_cents(""), Err(MoneyError::NotDecimal(_))));
        assert!(matches!(parse_cents(".5"), Err(MoneyError::NotDecimal(_))));
        assert!(matches!(parse_cents("1."), Err(MoneyError::NotDecimal(_))));
    }

    #[test]
    fn json_numbers_keep_their_token() {
        let v: serde_json::Value = serde_json::from_str(r#"{"p": 4.35}"#).unwrap();
        assert_eq!(parse_json(&v["p"]), Ok(Some(435)));
        assert_eq!(parse_json(&serde_json::Value::Null), Ok(None));
    }
}
