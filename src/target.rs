//! Strict capacity uses integer H/s. The telemetry and planner expose an EWMA
//! in floating point. Preserve the decimal spelling of older TOML targets.
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Deserializer, de::Error};
use std::ops::Range;

#[derive(Clone, Debug)]
pub struct Target {
    whole: u128,
    float_span: Option<Range<usize>>,
}
impl Target {
    pub fn whole(&self) -> u128 {
        self.whole
    }
    pub(crate) fn resolve(&mut self, source: &str) -> Result<()> {
        if let Some(span) = self.float_span.take() {
            self.whole = decimal(source.get(span).context("invalid target span")?)?;
        }
        Ok(())
    }
}
const MAX: u128 = 10u128.pow(30);

fn decimal(input: &str) -> Result<u128> {
    let literal = input.trim_start_matches('+').replace('_', "");
    let (mantissa, exponent) = match literal.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().context("target exponent out of range")?),
        None => (literal.as_str(), 0),
    };
    let (integral, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{integral}{fraction}");
    ensure!(
        !digits.is_empty() && digits.bytes().all(|c| c.is_ascii_digit()),
        "invalid decimal target_hps"
    );
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Ok(0);
    }
    let point =
        integral.len() as i64 + i64::from(exponent) - (digits.len() - significant.len()) as i64;
    if point <= 0 {
        return Ok(0);
    }
    ensure!(point <= 31, "target_hps exceeds 1e30");
    let end = (point as usize).min(significant.len());
    let whole = significant[..end].parse::<u128>()? * 10u128.pow(point as u32 - end as u32);
    ensure!(whole <= MAX, "target_hps exceeds 1e30");
    Ok(whole)
}
impl<'de> Deserialize<'de> for Target {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Number {
            Integer(u64),
            Decimal(String),
            Float(f64),
        }
        let raw = toml::Spanned::<Number>::deserialize(d)?;
        let span = raw.span();
        let value = (|| -> Result<Self> {
            let (whole, float_span) = match raw.into_inner() {
                Number::Integer(n) => (u128::from(n), None),
                Number::Decimal(s) => (decimal(&s)?, None),
                Number::Float(f) if (0.0..=1e30).contains(&f) => {
                    // A generic serde caller may not have the TOML source.
                    // Until resolved, use the lower bracket of the possible
                    // decimal inputs, including just below an integral float.
                    (f.next_down().max(0.0) as u128, Some(span))
                }
                _ => bail!("target_hps must be in 0..=1e30"),
            };
            Ok(Self { whole, float_span })
        })();
        value.map_err(D::Error::custom)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn legacy_decimal_never_rounds_a_contract_up() {
        for (text, expected) in [
            ("9007199254740995.0", 9007199254740995),
            ("9.007199254740995e15", 9007199254740995),
            ("0.99999", 0),
            ("1.0e18", 10u128.pow(18)),
            ("1_000.99", 1000),
            ("0.001e5", 100),
        ] {
            #[derive(Deserialize)]
            struct Settings {
                target: Target,
            }
            let source = format!("target = {text}");
            let mut s: Settings = toml::from_str(&source).unwrap();
            assert!(s.target.whole() <= expected);
            s.target.resolve(&source).unwrap();
            assert_eq!(s.target.whole(), expected);
        }
    }
}
