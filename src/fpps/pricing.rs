//! Prices one subaccount for one UTC day using
//! [Foundry's Bitcoin FPPS method](https://pool-faq.foundrydigital.com/what-is-foundry-usa-pools-payout-methodology).
//! Inputs are trusted canonical chain observations and accepted work already attributed
//! to the correct day and network conditions. No floating-point arithmetic is used.
use std::collections::BTreeSet;

use anyhow::{Context, Result, ensure};
use bigdecimal::BigDecimal;
use num_bigint::BigUint;
use num_rational::Ratio;
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};

type Rational = Ratio<BigUint>;
const RATE_SCALE: u32 = 100_000; // One unit is 0.001% of the daily PPS base.
const TRIM: usize = 3;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct NetworkBlock {
    pub height: u64,
    pub fees_sats: u64,
    pub subsidy_sats: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkEpoch {
    /// Sum of accepted share difficulties under these network conditions.
    /// Both difficulty fields accept unsigned decimal strings or integer fractions.
    pub accepted_difficulty: String,
    pub network_difficulty: String,
    pub subsidy_sats: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Earnings {
    pub base_sats: u64,
    pub transaction_fee_sats: u64,
    pub pool_fee_sats: u64,
    pub net_sats: u64,
}

#[derive(Debug)]
pub struct DayRate {
    fee_units: BigUint,
}

/// Caller supplies all main-chain blocks whose header timestamps fall in the UTC day,
/// including empty blocks. A height may occur once. Header times need not be monotonic.
pub fn day_rate(blocks: &[NetworkBlock]) -> Result<DayRate> {
    ensure!(
        blocks.len() > 2 * TRIM,
        "FPPS requires at least seven blocks in the UTC day"
    );
    let mut heights = BTreeSet::new();
    ensure!(
        blocks.iter().all(|b| heights.insert(b.height)),
        "duplicate block height"
    );
    let mut sorted: Vec<_> = blocks.iter().collect();
    // Foundry specifies fee ordering only. Height resolves fee ties deterministically,
    // including across a subsidy change.
    sorted.sort_unstable_by_key(|b| (b.fees_sats, b.height));
    let middle = &sorted[TRIM..sorted.len() - TRIM];
    let fees: BigUint = middle.iter().map(|b| BigUint::from(b.fees_sats)).sum();
    let subsidy: BigUint = middle.iter().map(|b| BigUint::from(b.subsidy_sats)).sum();
    ensure!(
        !subsidy.is_zero(),
        "retained blocks have zero total subsidy"
    );
    let fee_units = round_half_up(&Rational::new(fees * RATE_SCALE, subsidy));
    Ok(DayRate { fee_units })
}

impl DayRate {
    /// Full FPPS rate in units of 0.001%. For example, 101000 represents 101%.
    pub fn milli_percent(&self) -> String {
        (&self.fee_units + RATE_SCALE).to_string()
    }

    pub fn earnings(&self, epochs: &[WorkEpoch], pool_fee_bps: u16) -> Result<Earnings> {
        ensure!(pool_fee_bps <= 10_000, "pool fee must be at most 10000 bps");
        let mut base = Rational::zero();
        for epoch in epochs {
            let work = difficulty(&epoch.accepted_difficulty, MAX_AGGREGATE_CHARS)
                .context("invalid accepted difficulty")?;
            let network = difficulty(&epoch.network_difficulty, MAX_DIFFICULTY_CHARS)
                .context("invalid network difficulty")?;
            ensure!(!network.is_zero(), "network difficulty must be positive");
            base += work * BigUint::from(epoch.subsidy_sats) / network;
        }
        let transaction_fees =
            (&base * Rational::new(self.fee_units.clone(), RATE_SCALE.into())).to_integer();
        let base = base.to_integer();
        let gross = &base + &transaction_fees;
        let pool_fee = round_half_up(&Rational::new(
            &gross * BigUint::from(pool_fee_bps),
            10_000u32.into(),
        ));
        Ok(Earnings {
            base_sats: sats(&base)?,
            transaction_fee_sats: sats(&transaction_fees)?,
            pool_fee_sats: sats(&pool_fee)?,
            net_sats: sats(&(gross - pool_fee))?,
        })
    }
}

fn sats(value: &BigUint) -> Result<u64> {
    value.to_u64().context("satoshi amount exceeds u64")
}

// All inputs are unsigned. Exact halves round upwards, including the pool fee.
fn round_half_up(value: &Rational) -> BigUint {
    (value.numer() + (value.denom() / 2u8)) / value.denom()
}

fn integer(s: &str) -> Result<BigUint> {
    ensure!(
        !s.is_empty() && s.bytes().all(|c| c.is_ascii_digit()),
        "expected unsigned digits"
    );
    Ok(s.parse()?)
}

const MAX_DIFFICULTY_CHARS: usize = 256;
// An epoch can contain large integer work and tiny fractional work together, plus
// up to 20 extra integer digits when summing a u64 count of accepted receipts.
const MAX_AGGREGATE_CHARS: usize = MAX_DIFFICULTY_CHARS * 2 + 20;

/// Exact, stable receipt representation. For example, "0001.2500" and "125e-2"
/// yield the same string, whereas invalid, nonpositive and oversized inputs fail.
pub fn canonical_difficulty(s: &str) -> Result<String> {
    let value = decimal(s, MAX_DIFFICULTY_CHARS)?;
    ensure!(value != "0", "accepted difficulty must be positive");
    Ok(value)
}

/// Canonical positive network difficulty for policy replay comparisons. Decimal and
/// rational encodings of the same value reduce to the same integer or "num/den".
pub fn canonical_network_difficulty(s: &str) -> Result<String> {
    let value = difficulty(s, MAX_DIFFICULTY_CHARS)?;
    ensure!(!value.is_zero(), "network difficulty must be positive");
    Ok(value.to_string())
}

fn decimal(s: &str, max_chars: usize) -> Result<String> {
    ensure!(
        !s.is_empty() && s.len() <= max_chars,
        "invalid decimal length"
    );
    let mantissa = if let Some((mantissa, exponent)) = s.split_once(['e', 'E']) {
        let exponent: i32 = exponent.parse().context("invalid decimal exponent")?;
        // Bound power-of-ten expansion before handing the input to BigDecimal.
        ensure!(
            exponent.unsigned_abs() <= max_chars as u32,
            "decimal exponent too large"
        );
        mantissa
    } else {
        s
    };
    ensure!(
        mantissa.bytes().all(|c| c.is_ascii_digit() || c == b'.')
            && mantissa.bytes().any(|c| c.is_ascii_digit()),
        "expected unsigned decimal"
    );
    let normalized = s.parse::<BigDecimal>()?.normalized().to_plain_string();
    ensure!(
        normalized.len() <= max_chars,
        "expanded decimal exceeds {max_chars} characters"
    );
    Ok(normalized)
}

fn difficulty(s: &str, max_chars: usize) -> Result<Rational> {
    if let Some((n, d)) = s.split_once('/') {
        ensure!(
            n.len() <= max_chars && d.len() <= max_chars,
            "difficulty fraction component exceeds {max_chars} digits"
        );
        let denominator = integer(d)?;
        ensure!(!denominator.is_zero(), "difficulty has zero denominator");
        return Ok(Rational::new(integer(n)?, denominator));
    }
    let s = decimal(s, max_chars)?;
    if let Some((whole, fraction)) = s.split_once('.') {
        let scale = BigUint::from(10u8).pow(fraction.len() as u32);
        return Ok(Rational::new(
            integer(whole)? * &scale + integer(fraction)?,
            scale,
        ));
    }
    Ok(Rational::from_integer(integer(&s)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocks(fees: &[u64], subsidy_sats: u64) -> Vec<NetworkBlock> {
        fees.iter()
            .enumerate()
            .map(|(i, fees_sats)| NetworkBlock {
                height: i as u64,
                fees_sats: *fees_sats,
                subsidy_sats,
            })
            .collect()
    }

    fn work(accepted: &str, network: &str, subsidy_sats: u64) -> WorkEpoch {
        WorkEpoch {
            accepted_difficulty: accepted.into(),
            network_difficulty: network.into(),
            subsidy_sats,
        }
    }

    #[test]
    fn canonical_receipt_difficulty_round_trips_without_float() {
        for value in ["0001.2500", "125e-2", "0.001250E+3"] {
            assert_eq!(canonical_difficulty(value).unwrap(), "1.25");
        }
        for bad in [
            "0.000",
            "-1",
            "3/2",
            "1e-500",
            "1e9223372036854775807",
            "NaN",
            "1_0",
        ] {
            assert!(canonical_difficulty(bad).is_err());
        }
    }

    #[test]
    fn equivalent_network_parameters_use_one_policy_key() {
        for value in ["1.25", "05/04", "1250e-3", "100/80"] {
            assert_eq!(canonical_network_difficulty(value).unwrap(), "5/4");
        }
        assert_eq!(canonical_network_difficulty("4/2").unwrap(), "2");
        assert!(canonical_network_difficulty("0/2").is_err());
        let small = format!("0.{}", "7".repeat(252));
        let fraction = canonical_network_difficulty(&small).unwrap();
        assert_eq!(canonical_network_difficulty(&fraction).unwrap(), fraction);
    }

    #[test]
    fn daily_components_use_unrounded_base_and_pool_fee_rounds_to_nearest() {
        // After trimming, fees average 1 sat, subsidy averages 2 sats. The
        // unrounded PPS base is 1.8 + 1.1 + 1.2 = 4.1 sats.
        let rate = day_rate(&blocks(&[0, 0, 0, 0, 1, 1, 2, 9, 10, 11], 2)).unwrap();
        assert_eq!(rate.milli_percent(), "150000");
        let earnings = rate
            .earnings(
                &[
                    work("0.9", "2", 4),
                    work("11/10", "2", 2),
                    work("1.2", "3", 3),
                ],
                2500,
            )
            .unwrap();
        assert_eq!(
            earnings,
            Earnings {
                base_sats: 4,
                transaction_fee_sats: 2,
                pool_fee_sats: 2,
                net_sats: 4
            }
        );
        // 1.75 * 2/3 exceeds one satoshi even though floor(1.75) * 2/3 does not.
        let rate = day_rate(&blocks(&[2; 7], 3)).unwrap();
        let earnings = rate.earnings(&[work("1.75", "1", 1)], 0).unwrap();
        assert_eq!((earnings.base_sats, earnings.transaction_fee_sats), (1, 1));
    }

    #[test]
    fn fee_sort_ties_are_stable_across_input_orders_and_subsidy_changes() {
        let mut data = blocks(&[1; 8], 200);
        data[4].subsidy_sats = 800;
        // The middle two heights have 2 sats of fees and 1000 sats in subsidies.
        assert_eq!(day_rate(&data).unwrap().milli_percent(), "100200");
        data.reverse();
        assert_eq!(day_rate(&data).unwrap().milli_percent(), "100200");
        assert_eq!(
            day_rate(&blocks(&[1; 7], 200_000)).unwrap().milli_percent(),
            "100001"
        );
    }

    #[test]
    fn account_day_rounds_components_independently_only_after_adding_all_work() {
        let rate = day_rate(&blocks(&[1; 7], 2)).unwrap();
        let daily = rate
            .earnings(&[work("0.8", "1", 1), work("0.8", "1", 1)], 0)
            .unwrap();
        // Base = 1.6, fee = 0.8. Flooring combined gives 2; flooring per share gives 0.
        assert_eq!(
            (daily.base_sats, daily.transaction_fee_sats, daily.net_sats),
            (1, 0, 1)
        );
        assert_eq!(daily, rate.earnings(&[work("1.6", "1", 1)], 0).unwrap());
    }

    #[test]
    fn accepted_work_sums_can_exceed_the_length_limit_of_one_receipt() {
        let rate = day_rate(&blocks(&[0; 7], 1)).unwrap();
        let huge = canonical_difficulty("9e255").unwrap();
        let tiny = canonical_difficulty("1e-253").unwrap();
        let total =
            huge.parse::<BigDecimal>().unwrap() * 2u32 + tiny.parse::<BigDecimal>().unwrap();
        let result = rate
            .earnings(&[work(&total.to_plain_string(), &huge, 1)], 0)
            .unwrap();
        assert_eq!(result.net_sats, 2);
    }

    #[test]
    fn handles_large_exact_inputs_and_rejects_undefined_prices() {
        let rate = day_rate(&blocks(&[0; 7], 1)).unwrap();
        let earnings = rate
            .earnings(&[work("9007199254740993", "1", 1)], 0)
            .unwrap();
        assert_eq!(earnings.net_sats, 9_007_199_254_740_993);
        assert_eq!(rate.earnings(&[], 0).unwrap().net_sats, 0);
        assert!(
            rate.earnings(&[work("9999999999999999999999", "1", 1)], 0)
                .is_err()
        );
        for bad in ["2/0", "nan", "-1", "3.1.4", "1/", ""] {
            assert!(rate.earnings(&[work(bad, "1", 1)], 0).is_err());
        }
        assert!(rate.earnings(&[work("1", "0", 1)], 0).is_err());
        assert!(rate.earnings(&[], 10_001).is_err());
        assert!(day_rate(&blocks(&[1; 6], 1)).is_err());
        assert!(day_rate(&blocks(&[1; 7], 0)).is_err());
        let mut duplicate = blocks(&[0; 7], 1);
        duplicate[1].height = duplicate[0].height;
        assert!(day_rate(&duplicate).is_err());
    }
}
