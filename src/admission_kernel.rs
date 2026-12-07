// Generated from formal/AdmissionKernel.lean. Run formal/check.sh to verify.
pub(crate) const TOKEN: u128 = 1000000000;

pub(crate) fn refill(burst: u128, rate: u128, elapsed: u128, credit: u128) -> u128 {
    (credit + rate * elapsed).min(burst * TOKEN)
}

pub(crate) fn can_reserve(used: u128, cost: u128, cap: u128) -> bool {
    (used + cost) <= cap
}
