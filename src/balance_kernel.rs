// Generated from formal/Kernel.lean. Run formal/check.sh to verify.
pub(super) fn project(left: i128, right: i128, net: i128) -> (i128, i128) {
    (left - net, right + net)
}

pub(super) fn gain(left: i128, right: i128, net: i128) -> i128 {
    i128::abs(left) + i128::abs(right) - (i128::abs(left - net) + i128::abs(right + net))
}
