#!/usr/bin/env bash
# Linux x86_64 tools for the hosted CI runner. Verify every release before extraction.
set -euo pipefail

ci_tmp=$(mktemp -d "${RUNNER_TEMP:-${TMPDIR:-/tmp}}/stratum-ci.XXXXXXXX")
trap 'rm -rf -- "$ci_tmp"' EXIT

download() {
    local url=$1 checksum=$2
    curl --fail --location --silent --show-error --retry 3 --connect-timeout 15 \
        --proto '=https' --proto-redir '=https' --output "$ci_tmp/archive" "$url"
    printf '%s  %s\n' "$checksum" "$ci_tmp/archive" | sha256sum --check --status
}

case "${1:-}" in
    regtest)
        download 'https://bitcoincore.org/bin/bitcoin-core-30.2/bitcoin-30.2-x86_64-linux-gnu.tar.gz' \
            6aa7bb4feb699c4c6262dd23e4004191f6df7f373b5d5978b5bcdd4bb72f75d8
        tar -xzf "$ci_tmp/archive" -C "$ci_tmp" bitcoin-30.2/bin/{bitcoind,bitcoin-cli}
        python3 scripts/test_payouts_regtest.py --core-bin "$ci_tmp/bitcoin-30.2/bin"
        ;;
    proofs)
        test "$(cat formal/lean-toolchain)" = 'leanprover/lean4:v4.35.0'
        download 'https://github.com/leanprover/lean4/releases/download/v4.35.0/lean-4.35.0-linux.tar.zst' \
            7289597a44543246c9227b8cae501767e095ce17f6d448b95fc4a8dc97268f6d
        tar --zstd -xf "$ci_tmp/archive" -C "$ci_tmp"
        PATH="$ci_tmp/lean-4.35.0-linux/bin:$PATH" sh formal/check.sh
        ;;
    alerts)
        download 'https://github.com/prometheus/prometheus/releases/download/v3.16.0/prometheus-3.16.0.linux-amd64.tar.gz' \
            68727009472a2c02e1ff7f062fd5b3e637285bffc8fc2d340c76fb449d6e0f34
        tar -xzf "$ci_tmp/archive" -C "$ci_tmp" prometheus-3.16.0.linux-amd64/promtool
        promtool="$ci_tmp/prometheus-3.16.0.linux-amd64/promtool"
        "$promtool" check rules monitoring/stratum.rules.yml
        "$promtool" test rules monitoring/stratum.rules.test.yml
        ;;
    security)
        download 'https://github.com/gitleaks/gitleaks/releases/download/v8.30.1/gitleaks_8.30.1_linux_x64.tar.gz' \
            551f6fc83ea457d62a0d98237cbad105af8d557003051f41f3e7ca7b3f2470eb
        tar -xzf "$ci_tmp/archive" -C "$ci_tmp" gitleaks
        "$ci_tmp/gitleaks" git --redact=100 --no-banner --log-opts=--all .
        download 'https://github.com/rustsec/rustsec/releases/download/cargo-audit/v0.23.0/cargo-audit-x86_64-unknown-linux-musl-v0.23.0.tgz' \
            4f01c74ed84b2dffd0b1d37012a62cdf2a92c96e25bdf8eec7fcc0d4d3eb7811
        audit='cargo-audit-x86_64-unknown-linux-musl-v0.23.0/cargo-audit'
        tar -xzf "$ci_tmp/archive" -C "$ci_tmp" "$audit"
        "$ci_tmp/$audit" audit --file Cargo.lock
        ;;
    *)
        echo 'Usage: ci-tools.sh {regtest|proofs|alerts|security}' >&2
        exit 2
        ;;
esac
