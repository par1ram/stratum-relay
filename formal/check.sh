#!/bin/sh
set -eu
cd "$(dirname "$0")"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export LEAN_PATH="$tmp"
lean -DwarningAsError=true -o "$tmp/Kernel.olean" Kernel.lean
lean -DwarningAsError=true RelayProofs.lean
lean -DwarningAsError=true -o "$tmp/AdmissionKernel.olean" AdmissionKernel.lean
lean -DwarningAsError=true AdmissionProofs.lean
lean --run AdmissionKernel.lean > "$tmp/admission_kernel.rs"
diff -u ../src/admission_kernel.rs "$tmp/admission_kernel.rs"
lean --run Kernel.lean > "$tmp/balance_kernel.rs"
diff -u ../src/balance_kernel.rs "$tmp/balance_kernel.rs"
lean -DwarningAsError=true PayoutProofs.lean
