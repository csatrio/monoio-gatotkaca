#!/usr/bin/env bash
# cargo clippy --workspace --all-targets -- -D warnings (with the repo's feature set)
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1
cargo clippy --workspace --all-targets "${GK_FEATURE_ARGS[@]}" "$@" -- -D warnings
