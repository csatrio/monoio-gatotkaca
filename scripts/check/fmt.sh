#!/usr/bin/env bash
# cargo fmt --all -- --check
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1
cargo fmt --all -- --check
