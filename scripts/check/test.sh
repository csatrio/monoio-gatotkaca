#!/usr/bin/env bash
# cargo test --workspace, under the machine-wide test lock (/tmp/test.lock).
# Includes the io_uring and kTLS tests: do not skip them. Extra args go to `cargo test`.
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1
gk_kernel_requirements || exit 1
gk_with_lock "cargo test --workspace (in $GK_ROOT)" \
  cargo test --workspace --no-fail-fast "${GK_FEATURE_ARGS[@]}" "${GK_TEST_EXTRA[@]}" "$@"
