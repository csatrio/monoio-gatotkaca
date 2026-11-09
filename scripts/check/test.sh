#!/usr/bin/env bash
# cargo test --workspace, under the machine-wide test lock (/tmp/test.lock), then the `tokio` shim's own
# tests with the shim's features (the workspace run only reaches the shim with the engine's feature list).
# Includes the io_uring and kTLS tests: do not skip them. Extra args go to the workspace `cargo test`.
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1
gk_kernel_requirements || exit 1

# Minimum number of tests tests/vendored_smoke.rs must run: a cfg or feature slip must not turn the
# file into a silent "0 passed".
GK_SHIM_SMOKE_MIN="${GK_SHIM_SMOKE_MIN:-8}"

run_tests() {
  local rc=0 log
  cargo test --workspace --no-fail-fast "${GK_FEATURE_ARGS[@]}" "${GK_TEST_EXTRA[@]}" "$@" || rc=1

  log="$(mktemp)"
  cargo test -p tokio -p tokio-macros --no-fail-fast --features "$GK_SHIM_TEST_FEATURES" 2>&1 | tee "$log"
  [ "${PIPESTATUS[0]}" = 0 ] || rc=1
  # The libtest summary that follows "Running tests/vendored_smoke.rs".
  local n
  n="$(awk '/Running tests\/vendored_smoke\.rs/ {s=1} s && /^test result:/ {
           for (i=1;i<=NF;i++) if ($i ~ /^passed;?$/) { print $(i-1); exit } }' "$log")"
  rm -f "$log"
  if [ -z "$n" ] || [ "$n" -lt "$GK_SHIM_SMOKE_MIN" ]; then
    gk_fail "tokio shim: tests/vendored_smoke.rs ran ${n:-no} tests (expected >= $GK_SHIM_SMOKE_MIN)"; rc=1
  else
    gk_ok "tokio shim: tests/vendored_smoke.rs ran $n tests"
  fi
  return $rc
}

gk_with_lock "cargo test --workspace + tokio shim (in $GK_ROOT)" run_tests "$@"
