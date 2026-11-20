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
# The same for the shim's net tests: "<file>:<tests it has>" (update when a file gains tests).
GK_SHIM_NET_MIN="${GK_SHIM_NET_MIN:-tcp_stream:8 tcp_split:1 tcp_into_split:3 udp:29 uds_stream:10 net_send_sync:1 net_shim:3 gk_ktls:3}"
# And its fs tests (tokio's ported ones and tests/fs_shim.rs).
GK_SHIM_FS_MIN="${GK_SHIM_FS_MIN:-fs_file:18 fs_dir:7 fs_link:5 fs_open_options:8 fs_copy:2 fs_canonicalize_dir:1 fs_try_exists:1 fs_remove_dir_all:1 fs_remove_file:1 fs_rename:1 fs_write:1 fs_shim:10}"
# The same for the shim's signal tests (one binary each: signal handlers are process-wide).
GK_SHIM_SIGNAL_MIN="${GK_SHIM_SIGNAL_MIN:-signal_ctrl_c:1 signal_usr1:1 signal_twice:1 signal_drop_recv:1 signal_drop_rt:1 signal_drop_signal:1 signal_multi_rt:1 signal_notify_both:1 signal_realtime:1 signal_shim:5}"
# The same for the time / io-std tests (tokio 1.54.1's ports, paused clock included, and the shim's own).
GK_SHIM_TIME_MIN="${GK_SHIM_TIME_MIN:-time_sleep:24 time_timeout:8 time_interval:14 time_pause:18 time_rt:4 time_panic:4 time_shim:32 io_std_shim:6}"
# The same for the shim's task/runtime tests (SH-RT): "<file>:<tests that run, ignored ones excluded>".
GK_SHIM_RT_MIN="${GK_SHIM_RT_MIN:-rt_smoke:2 rt_blocking_shim:4 rt_local:6 rt_local_shim:6 rt_handle:6 task_abort:8 task_blocking:13 task_id:12 task_join_set:24 task_local:6 task_local_set:18 task_shim:22 task_yield_now:2}"
GK_SHIM_MACROS_MIN="${GK_SHIM_MACROS_MIN:-macros_select:33 macros_join:14 macros_try_join:15 macros_pin:1 macros_test:7 macros_rename_test:3 macros_flavor:8}"
# The engine's test files that only build with a feature (a feature slip must not give "0 passed"):
# "<file>:<tests it has>". time_pause needs test-util (in GK_FEATURES); update when it gains tests.
GK_ENGINE_MIN="${GK_ENGINE_MIN:-time_pause:23}"

run_tests() {
  local rc=0 log
  log="$(mktemp)"
  cargo test --workspace --no-fail-fast "${GK_FEATURE_ARGS[@]}" "${GK_TEST_EXTRA[@]}" "$@" 2>&1 | tee "$log"
  [ "${PIPESTATUS[0]}" = 0 ] || rc=1
  local n entry file min
  for entry in $GK_ENGINE_MIN; do
    file="${entry%%:*}" min="${entry##*:}"
    n="$(awk -v f="Running tests/$file.rs" 'index($0, f) {s=1} s && /^test result:/ {
             for (i=1;i<=NF;i++) if ($i ~ /^passed;?$/) { print $(i-1); exit } }' "$log")"
    if [ -z "$n" ] || [ "$n" -lt "$min" ]; then
      gk_fail "engine: tests/$file.rs ran ${n:-no} tests (expected >= $min)"; rc=1
    else
      gk_ok "engine: tests/$file.rs ran $n tests"
    fi
  done
  : > "$log"
  cargo test -p tokio -p tokio-macros --no-fail-fast --features "$GK_SHIM_TEST_FEATURES" 2>&1 | tee "$log"
  [ "${PIPESTATUS[0]}" = 0 ] || rc=1
  # The libtest summary that follows "Running tests/<file>.rs".
  for entry in "vendored_smoke:$GK_SHIM_SMOKE_MIN" $GK_SHIM_NET_MIN $GK_SHIM_FS_MIN $GK_SHIM_SIGNAL_MIN $GK_SHIM_TIME_MIN $GK_SHIM_RT_MIN $GK_SHIM_MACROS_MIN; do
    file="${entry%%:*}" min="${entry##*:}"
    n="$(awk -v f="Running tests/$file.rs" 'index($0, f) {s=1} s && /^test result:/ {
             for (i=1;i<=NF;i++) if ($i ~ /^passed;?$/) { print $(i-1); exit } }' "$log")"
    if [ -z "$n" ] || [ "$n" -lt "$min" ]; then
      gk_fail "tokio shim: tests/$file.rs ran ${n:-no} tests (expected >= $min)"; rc=1
    else
      gk_ok "tokio shim: tests/$file.rs ran $n tests"
    fi
  done
  rm -f "$log"
  return $rc
}

gk_with_lock "cargo test --workspace + tokio shim (in $GK_ROOT)" run_tests "$@"
