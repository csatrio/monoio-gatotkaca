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
GK_SHIM_NET_MIN="${GK_SHIM_NET_MIN:-tcp_stream:8 tcp_split:1 tcp_into_split:3 udp:29 uds_stream:10 net_send_sync:1 net_shim:5 gk_ktls:4 gk_splice:11 gk_splice_ktls:3 gk_udp_zc:7 gk_zc:22 gk_fixed:11}"
# And its fs tests (tokio's ported ones and tests/fs_shim.rs).
GK_SHIM_FS_MIN="${GK_SHIM_FS_MIN:-fs_file:21 fs_dir:7 fs_link:5 fs_open_options:8 fs_copy:2 fs_canonicalize_dir:1 fs_try_exists:1 fs_remove_dir_all:1 fs_remove_file:1 fs_rename:1 fs_write:1 fs_shim:10}"
# The same for the shim's signal tests (one binary each: signal handlers are process-wide).
GK_SHIM_SIGNAL_MIN="${GK_SHIM_SIGNAL_MIN:-signal_ctrl_c:1 signal_usr1:1 signal_twice:1 signal_drop_recv:1 signal_drop_rt:1 signal_drop_signal:1 signal_multi_rt:1 signal_notify_both:1 signal_realtime:1 signal_shim:5}"
# The same for the time / io-std tests (tokio 1.54.1's ports, paused clock included, and the shim's own).
GK_SHIM_TIME_MIN="${GK_SHIM_TIME_MIN:-time_sleep:24 time_timeout:8 time_interval:14 time_pause:18 time_rt:4 time_panic:4 time_shim:34 io_std_shim:6}"
# The same for the shim's task/runtime tests (SH-RT): "<file>:<tests that run, ignored ones excluded>".
GK_SHIM_RT_MIN="${GK_SHIM_RT_MIN:-rt_smoke:2 rt_blocking_shim:4 rt_local:6 rt_local_shim:6 rt_handle:6 task_abort:8 task_blocking:13 task_id:12 task_join_set:24 task_local:6 task_local_set:18 task_shim:22 task_yield_now:2}"
GK_SHIM_MACROS_MIN="${GK_SHIM_MACROS_MIN:-macros_select:33 macros_join:14 macros_try_join:15 macros_pin:1 macros_test:7 macros_rename_test:3 macros_flavor:8}"
# The engine's test files that only build with a feature (a feature slip must not give "0 passed"):
# "<file>:<tests it has>". time_pause needs test-util (in GK_FEATURES); update when it gains tests.
GK_ENGINE_MIN="${GK_ENGINE_MIN:-time_pause:23}"
# The ported tokio 1.54.1 subset (SH-VALIDATE): io, net, sync, fs, the rt files (part 2: with the paused clock),
# auto traits; files whose tests are all ignored have no entry. Recorded pass counts of the run that added them.
GK_SHIM_SUBSET_MIN="${GK_SHIM_SUBSET_MIN:-async_fd:21 buffered:1 coop_budget:1 duplex_stream:2 fs:2 io_async_read:1 io_buf_reader:13 io_buf_writer:17 io_chain:2 io_copy:6 io_copy_bidirectional:9 io_copy_buf:1 io_fill_buf:1 io_join:2 io_lines:6 io_mem_stream:17 io_panic:10 io_read:2 io_read_buf:2 io_read_exact:2 io_read_int:22 io_read_line:5 io_read_to_end:5 io_read_to_string:5 io_read_until:4 io_repeat:1 io_sink:5 io_split:6 io_take:3 io_util_empty:3 io_write:2 io_write_all:2 io_write_all_buf:4 io_write_buf:2 io_write_int:23 join_handle_panic:1 net_bind_resource:1 net_lookup_host:3 net_panic:2 net_quickack:1 net_unix_pipe:16 no_rt:4 rt_common:133 rt_handle_block_on:32 rt_basic:10 rt_busy_tick:4 rt_common_before_park:4 rt_panic:5 rt_spawn_blocking:1 rt_threaded:21 rt_time_start_paused:1 rt_worker_index:7 sync_barrier:5 sync_broadcast:43 sync_broadcast_weak:10 sync_errors:3 sync_mpsc:107 sync_mpsc_weak:28 sync_mutex:9 sync_mutex_owned:6 sync_notify:19 sync_notify_owned:18 sync_once_cell:12 sync_oneshot:22 sync_panic:14 sync_rwlock:19 sync_semaphore:33 sync_semaphore_owned:11 sync_set_once:14 sync_watch:23 task_panic:6 tcp_accept:7 tcp_accept_ready:8 tcp_connect:8 tcp_echo:1 tcp_into_std:1 tcp_peek:1 tcp_shutdown:3 tcp_socket:13 test_clock:5 uds_cred:2 uds_datagram:13 uds_socket:3 uds_split:1 unix_shutdown:2 unwindsafe:4}"

# Per-test-binary time limit of the shim run, in seconds (0: none): a hung binary must fail fast and by
# name instead of holding the test slot. Generous: slow runs (sccache miss, loaded machine) must pass.
GK_SHIM_TEST_TIMEOUT="${GK_SHIM_TEST_TIMEOUT:-900}"
export GK_SHIM_TEST_TIMEOUT

# `--config target.<host>.runner=["<path>"]` for check/test-timeout.sh: a TOML array, so a path with spaces
# stays one argument (CARGO_TARGET_<TRIPLE>_RUNNER would be split on whitespace). Host triple from rustc.
gk_shim_runner_config() {
  local host p
  host="$(rustc -vV 2>/dev/null | sed -n 's/^host: //p')"
  p="$GK_SCRIPTS_DIR/check/test-timeout.sh"
  p="${p//\\/\\\\}"; p="${p//\"/\\\"}"
  printf 'target.%s.runner=["%s"]' "${host:-x86_64-unknown-linux-gnu}" "$p"
}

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
  cargo test --config "$(gk_shim_runner_config)" -p tokio -p tokio-macros --no-fail-fast \
    --features "$GK_SHIM_TEST_FEATURES" 2>&1 | tee "$log"
  [ "${PIPESTATUS[0]}" = 0 ] || rc=1
  # Binaries killed by the runner: "GK-TEST-TIMEOUT: <binary> timed out after <n> s", named by their
  # "Running <source> (<path>/<binary>)" line. Doctests go through the runner too (one rust_out per doctest).
  local tbin tsrc
  while IFS= read -r tbin; do
    tbin="${tbin#GK-TEST-TIMEOUT: }"; tbin="${tbin%% timed out after *}"
    tsrc="$(awk -v b="/$tbin)" 'index($0, b) && sub(/^.*Running /, "") { sub(/ \(.*$/, ""); print; exit }' "$log")"
    [ -n "$tsrc" ] || { [ "$tbin" = rust_out ] && tsrc="a doctest"; } || tsrc="?"
    gk_fail "tokio shim: $tsrc ($tbin) timed out after $GK_SHIM_TEST_TIMEOUT s"; rc=1
  done < <(grep -ao 'GK-TEST-TIMEOUT: .*' "$log")
  # The libtest summary that follows "Running tests/<file>.rs", before the next binary starts (a killed
  # binary has none: it must not be credited with the next binary's count).
  local n entry file min
  for entry in "vendored_smoke:$GK_SHIM_SMOKE_MIN" $GK_SHIM_NET_MIN $GK_SHIM_FS_MIN $GK_SHIM_SIGNAL_MIN $GK_SHIM_TIME_MIN $GK_SHIM_RT_MIN $GK_SHIM_MACROS_MIN $GK_SHIM_SUBSET_MIN; do
    file="${entry%%:*}" min="${entry##*:}"
    n="$(awk -v f="Running tests/$file.rs" 'index($0, f) {s=1; next} s && /^ *(Running|Doc-tests) / {exit}
           s && /^test result:/ {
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
