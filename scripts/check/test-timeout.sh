#!/usr/bin/env bash
# Cargo test runner with a per-binary time limit (scripts/check/test.sh sets it as
# target.<host>.runner for the tokio shim's test run): cargo calls it as `test-timeout.sh <test binary> <args...>`.
# A binary still running after GK_SHIM_TEST_TIMEOUT seconds (default 900) gets SIGTERM, then SIGKILL
# GK_SHIM_TEST_KILL_AFTER seconds later (default 30); the wrapper then prints one marker line to stderr
#   GK-TEST-TIMEOUT: <binary name> timed out after <limit> s
# and exits 124. Any other exit status of the binary is passed through unchanged. GK_SHIM_TEST_TIMEOUT=0: no limit.
set -uo pipefail

if [ $# -lt 1 ]; then
  printf 'usage: %s <test binary> [args...]\n' "$0" >&2; exit 2
fi
limit="${GK_SHIM_TEST_TIMEOUT:-900}"
kill_after="${GK_SHIM_TEST_KILL_AFTER:-30}"
for v in "$limit" "$kill_after"; do
  case "$v" in
    ''|*[!0-9]*) printf 'test-timeout.sh: GK_SHIM_TEST_TIMEOUT / GK_SHIM_TEST_KILL_AFTER must be whole seconds, got "%s"\n' "$v" >&2; exit 2;;
  esac
done
limit=$((10#$limit)) kill_after=$((10#$kill_after))   # "09" is not octal

bin="$1"; shift
[ "$limit" -gt 0 ] || exec "$bin" "$@"   # GK_SHIM_TEST_TIMEOUT=0: no limit
start="$(date +%s)"
rc=0
timeout --kill-after="$kill_after" "$limit" "$bin" "$@" || rc=$?
# 124: timed out, SIGTERM was enough; 137 (128+KILL): timed out and needed SIGKILL. The binary itself
# can also end with these (exit(124), OOM kill): only a run that lasted the whole limit is a timeout.
if { [ "$rc" = 124 ] || [ "$rc" = 137 ]; } && [ $(( $(date +%s) - start )) -ge "$limit" ]; then
  # leading newline: libtest may have left "test <name> ... " unterminated on the shared stdout/stderr
  printf '\nGK-TEST-TIMEOUT: %s timed out after %s s\n' "$(basename -- "$bin")" "$limit" >&2
  exit 124
fi
exit "$rc"
