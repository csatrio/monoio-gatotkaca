#!/usr/bin/env bash
# Zero-copy proof: required for any change on a socket, TLS, file, body, codec or QUIC data path.
#   scripts/zc-check.sh [--require] [--selftest] [--no-selftest] [--case NAME]
# 1. Self-test of the assertions (real strace of zc/probe.py + fixtures); needs strace + python3.
# 2. Cases (scripts/zc/cases/*.sh), each driven by an env var naming the server command, e.g.
#      ZC_H1_SERVER='target/release/examples/hello --port $ZC_PORT' scripts/zc-check.sh
#    A case without its server is SKIPPED, which is an error with --require (check.sh --zc).
# Assertions (scripts/zc/assert.sh): writev/sendmsg with >= 2 iovecs and no flattened write;
# kTLS (TCP_ULP "tls" + SOL_TLS TX/RX); MSG_ZEROCOPY / io_uring SEND_ZC; `ZC <name>=<n>` copy
# counters against recon/CURRENT-STATE.md section 5. Case runs take /tmp/test.lock.
set -uo pipefail
. "$(dirname "$0")/lib/common.sh"
. "$GK_SCRIPTS_DIR/zc/assert.sh"
. "$GK_SCRIPTS_DIR/zc/run.sh"
. "$GK_SCRIPTS_DIR/zc/selftest.sh"

require=0; selftest=1; only_selftest=0; want_case=""
while [ $# -gt 0 ]; do
  case "$1" in
    --require) require=1; shift ;;
    --selftest) only_selftest=1; shift ;;
    --no-selftest) selftest=0; shift ;;
    --case) want_case="$2"; shift 2 ;;
    -h|--help) sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) gk_fail "unknown argument: $1"; exit 2 ;;
  esac
done

gk_need strace "apt install strace" || exit 1
gk_need python3 "needed for the selftest probe and free-port lookup" || exit 1

rc=0
if [ $selftest = 1 ]; then
  gk_step "zc selftest"
  zc_selftest || rc=1
fi
[ $only_selftest = 1 ] && exit $rc

# shellcheck disable=SC2317,SC2086  # run_cases: called through gk_with_lock; its unquoted $-tests are counters
run_cases() {
  local f name outdir ran=0 skipped=0 failed=0 why
  outdir="$(mktemp -d)"
  for f in "$GK_SCRIPTS_DIR"/zc/cases/*.sh; do
    name="$(basename "$f" .sh)"
    [ -n "$want_case" ] && [ "$want_case" != "$name" ] && continue
    # shellcheck disable=SC1090
    ( . "$f"; why="$(case_available)" || { gk_warn "case $name: SKIP: $why"; exit 77; }
      gk_step "case $name: $(case_describe)"; case_run "$outdir/$name" ) ; local r=$?
    case $r in 0) ran=$((ran + 1)); gk_ok "case $name" ;; 77) skipped=$((skipped + 1)) ;; *) failed=$((failed + 1)); gk_fail "case $name" ;; esac
  done
  gk_info "zc cases: $ran passed, $skipped skipped, $failed failed"
  rm -rf "$outdir"
  [ $failed = 0 ] || return 1
  if [ $require = 1 ] && [ $skipped -gt 0 ]; then gk_fail "--require: $skipped case(s) skipped"; return 1; fi
  if [ $require = 1 ] && [ $ran = 0 ]; then gk_fail "--require: no case ran"; return 1; fi
  return 0
}
gk_step "zc cases"
gk_with_lock "zc-check.sh cases (in $GK_ROOT)" run_cases || rc=1
exit $rc
