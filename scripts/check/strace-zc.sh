#!/usr/bin/env bash
# Zero-copy proof of the `tokio` shim, run before every shim tag (recon fork/02 §6 `strace-zc`).
#   scripts/check/strace-zc.sh [--list]
# Runs the zc cases (scripts/zc/cases) against tokio-shim-tests' `shim_zc_server` (hyper-util on the
# shim's `#[tokio::main]` runtime, the way salvo uses it), each with --require:
#   h1-writev   HTTP/1 64 KiB body = writev [head, body], no flattened write;
#   h2c-writev  h2c 64 KiB body = writev [frame head, payload] per DATA frame, no flattened write;
#   https-ktls  `--tls`: TCP_ULP tls + SOL_TLS TX/RX (tokio::gk::ktls), vectored sendmsg (curl negotiates h2);
#   send-zc     `--zc` (feature zc, built by the case, so it runs last): a 256 KiB owned body lent to the
#               stream leaves with io_uring SEND_ZC (ring counters, notifications, no plain body bytes).
# Plan cases that need code from later tasks are listed as PENDING with their owner; they never count
# as passed. Takes /tmp/test.lock through zc-check.sh.
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
. "$GK_SCRIPTS_DIR/zc/run.sh"
cd "$GK_ROOT" || exit 1

# name | owner | what it will assert
PENDING=(
  "tus-patch | S3-5 (salvo tus on the owned fs API) | PATCH body chunk reaches write/pwrite with hyper's Bytes pointer (no user copy)"
  "readseeker-nowait | S3-5 | warm ReadSeeker read = preadv2(..., RWF_NOWAIT) into the ReadBuf (engine side proven by monoio tests/fs_file_owned.rs)"
  "ktls-keyupdate | KTLS-KEYS (todo #99) | openssl s_client 'k'/'K' KeyUpdate interop on a shim kTLS connection"
  "memcpy-probe | T11 (needs bpftrace, not installed) | no payload-size __memmove_avx* (>= 4 KiB) in the server during H1/h2 64 KiB responses"
  "no-user-aead | T11 | perf shows no aes_gcm/chacha symbols in the kTLS server process"
)

if [ "${1:-}" = "--list" ]; then
  printf '  %s\n' h1-writev h2c-writev https-ktls send-zc
  for p in "${PENDING[@]}"; do printf '  PENDING %s\n' "$p"; done
  exit 0
fi
gk_need cargo "install rustup + stable toolchain" || exit 1

gk_step "build shim_zc_server (debug, features ktls)"
zc_build_example . -p tokio-shim-tests --example shim_zc_server --features ktls \
  || { gk_fail "build shim_zc_server"; exit 1; }
bin="$(cargo metadata --format-version 1 --no-deps 2>/dev/null \
  | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/debug/examples/shim_zc_server"
[ -x "$bin" ] || { gk_fail "missing $bin"; exit 1; }

rc=0
run_case() { # <case> <env assignments...>
  local c="$1"; shift
  env "$@" "$GK_SCRIPTS_DIR/zc-check.sh" --no-selftest --require --case "$c" || { gk_fail "strace-zc: case $c"; rc=1; }
}
run_case h1-writev  "ZC_H1_SERVER=$bin --port \$ZC_PORT"
run_case h2c-writev "ZC_H2C_SERVER=$bin --port \$ZC_PORT"
run_case https-ktls "ZC_HTTPS_SERVER=$bin --port \$ZC_PORT --tls"
# Builds the same example with feature `zc` (replaces $bin), so last.
run_case send-zc

gk_step "pending strace-zc cases (not run; owners in brackets)"
for p in "${PENDING[@]}"; do gk_warn "PENDING ${p%% |*} [$(printf '%s' "$p" | cut -d'|' -f2 | sed 's/^ *//;s/ *$//')]"; done
[ $rc = 0 ] && gk_ok "strace-zc: h1-writev, h2c-writev, https-ktls, send-zc passed on the shim"
exit $rc
