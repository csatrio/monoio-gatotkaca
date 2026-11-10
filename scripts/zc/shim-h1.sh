#!/usr/bin/env bash
# Zero-copy proof for the `tokio` shim's TcpStream: builds tokio-shim-tests' `hyper_h1_zc` example (hyper
# HTTP/1 over `tokio::net::TcpStream` on a monoio runtime) and runs the h1-writev case with it as
# ZC_H1_SERVER: the 64 KiB `GET /big` response must leave as writev with head + body iovecs, never as a
# flattened write. Extra arguments go to zc-check.sh (default: --no-selftest). Takes /tmp/test.lock
# through zc-check.sh (reuses it when a caller up the process tree already holds it).
#   scripts/zc/shim-h1.sh [zc-check.sh args...]
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
. "$GK_SCRIPTS_DIR/zc/run.sh"
gk_need cargo "install rustup + stable toolchain" || exit 1

gk_step "build tokio-shim-tests example hyper_h1_zc (release)"
zc_build_example . --release -p tokio-shim-tests --example hyper_h1_zc || { gk_fail "build hyper_h1_zc"; exit 1; }
bin="$(cd "$GK_ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null \
  | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')/release/examples/hyper_h1_zc"
[ -x "$bin" ] || { gk_fail "missing $bin"; exit 1; }

[ $# -gt 0 ] || set -- --no-selftest
ZC_H1_SERVER="$bin --port \$ZC_PORT" exec "$GK_SCRIPTS_DIR/zc-check.sh" --case h1-writev --require "$@"
