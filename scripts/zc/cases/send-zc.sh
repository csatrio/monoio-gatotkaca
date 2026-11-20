# shellcheck shell=bash
# Case: large owned sends use zero-copy send (Z1, E23). io_uring mode: the server's ring counters
# show IORING_OP_SEND_ZC sends and as many notification CQEs (`ZC send_zc_ops=N`, `ZC zc_notifs=N`),
# and the 256 KiB body is NOT among the strace-visible plain writes (SEND_ZC is an SQE, invisible to
# strace); with ZC_URING_TRACE (a root tracepoint log, e.g. `sudo perf trace -e
# io_uring:io_uring_submit_req -o file`) the SEND_ZC submissions are checked there too.
# ZC_ZC_SERVER: a shell command serving HTTP/1 on 127.0.0.1:$ZC_PORT (GET $ZC_H1_PATH, default /big,
# >= the 16 KiB threshold); checked for MSG_ZEROCOPY (readiness mode) unless ZC_URING_TRACE is set.
# Unset: tokio-shim-tests' `shim_zc_server --zc` (feature `zc`): the body is lent to the shim's
# TcpStream (`tokio::gk::zc`) and leaves through `TcpStream::write_bytes_zc`; built here.
case_describe() { echo "large owned sends are zero-copy (SEND_ZC counters + no plain body bytes, or MSG_ZEROCOPY / ZC_URING_TRACE)"; }
_zc_example() {
  printf '%s/debug/examples/shim_zc_server' "$(cd "$GK_ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null \
    | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
}
case_available() {
  [ -n "${ZC_ZC_SERVER:-}" ] && return 0
  zc_build_example . -p tokio-shim-tests --example shim_zc_server --features zc \
    || { echo "building the shim_zc_server example (feature zc) failed"; return 1; }
  [ -x "$(_zc_example)" ] || { echo "missing $(_zc_example)"; return 1; }
}
case_run() {
  local out="$1" port; port="$(zc_free_port)"
  if [ -n "${ZC_ZC_SERVER:-}" ]; then
    zc_serve_and_fetch "$out" "$port" "$ZC_ZC_SERVER" "http://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
    if [ -n "${ZC_URING_TRACE:-}" ]; then zc_assert_uring_send_zc "$ZC_URING_TRACE"
    else zc_assert_msg_zerocopy "$out/all.txt"; fi
    return
  fi
  zc_serve_and_fetch "$out" "$port" "$(_zc_example) --zc --port \$ZC_PORT" "http://127.0.0.1:$port/big" || return 1
  zc_assert_counter "$out.server.log" send_zc_ops ge 1 || return 1
  local sends; sends="$(sed -n 's/^ZC send_zc_ops=\([0-9][0-9]*\)$/\1/p' "$out.server.log" | tail -n1)"
  zc_assert_counter "$out.server.log" zc_notifs eq "$sends" || return 1
  zc_assert_plain_bytes_below "$out/all.txt" "$port" 16384 || return 1
  [ -z "${ZC_URING_TRACE:-}" ] || zc_assert_uring_send_zc "$ZC_URING_TRACE"
}
