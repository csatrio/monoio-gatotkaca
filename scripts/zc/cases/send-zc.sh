# shellcheck shell=bash
# Case: large sends use zero-copy send. Readiness mode: SO_ZEROCOPY + MSG_ZEROCOPY visible in
# strace. io_uring mode: IORING_OP_SEND_ZC visible only in a tracepoint log (root), supplied by the
# caller in ZC_URING_TRACE (e.g. `sudo perf trace -e io_uring:io_uring_submit_req -o file`).
# Needs ZC_ZC_SERVER (serves HTTP/1 on 127.0.0.1:$ZC_PORT, bodies >= the Z1 threshold of 16 KiB).
case_describe() { echo "large sends are zero-copy (MSG_ZEROCOPY in strace, or SEND_ZC in ZC_URING_TRACE)"; }
case_available() { [ -n "${ZC_ZC_SERVER:-}" ] || { echo "ZC_ZC_SERVER not set (Z1 write_bytes_zc not built yet)"; return 1; }; }
case_run() {
  local out="$1" port; port="$(zc_free_port)"
  zc_serve_and_fetch "$out" "$port" "$ZC_ZC_SERVER" "http://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  if [ -n "${ZC_URING_TRACE:-}" ]; then zc_assert_uring_send_zc "$ZC_URING_TRACE"
  else zc_assert_msg_zerocopy "$out/all.txt"; fi
}
