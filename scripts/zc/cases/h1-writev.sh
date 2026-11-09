# shellcheck shell=bash
# Case: an HTTP/1 response goes out with vectored syscalls (>= 1 writev/sendmsg with >= 2 iovecs; a large body may need several) and the
# body is never flattened into a single write. Needs ZC_H1_SERVER: a shell command that serves
# HTTP/1 on 127.0.0.1:$ZC_PORT and returns >= ZC_FLATTEN_BYTES for GET $ZC_H1_PATH (default /big).
case_describe() { echo "HTTP/1 response uses writev/sendmsg with head+body iovecs, never a flattened write"; }
case_available() { [ -n "${ZC_H1_SERVER:-}" ] || { echo "ZC_H1_SERVER not set (no server binary yet: T3 wires the first one)"; return 1; }; }
case_run() {
  local out="$1" port; port="$(zc_free_port)"
  zc_serve_and_fetch "$out" "$port" "$ZC_H1_SERVER" "http://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  zc_assert_vectored    "$out/all.txt" "$port" 2 1 || return 1
  zc_assert_no_flatten  "$out/all.txt" "$port" "${ZC_FLATTEN_BYTES:-16384}"
}
