# shellcheck shell=bash
# Case: an HTTP/2 cleartext (h2c, prior knowledge) response leaves with vectored syscalls: h2 writes each
# DATA frame as [frame head, payload Bytes] through poll_write_vectored, so the 64 KiB body must go
# out as writev/sendmsg with >= 2 iovecs and never as one flattened write.
# ZC_H2C_SERVER: a shell command serving h2c on 127.0.0.1:$ZC_PORT (GET $ZC_H1_PATH, default /big,
# >= ZC_FLATTEN_BYTES). Unset: tokio-shim-tests' `shim_zc_server` (hyper-util auto builder on the
# `tokio` shim), built here.
case_describe() { echo "h2c response uses writev/sendmsg with frame head + payload iovecs, never a flattened write"; }
_h2c_example() {
  printf '%s/debug/examples/shim_zc_server' "$(cd "$GK_ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null \
    | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
}
case_available() {
  [ -n "${ZC_H2C_SERVER:-}" ] && return 0
  zc_build_example . -p tokio-shim-tests --example shim_zc_server \
    || { echo "building the shim_zc_server example failed"; return 1; }
  [ -x "$(_h2c_example)" ] || { echo "missing $(_h2c_example)"; return 1; }
}
case_run() {
  local out="$1" port server="${ZC_H2C_SERVER:-$(_h2c_example) --port \$ZC_PORT}"; port="$(zc_free_port)"
  ZC_CURL_ARGS="--http2-prior-knowledge" zc_serve_and_fetch "$out" "$port" "$server" "http://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  zc_assert_vectored   "$out/all.txt" "$port" 2 1 || return 1
  zc_assert_no_flatten "$out/all.txt" "$port" "${ZC_FLATTEN_BYTES:-16384}"
}
