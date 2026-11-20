# shellcheck shell=bash
# Case: an HTTP/1 response goes out with vectored syscalls (>= 1 writev/sendmsg with >= 2 iovecs; a large body may need several) and the
# body is never flattened into a single write.
# ZC_H1_SERVER: a shell command serving HTTP/1 on 127.0.0.1:$ZC_PORT and returning >= ZC_FLATTEN_BYTES
# for GET $ZC_H1_PATH (default /big). Unset: tokio-shim-tests' `shim_zc_server` in its plain mode
# (no --zc, hyper-util auto builder on the `tokio` shim, 64 KiB /big), built here.
case_describe() { echo "HTTP/1 response uses writev/sendmsg with head+body iovecs, never a flattened write"; }
_h1_example() {
  printf '%s/debug/examples/shim_zc_server' "$(cd "$GK_ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null \
    | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
}
case_available() {
  [ -n "${ZC_H1_SERVER:-}" ] && return 0
  zc_build_example . -p tokio-shim-tests --example shim_zc_server \
    || { echo "building the shim_zc_server example failed"; return 1; }
  [ -x "$(_h1_example)" ] || { echo "missing $(_h1_example)"; return 1; }
}
case_run() {
  local out="$1" port server="${ZC_H1_SERVER:-$(_h1_example) --port \$ZC_PORT}"; port="$(zc_free_port)"
  zc_serve_and_fetch "$out" "$port" "$server" "http://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  zc_assert_vectored    "$out/all.txt" "$port" 2 1 || return 1
  zc_assert_no_flatten  "$out/all.txt" "$port" "${ZC_FLATTEN_BYTES:-16384}"
}
