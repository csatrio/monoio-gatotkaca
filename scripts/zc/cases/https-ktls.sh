# shellcheck shell=bash
# Case: an HTTPS response is served by kTLS (SOL_TLS set up, TX+RX) and the encrypted records
# leave through vectored sends (head + body in one sendmsg), not a user-space flattened write.
# ZC_HTTPS_SERVER: a shell command serving TLS on 127.0.0.1:$ZC_PORT with a self-signed cert (the
# client uses curl -k). Unset: the engine's example, built here
# (`cargo build -p monoio-examples --features ktls --example ktls-server`, run as
# `<target>/debug/examples/ktls-server --port $ZC_PORT`).
case_describe() { echo "HTTPS uses kTLS (TCP_ULP tls + SOL_TLS TX/RX) and vectored sends"; }
# The example binary (built by case_available, which runs in a subshell: case_run looks it up again).
_ktls_example() {
  printf '%s/debug/examples/ktls-server' "$(cd "$GK_ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null \
    | python3 -I -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
}
case_available() {
  [ -n "${ZC_HTTPS_SERVER:-}" ] && return 0
  zc_build_example . -p monoio-examples --features ktls --example ktls-server \
    || { echo "building the ktls-server example failed"; return 1; }
  [ -x "$(_ktls_example)" ] || { echo "missing $(_ktls_example)"; return 1; }
}
case_run() {
  local out="$1" port server="${ZC_HTTPS_SERVER:-$(_ktls_example) --port \$ZC_PORT}"; port="$(zc_free_port)"
  ZC_CURL_ARGS="-k" zc_serve_and_fetch "$out" "$port" "$server" "https://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  zc_assert_ktls       "$out/all.txt" both || return 1
  zc_assert_vectored   "$out/all.txt" "$port" 2 1 || return 1
  zc_assert_no_flatten "$out/all.txt" "$port" "${ZC_FLATTEN_BYTES:-16384}"
}
