# shellcheck shell=bash
# Case: an HTTPS response is served by kTLS (SOL_TLS set up, TX+RX) and the encrypted records
# leave through vectored sends, not a user-space flattened write. Needs ZC_HTTPS_SERVER (serves
# TLS on 127.0.0.1:$ZC_PORT with a self-signed cert; the client uses curl -k).
case_describe() { echo "HTTPS uses kTLS (TCP_ULP tls + SOL_TLS TX/RX) and vectored sends"; }
case_available() { [ -n "${ZC_HTTPS_SERVER:-}" ] || { echo "ZC_HTTPS_SERVER not set (kTLS acceptor not built yet: KTLS-SALVO)"; return 1; }; }
case_run() {
  local out="$1" port; port="$(zc_free_port)"
  ZC_CURL_ARGS="-k" zc_serve_and_fetch "$out" "$port" "$ZC_HTTPS_SERVER" "https://127.0.0.1:$port${ZC_H1_PATH:-/big}" || return 1
  zc_assert_ktls       "$out/all.txt" both || return 1
  zc_assert_no_flatten "$out/all.txt" "$port" "${ZC_FLATTEN_BYTES:-16384}"
}
