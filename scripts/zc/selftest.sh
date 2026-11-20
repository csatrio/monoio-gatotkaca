# shellcheck shell=bash
# Self-test of the zero-copy assertions: they must PASS on good traces and FAIL on bad ones.
# Live traces come from real strace runs of zc/probe.py (so the parsers are checked against real
# strace output); fixtures cover what cannot be produced everywhere (kTLS needs the `tls` module,
# SEND_ZC tracepoints need root).

zc_selftest() {
  local fx="$GK_SCRIPTS_DIR/zc/fixtures" tmp port fails=0 m
  tmp="$(mktemp -d)"
  port="$(zc_free_port)"

  expect() { # <pass|fail> <desc> <cmd...>
    local want="$1" desc="$2"; shift 2
    local rc=0; "$@" >/dev/null 2>&1 || rc=$?
    if { [ "$want" = pass ] && [ $rc = 0 ]; } || { [ "$want" = fail ] && [ $rc = 1 ]; }; then gk_ok "selftest: $desc"
    else gk_fail "selftest: $desc (wanted $want, rc=$rc)"; fails=$((fails + 1)); fi
  }

  for m in vectored flat plain zerocopy ktls; do
    ZC_STRACE_SYSCALLS="write,writev,send,sendto,sendmsg,setsockopt" \
      zc_trace "$tmp/$m" timeout 30 python3 -I "$GK_SCRIPTS_DIR/zc/probe.py" "$m" "$port" </dev/null >/dev/null 2>&1
    zc_merge "$tmp/$m" > "$tmp/$m.txt"
  done

  expect pass "sendmsg with 2 iovecs is vectored"      zc_assert_vectored "$tmp/vectored.txt" "$port" 2
  expect pass "writev with 2 iovecs is vectored"       zc_assert_vectored "$tmp/plain.txt" "$port" 2
  expect fail "single sendto is not vectored"          zc_assert_vectored "$tmp/flat.txt" "$port" 2
  expect fail "vectored check ignores other ports"     zc_assert_vectored "$tmp/vectored.txt" 1 2
  expect pass "vectored send is not flattened"         zc_assert_no_flatten "$tmp/vectored.txt" "$port" 16384
  expect pass "writev is not flattened"                zc_assert_no_flatten "$tmp/plain.txt" "$port" 16384
  expect fail "single 20 KiB send is flattened"        zc_assert_no_flatten "$tmp/flat.txt" "$port" 16384
  expect fail "20 KiB of plain writes is not below 16 KiB" zc_assert_plain_bytes_below "$tmp/flat.txt" "$port" 16384
  expect pass "plain bytes ignore other ports"          zc_assert_plain_bytes_below "$tmp/flat.txt" 1 16384
  expect pass "SO_ZEROCOPY + MSG_ZEROCOPY send"        zc_assert_msg_zerocopy "$tmp/zerocopy.txt"
  expect fail "plain send is not zero-copy"            zc_assert_msg_zerocopy "$tmp/flat.txt"
  expect pass "kTLS fixture (ULP + TLS_TX + TLS_RX)"   zc_assert_ktls "$fx/ktls_ok.trace"
  expect fail "failed kTLS setsockopt (fixture)"       zc_assert_ktls "$fx/ktls_failed.trace"
  expect fail "no kTLS setsockopt at all"              zc_assert_ktls "$tmp/vectored.txt"
  if gk_ktls_ok >/dev/null 2>&1; then
    expect pass "live kTLS setsockopt sequence"        zc_assert_ktls "$tmp/ktls.txt"
  else
    expect fail "live kTLS probe without tls module is detected" zc_assert_ktls "$tmp/ktls.txt"
    gk_warn "selftest: tls module unavailable here: live kTLS positive case not exercised (fixture covers it)"
  fi
  expect pass "io_uring SEND_ZC in tracepoint log"     zc_assert_uring_send_zc "$fx/uring_send_zc.log"
  expect fail "io_uring plain SEND is not SEND_ZC"     zc_assert_uring_send_zc "$fx/uring_no_zc.log"
  expect pass "counter eq"                             zc_assert_counter "$fx/counters_ok.txt" body_copies eq 0
  expect pass "counter ge"                             zc_assert_counter "$fx/counters_ok.txt" send_zc_ops ge 1
  expect fail "counter violated"                       zc_assert_counter "$fx/counters_bad.txt" body_copies eq 0
  expect fail "counter missing"                        zc_assert_counter "$fx/counters_bad.txt" nope eq 0
  rm -rf "$tmp"
  [ $fails = 0 ]
}
