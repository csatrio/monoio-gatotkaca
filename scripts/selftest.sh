#!/usr/bin/env bash
# Self-test of the check tooling itself: zero-copy assertions (zc-check.sh --selftest) and the
# tree guard against throw-away workspaces that do / do not violate it (offline: path crates), the test lock
# and the per-binary timeout runner of the shim tests (check/test-timeout.sh).
set -uo pipefail
. "$(dirname "$0")/lib/common.sh"
gk_need cargo "install rustup + stable toolchain" || exit 1

tmp="$(mktemp -d)"; trap 'rm -rf "$tmp"' EXIT
fails=0

mkws() { # <dir> <dep names...>: workspace "app" depending on path crates with those names
  local d="$1"; shift
  mkdir -p "$d/app/src"; : > "$d/app/src/lib.rs"
  printf '[workspace]\nmembers=["app"]\nresolver="2"\n' > "$d/Cargo.toml"
  { printf '[package]\nname="app"\nversion="0.1.0"\nedition="2021"\n[dependencies]\n'
    for n in "$@"; do
      mkdir -p "$d/dep-$n/src"; : > "$d/dep-$n/src/lib.rs"
      printf '[package]\nname="%s"\nversion="0.1.0"\nedition="2021"\n' "$n" > "$d/dep-$n/Cargo.toml"
      printf '%s={path="../dep-%s"}\n' "$n" "$n"
    done; } > "$d/app/Cargo.toml"
}
guard() { # <dir> -> rc of tree-guard.sh
  GK_ROOT="$1" GK_FEATURES="" GK_TREE_KNOWN_FILE="${GK_TREE_KNOWN_FILE_OVERRIDE:-/dev/null}" \
    "$GK_SCRIPTS_DIR/check/tree-guard.sh" >"$1/out.log" 2>&1
}
expect() { # <pass|fail> <desc> <dir> [grep-pattern-in-output]
  local want="$1" desc="$2" dir="$3" pat="${4:-}" rc=0
  guard "$dir" || rc=$?
  if { [ "$want" = pass ] && [ $rc = 0 ]; } || { [ "$want" = fail ] && [ $rc = 1 ]; }; then
    if [ -n "$pat" ] && ! grep -q -- "$pat" "$dir/out.log"; then gk_fail "tree selftest: $desc (output lacks '$pat')"; fails=$((fails + 1)); return; fi
    gk_ok "tree selftest: $desc"
  else gk_fail "tree selftest: $desc (wanted $want, rc=$rc)"; sed 's/^/   /' "$dir/out.log" >&2; fails=$((fails + 1)); fi
}

mkws "$tmp/clean" bytes;               expect pass "clean tree passes"                  "$tmp/clean"
mkws "$tmp/tower" tower-service;       expect fail "tower-service is caught"            "$tmp/tower" "tower-service present"
mkws "$tmp/nt" native-tls;             expect fail "native-tls is caught"               "$tmp/nt" "native-tls present"
mkws "$tmp/ssl" openssl-sys;           expect fail "openssl-sys is caught"              "$tmp/ssl" "openssl-sys present"
mkws "$tmp/rt" smol;                   expect fail "second async runtime is caught"     "$tmp/rt" "smol present"
mkws "$tmp/tk" tokio;                  expect fail "tokio outside the shim is caught"   "$tmp/tk" "tokio-not-shim"
# a tokio in a directory named tokio-shim is the shim
mkws "$tmp/shim" tokio; mv "$tmp/shim/dep-tokio" "$tmp/shim/tokio-shim"; sed -i 's#dep-tokio#tokio-shim#' "$tmp/shim/app/Cargo.toml"
expect pass "path tokio in tokio-shim/ counts as the shim" "$tmp/shim"
# known-file mechanism: tolerated when listed, stale entry warned, strict mode ignores the list
printf 'tower-service # test\nnative-tls # stale\n' > "$tmp/known"
GK_TREE_KNOWN_FILE_OVERRIDE="$tmp/known" expect pass "listed violation is tolerated" "$tmp/tower" "stale entry 'native-tls'"
GK_TREE_STRICT=1 GK_TREE_KNOWN_FILE_OVERRIDE="$tmp/known" expect fail "GK_TREE_STRICT ignores the list" "$tmp/tower"

# --- check.sh rejects unknown step names (a typo must not end in "all checks passed")
for a in "--only nosuch" "--skip nosuch" "--only fmt,nosuch"; do
  rc=0
  # shellcheck disable=SC2086  # $a: an option and its value, split on purpose
  out="$("$GK_SCRIPTS_DIR/check.sh" $a 2>&1)" || rc=$?
  if [ $rc = 2 ] && printf '%s' "$out" | grep -q "unknown step 'nosuch'" && ! printf '%s' "$out" | grep -q "all checks passed"; then
    gk_ok "check.sh $a is rejected"
  else gk_fail "check.sh $a: wanted rc=2 and an 'unknown step' error, got rc=$rc"; fails=$((fails + 1)); fi
done

# --- stale test lock: removed atomically, N parallel waiters never overlap
lk="$tmp/lock"
stale_pid=2147483000   # not a live pid
printf 'owner=x\nhost=%s\npid=%s\nstarted=0\ncommand=stale\n' "$(hostname)" "$stale_pid" > "$lk"
(
  export GK_LOCK_FILE="$lk"; rm -f "$tmp/crit" "$tmp/overlap" "$tmp/done"
  for i in 1 2 3 4 5 6; do
    GK_TMP="$tmp" bash -c '. "$1/lib/common.sh"; GK_LOCK_FILE="$2"
      gk_lock_acquire "selftest" "stale race" >/dev/null 2>&1 || exit 1
      if [ -e "$GK_TMP/crit" ]; then : > "$GK_TMP/overlap"; fi
      : > "$GK_TMP/crit"; sleep 0.3; rm -f "$GK_TMP/crit"; echo x >> "$GK_TMP/done"
      gk_lock_release' _ "$GK_SCRIPTS_DIR" "$lk" &
  done
  wait
)
if [ "$(wc -l < "$tmp/done" 2>/dev/null)" = 6 ] && [ ! -e "$tmp/overlap" ] && [ ! -e "$lk" ]; then
  gk_ok "stale lock: removed, 6 parallel acquirers never overlapped, lock released"
else gk_fail "stale lock: overlap=$([ -e "$tmp/overlap" ] && echo yes || echo no) lock-left=$([ -e "$lk" ] && echo yes || echo no)"; fails=$((fails + 1)); fi
# a fresh lock must survive _gk_remove_stale when it names another pid than the one seen
printf 'owner=x\nhost=%s\npid=%s\nstarted=0\ncommand=live\n' "$(hostname)" "$$" > "$lk"
( GK_LOCK_FILE="$lk"; _gk_remove_stale "$stale_pid" )
if [ "$(sed -n 's/^pid=//p' "$lk" 2>/dev/null)" = "$$" ]; then gk_ok "stale lock: a live lock replacing the stale one is kept"
else gk_fail "stale lock: a live lock was removed"; fails=$((fails + 1)); fi
# a pid-less lock (empty / unparsable) is stale once older than the grace period; a fresh one is waited on
for kind in empty garbage; do
  case $kind in empty) : > "$lk";; garbage) printf 'not a lock\n' > "$lk";; esac
  touch -d '1 minute ago' "$lk"
  # shellcheck disable=SC2016  # the inner bash expands the script's variables
  if GK_LOCK_FILE="$lk" timeout 20 bash -c '. "$1/lib/common.sh"; GK_LOCK_FILE="$2"; gk_lock_acquire selftest "$3" >/dev/null 2>&1 && grep -q "^pid=$$" "$GK_LOCK_FILE" && gk_lock_release' _ "$GK_SCRIPTS_DIR" "$lk" "$kind lock" && [ ! -e "$lk" ]; then
    gk_ok "$kind lock (no pid, old): removed and taken, no hang"
  else gk_fail "$kind lock (no pid, old): not recovered"; fails=$((fails + 1)); fi
done
: > "$lk"   # fresh pid-less lock: kept (acquire would wait)
( GK_LOCK_FILE="$lk"; _gk_remove_stale "" )
if [ -e "$lk" ]; then gk_ok "fresh pid-less lock is not removed within the grace period"
else gk_fail "fresh pid-less lock was removed"; fails=$((fails + 1)); fi
rm -f "$lk"
# live holder: acquire must wait (not steal) while the holder lives
sleep 30 & hp=$!
printf 'owner=x\nhost=%s\npid=%s\nstarted=0\ncommand=live\n' "$(hostname)" "$hp" > "$lk"
rc=0
# shellcheck disable=SC2016  # the inner bash expands the script's variables
GK_LOCK_FILE="$lk" timeout 8 bash -c '. "$1/lib/common.sh"; GK_LOCK_FILE="$2"; gk_lock_acquire selftest x >/dev/null 2>&1' _ "$GK_SCRIPTS_DIR" "$lk" || rc=$?
kill "$hp" 2>/dev/null; wait "$hp" 2>/dev/null
if [ $rc = 124 ] && [ "$(sed -n 's/^pid=//p' "$lk")" = "$hp" ]; then gk_ok "live holder: acquire waits and the lock is kept"
else gk_fail "live holder: rc=$rc (want 124, timeout)"; fails=$((fails + 1)); fi
rm -f "$lk"
# unwritable lock location: fails loudly instead of waiting (/dev/full as the lock dir stand-in)
rc=0
# shellcheck disable=SC2016  # the inner bash expands the script's variables
out="$(GK_LOCK_FILE="/proc/nonexistent/test.lock" timeout 20 bash -c '. "$1/lib/common.sh"; GK_LOCK_FILE="$2"; gk_lock_acquire selftest x' _ "$GK_SCRIPTS_DIR" "/proc/nonexistent/test.lock" 2>&1)" || rc=$?
if [ $rc = 1 ] && printf '%s' "$out" | grep -q 'cannot write the test lock'; then gk_ok "unwritable lock: fails loudly (rc=1)"
else gk_fail "unwritable lock: rc=$rc out=$out"; fails=$((fails + 1)); fi
rm -f "$lk" "$lk.guard"

# --- zc_serve_and_fetch leaves no process behind even if the server forks a child that ignores the timeout
. "$GK_SCRIPTS_DIR/zc/assert.sh"; . "$GK_SCRIPTS_DIR/zc/run.sh"
if gk_need strace "apt install strace" >/dev/null 2>&1; then
  mkdir -p "$tmp/www"; zn=3141
  for zkind in plain ignore-term setsid; do
    zn=$((zn + 1)); zport="$(zc_free_port)"; rc=0
    case "$zkind" in
      plain) zchild="(sleep $zn &)" ;;
      ignore-term) zchild="{ (trap '' TERM; exec sleep $zn) & }" ;;
      setsid) zchild="(setsid sleep $zn &)" ;;
    esac
    # shellcheck disable=SC2016  # the inner bash expands the script's variables
    ZC_SERVER_LIFETIME=2 timeout 60 bash -c '. "$1/lib/common.sh"; . "$1/zc/run.sh"
      zc_serve_and_fetch "$2/out" "$3" "cd $2/www && $4 ; exec python3 -I -m http.server $3 --bind 127.0.0.1" "http://127.0.0.1:$3/"' _ "$GK_SCRIPTS_DIR" "$tmp" "$zport" "$zchild" >/dev/null 2>&1 || rc=$?
    # exact command line match: `pgrep -f` would also match the calling shell
    if [ $rc = 0 ] && ! pgrep -fx "sleep $zn" >/dev/null; then gk_ok "zc_serve_and_fetch ($zkind child) kills leftover children (rc=$rc, no hang)"
    else gk_fail "zc_serve_and_fetch ($zkind child) left children or hung (rc=$rc)"; pkill -KILL -fx "sleep $zn"; fails=$((fails + 1)); fi
  done
else gk_warn "strace missing: zc_serve_and_fetch kill case not exercised"; fi

# --- check/test-timeout.sh (cargo test runner of the shim run): a hung binary is killed and named, others pass through
tb="$tmp/bin dir"; mkdir -p "$tb"
printf '#!/bin/sh\nsleep 30\n' > "$tb/hang-1"
printf '#!/bin/sh\ntrap "" TERM\nsleep 30\n' > "$tb/hang-noterm"   # needs the SIGKILL (rc 137 path)
printf '#!/bin/sh\necho "args:$*"\nexit 0\n' > "$tb/fast-ok"
printf '#!/bin/sh\nexit 3\n' > "$tb/fast-fail"
chmod +x "$tb"/*
tt() { # <want rc> <want marker: yes|no> <desc> <binary> [args...]
  local want="$1" mk="$2" desc="$3" rc=0 out; shift 3
  out="$(GK_SHIM_TEST_TIMEOUT=1 GK_SHIM_TEST_KILL_AFTER=1 timeout 20 "$GK_SCRIPTS_DIR/check/test-timeout.sh" "$@" 2>&1)" || rc=$?
  local has=no; printf '%s\n' "$out" | grep -qx "GK-TEST-TIMEOUT: $(basename -- "$1") timed out after 1 s" && has=yes
  if [ "$rc" = "$want" ] && [ "$has" = "$mk" ]; then gk_ok "test-timeout: $desc (rc=$rc)"
  else gk_fail "test-timeout: $desc: rc=$rc (want $want) marker=$has (want $mk) out=$out"; fails=$((fails + 1)); fi
  TT_OUT="$out"
}
tt 124 yes "hung binary is killed after 1 s and named" "$tb/hang-1"
tt 124 yes "binary ignoring SIGTERM is SIGKILLed and named" "$tb/hang-noterm"
tt 0 no "fast binary passes with rc 0" "$tb/fast-ok" --test-threads 1 "a b"
if [ "$TT_OUT" = "args:--test-threads 1 a b" ]; then gk_ok "test-timeout: arguments are passed through"
else gk_fail "test-timeout: arguments not passed through: '$TT_OUT'"; fails=$((fails + 1)); fi
tt 3 no "failing binary keeps its rc" "$tb/fast-fail"

# --- tag/version consistency (check/tag-version.sh): good and bad fixtures
tv() { # <shim ver> <macros ver> <tags> -> rc
  mkdir -p "$tmp/tv/tokio-shim" "$tmp/tv/tokio-shim-macros"
  printf '[package]\nname="tokio"\nversion = "%s"\n' "$1" > "$tmp/tv/tokio-shim/Cargo.toml"
  printf '[package]\nname="tokio-macros"\nversion = "%s"\n' "$2" > "$tmp/tv/tokio-shim-macros/Cargo.toml"
  GK_TAG_VERSION_TAGS="$3" "$GK_SCRIPTS_DIR/check/tag-version.sh" "$tmp/tv" >"$tmp/tv/out.log" 2>&1
}
tvx() { local want="$1" desc="$2"; shift 2; local rc=0; tv "$@" || rc=$?
  if { [ "$want" = pass ] && [ $rc = 0 ]; } || { [ "$want" = fail ] && [ $rc = 1 ]; }; then gk_ok "tag-version: $desc"
  else gk_fail "tag-version: $desc (wanted $want, rc=$rc)"; fails=$((fails + 1)); fi; }
tvx pass "matching versions"        "1.54.1+gk.5" "2.7.2+gk.5" "tokio-shim-v1.54.1-gk.5"
tvx pass "no shim tag on HEAD"      "1.54.1+gk.1" "2.7.2+gk.1" ""
tvx fail "shim version is stale"    "1.54.1+gk.1" "2.7.2+gk.5" "tokio-shim-v1.54.1-gk.5"
tvx fail "macros version is stale"  "1.54.1+gk.5" "2.7.2+gk.1" "tokio-shim-v1.54.1-gk.5"

"$GK_SCRIPTS_DIR/zc-check.sh" --selftest || fails=$((fails + 1))
if [ $fails = 0 ]; then gk_info "selftest: all good"; else gk_info "selftest: $fails failure(s)"; fi
exit $((fails > 0))
