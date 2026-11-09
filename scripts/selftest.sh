#!/usr/bin/env bash
# Self-test of the check tooling itself: zero-copy assertions (zc-check.sh --selftest) and the
# tree guard against throw-away workspaces that do / do not violate it (offline: path crates).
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

"$GK_SCRIPTS_DIR/zc-check.sh" --selftest || fails=$((fails + 1))
[ $fails = 0 ] && gk_info "selftest: all good" || gk_info "selftest: $fails failure(s)"
exit $((fails > 0))
