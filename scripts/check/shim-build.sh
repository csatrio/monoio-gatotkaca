#!/usr/bin/env bash
# Checks for the `tokio` shim (tokio-shim/, tokio-shim-macros/). Builds only, no tests: the shim's tests
# run in scripts/check/test.sh (`cargo test -p tokio -p tokio-macros --features full,test-util,gk-ktls,gk-udp-zc` after the
# workspace tests, under the test lock; it fails if tests/vendored_smoke.rs runs fewer than 8 tests).
#   1. every feature builds alone (`cargo hack --each-feature`), plus the combinations that share code;
#   2. cargo fmt / clippy -D warnings for the two packages, all targets, every feature;
#   3. cargo doc builds (broken intra-doc links to items that arrive with SH-NET/SH-RT/SH-FS only warn);
#   4. cargo deny: licenses and banned crates (native-tls, openssl, mio);
#   5. vendored files: "verbatim" files equal upstream tokio 1.54.1, patched ones carry `gk:`, manifest current;
#   6. tree guard for the shim: one `tokio`, the workspace path package, no registry tokio, no tokio-util etc.
set -uo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
if [ -f "$here/../lib/common.sh" ]; then . "$here/../lib/common.sh"; else
  case ":$PATH:" in *":$HOME/.cargo/bin:"*) ;; *) PATH="$HOME/.cargo/bin:$PATH" ;; esac
  gk_ok()   { printf 'ok   %s\n' "$*" >&2; }
  gk_warn() { printf 'warn %s\n' "$*" >&2; }
  gk_fail() { printf 'FAIL %s\n' "$*" >&2; }
fi
cd "$root" || exit 1
rc=0
fail() { gk_fail "$*"; rc=1; }

# 1. feature matrix
combos=("io-util,sync" "macros,rt-multi-thread" "sync,signal" "net,time,rt,io-util")
if command -v cargo-hack >/dev/null 2>&1; then
  # every feature of the package alone (derived from Cargo.toml, so a new feature is covered at once)
  if out="$(cargo hack check -q -p tokio --each-feature --no-dev-deps 2>&1)"; then gk_ok "tokio: no features, and each feature alone (cargo hack --each-feature)"
  else fail "tokio: cargo hack --each-feature"; printf '%s\n' "$out" | tail -n 20 >&2; fi
else fail "cargo-hack not installed (cargo install cargo-hack --locked)"; fi
for f in "${combos[@]}"; do
  if out="$(cargo check -q -p tokio --no-default-features --features "$f" 2>&1)"; then gk_ok "tokio: features $f"
  else fail "tokio: features $f"; printf '%s\n' "$out" | head -n 20 >&2; fi
done
if cargo check -q -p tokio-macros 2>/dev/null; then gk_ok "tokio-macros builds"; else fail "tokio-macros"; fi

# 2. fmt and clippy
if cargo fmt -p tokio -p tokio-macros -- --check >/dev/null 2>&1; then gk_ok "fmt (tokio, tokio-macros)"; else fail "fmt (tokio, tokio-macros): run cargo fmt -p tokio -p tokio-macros"; fi
# The exit status of cargo decides (a grep in a pipeline under pipefail let a failing clippy pass).
# gk-ktls, gk-udp-zc: `tokio::gk::{ktls, udp_zc}` and their tests are cfg'd out of `full`.
if out="$(cargo clippy -q -p tokio -p tokio-macros --all-targets --features full,gk-ktls,gk-udp-zc -- -D warnings 2>&1)"; then
  gk_ok "clippy -D warnings (tokio, tokio-macros)"
else printf '%s\n' "$out" | head -n 40 >&2; fail "clippy -D warnings"; fi
for f in "" sync io-util; do
  if ! out="$(cargo clippy -q -p tokio --all-targets --no-default-features ${f:+--features "$f"} -- -D warnings 2>&1)"; then
    printf '%s\n' "$out" | head -n 40 >&2; fail "clippy -D warnings, features '${f:-none}'"; fi
done

# 3. docs
if out="$(cargo doc -q -p tokio -p tokio-macros --no-deps --features full,gk-ktls,gk-udp-zc 2>&1)"; then
  n="$(printf '%s\n' "$out" | grep -c '^warning')"
  [ "$n" -gt 0 ] && gk_warn "cargo doc: $n warnings (links to modules that are not implemented yet)"
  gk_ok "cargo doc"
else fail "cargo doc"; printf '%s\n' "$out" | head -n 20 >&2; fi

# 4. cargo deny
if command -v cargo-deny >/dev/null 2>&1; then
  if cargo deny --config tokio-shim/deny.toml --manifest-path tokio-shim/Cargo.toml check licenses bans >/dev/null 2>&1; then gk_ok "cargo deny (licenses, bans)"
  else fail "cargo deny"; cargo deny --config tokio-shim/deny.toml --manifest-path tokio-shim/Cargo.toml check licenses bans 2>&1 | grep -E '^(error|warning)' -A6 | head -n 30 >&2; fi
else gk_warn "cargo-deny not installed: licenses/bans not checked (cargo install cargo-deny)"; fi

# 5. vendored files
if python3 -I tokio-shim/scripts/vendor.py check; then gk_ok "vendored tokio files match the manifest"; else fail "vendor.py check"; fi
if git diff --quiet -- tokio-shim/vendor-tokio.toml 2>/dev/null; then :; else gk_warn "vendor-tokio.toml has uncommitted changes"; fi

# 6. tree guard
tokios="$(cargo tree --workspace -e normal,build,dev --prefix none --format '{p}' 2>/dev/null | grep -E '^tokio v' | sed 's/ (\*)$//' | sort -u)"
n="$(printf '%s\n' "$tokios" | grep -c .)"
if [ "$n" -eq 1 ] && printf '%s\n' "$tokios" | grep -q 'tokio-shim)'; then gk_ok "tree: one tokio, the shim ($tokios)"
else fail "tree: expected exactly one tokio, the workspace shim; got: $tokios"; fi
bad="$(cargo tree -p tokio -e normal,build --prefix none --format '{p}' 2>/dev/null | grep -E '^(mio|tokio-util|tokio-stream|tower-service|native-tls|openssl) ' | sort -u)"
if [ -z "$bad" ]; then gk_ok "tree: the shim pulls none of mio, tokio-util, tokio-stream, tower-service, native-tls, openssl"
else fail "tree: forbidden dependencies of the shim: $bad"; fi

if [ $rc = 0 ]; then gk_ok "shim-build: all checks passed"; else gk_fail "shim-build: FAILED"; fi
exit $rc
