#!/usr/bin/env bash
# Coverage gate of the tokio test subset (recon fork/02 §6 `tokio-subset`). The tests themselves run in
# the `test` step (scripts/check/test.sh, with per-file minimum counts); this step checks that the
# subset is complete and only shrinks:
#   1. every tokio 1.54.1 `tests/*.rs` file is either ported to tokio-shim/tests/<same name>.rs (with
#      a header naming the upstream file) or listed in tokio-shim-tests/SKIPPED.md, never both;
#   2. SKIPPED.md lists at most GK_TOKIO_SKIPPED_MAX files and the ported files carry at most
#      GK_TOKIO_IGNORED_MAX `#[ignore` attributes (lower both when you port or un-ignore something);
#   3. no `gk: TRIAGE` marker is left in a ported file (every failure was triaged).
# Upstream tests: TOKIO_TESTS_DIR, else the registry copy of tokio-1.54.1.
#   scripts/check/tokio-subset.sh
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1

skipped_md="tokio-shim-tests/SKIPPED.md"
ported_dir="tokio-shim/tests"
up="${TOKIO_TESTS_DIR:-}"
if [ -z "$up" ]; then
  for d in "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/tokio-1.54.1/tests; do [ -d "$d" ] && up="$d"; done
fi
if [ -z "$up" ] || [ ! -d "$up" ]; then
  gk_fail "tokio 1.54.1 tests not found (set TOKIO_TESTS_DIR, or 'cargo fetch' a crate depending on tokio = \"=1.54.1\")"
  exit 1
fi
[ -f "$skipped_md" ] || { gk_fail "missing $skipped_md"; exit 1; }

rc=0
# Rows of the SKIPPED.md file table: "| `name` | reason |" (name without .rs).
# shellcheck disable=SC2016  # the backticks are literal Markdown, not a command substitution
mapfile -t listed < <(sed -n 's/^| `\([A-Za-z0-9_]*\)` |.*/\1/p' "$skipped_md" | sort)
declare -A is_listed=()
for f in "${listed[@]}"; do
  [ -n "${is_listed[$f]:-}" ] && { gk_fail "SKIPPED.md lists $f twice"; rc=1; }
  is_listed[$f]=1
done

n_ported=0 n_up=0
for path in "$up"/*.rs; do
  f="$(basename "$path" .rs)"; n_up=$((n_up + 1))
  if [ -f "$ported_dir/$f.rs" ]; then
    n_ported=$((n_ported + 1))
    [ -n "${is_listed[$f]:-}" ] && { gk_fail "$f is ported and still listed in SKIPPED.md (remove the row)"; rc=1; }
    # The header names the upstream file in the first lines ("Adapted from tokio 1.54.1 tests/<f>.rs";
    # older ports word it "adapted/ported from tokio 1.54.1 `tests/<f>.rs`").
    head -n 6 "$ported_dir/$f.rs" | sed 's@^//!\? *@@' | tr '\n' ' ' | grep -qiE "(adapted|ported) from tokio 1\.54\.1 \`?tests/$f\.rs" \
      || { gk_fail "$ported_dir/$f.rs: missing the 'Adapted from tokio 1.54.1 tests/$f.rs' header"; rc=1; }
    # A file switched off as a whole is a skip: it belongs in SKIPPED.md.
    grep -qE '^#!\[cfg\(any\(\)\)\]' "$ported_dir/$f.rs" \
      && { gk_fail "$ported_dir/$f.rs is disabled as a whole (#![cfg(any())]): list it in $skipped_md instead"; rc=1; }
  elif [ -z "${is_listed[$f]:-}" ]; then
    gk_fail "tokio test $f.rs is neither ported ($ported_dir/$f.rs) nor listed in $skipped_md"; rc=1
  fi
done
for f in "${listed[@]}"; do
  [ -f "$up/$f.rs" ] || { gk_fail "SKIPPED.md lists $f, which tokio 1.54.1 does not have"; rc=1; }
done

# Ignored tests and leftover triage markers in the ported (upstream-named) files only.
ignored=0 triage=""
for path in "$up"/*.rs; do
  f="$ported_dir/$(basename "$path")"
  [ -f "$f" ] || continue
  ignored=$((ignored + $(grep -c '#\[ignore' "$f")))
  t="$(grep -n 'gk: TRIAGE' "$f" | head -n 3)"
  [ -n "$t" ] && triage+="$f: $t"$'\n'
done
if [ -n "$triage" ]; then gk_fail "untriaged tests (gk: TRIAGE):"; printf '%s' "$triage" >&2; rc=1; fi

max_skipped="${GK_TOKIO_SKIPPED_MAX:?set in scripts/check/config.sh}"
max_ignored="${GK_TOKIO_IGNORED_MAX:?set in scripts/check/config.sh}"
if [ "${#listed[@]}" -gt "$max_skipped" ]; then
  gk_fail "SKIPPED.md lists ${#listed[@]} files, more than GK_TOKIO_SKIPPED_MAX=$max_skipped (the list may only shrink)"; rc=1
fi
if [ "$ignored" -gt "$max_ignored" ]; then
  gk_fail "ported tokio tests carry $ignored #[ignore], more than GK_TOKIO_IGNORED_MAX=$max_ignored (may only shrink)"; rc=1
fi
[ "${#listed[@]}" -lt "$max_skipped" ] && gk_warn "SKIPPED.md shrank to ${#listed[@]}: lower GK_TOKIO_SKIPPED_MAX in scripts/check/config.sh"
[ "$ignored" -lt "$max_ignored" ] && gk_warn "#[ignore] count shrank to $ignored: lower GK_TOKIO_IGNORED_MAX in scripts/check/config.sh"

[ $rc = 0 ] && gk_ok "tokio subset: $n_ported of $n_up tokio 1.54.1 test files ported, ${#listed[@]} skipped (SKIPPED.md), $ignored ignored tests"
exit $rc
