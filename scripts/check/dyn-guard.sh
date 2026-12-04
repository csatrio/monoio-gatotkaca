#!/usr/bin/env bash
# Trait-object guard: counts `dyn` in the workspace's Rust code (scripts/check/dyn-scan.py: code and
# doctest lines; prose in comments and backticks does not count) and compares it with
# scripts/check/dyn-guard.allow. A file over its allowed count, or not listed, fails; a file under
# its count is reported as stale. New code uses a generic, `impl Trait` or an enum (`gk_dispatch!`).
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need python3 "install python3" || exit 1

allow_file="$GK_SCRIPTS_DIR/check/dyn-guard.allow"
declare -A allowed=()
while IFS= read -r l; do
  l="${l%%#*}"; read -r n p <<<"$l"
  [ -n "${p:-}" ] && allowed[$p]=$n
done < "$allow_file"

scan="$(python3 -I "$GK_SCRIPTS_DIR/check/dyn-scan.py" "$GK_ROOT")" || { gk_fail "dyn-scan.py failed"; exit 2; }
declare -A found=()
rc=0
while read -r n p; do
  [ -z "${p:-}" ] && continue
  found[$p]=$n
  want="${allowed[$p]:-0}"
  if [ "$n" -gt "$want" ]; then
    gk_fail "dyn guard: $p has $n trait object(s), $want allowed (use a generic, impl Trait or gk_dispatch!)"
    grep -nw dyn "$p" | grep -vE '^[0-9]+:\s*//[^/!]' | sed 's/^/       /' >&2
    rc=1
  elif [ "$n" -lt "$want" ]; then
    gk_warn "dyn-guard.allow: stale count for $p ($want listed, $n found): lower it"
  fi
done <<<"$scan"
for p in "${!allowed[@]}"; do
  [ -n "${found[$p]:-}" ] || gk_warn "dyn-guard.allow: stale entry $p (no trait object left): delete it"
done
[ $rc = 0 ] && gk_ok "dyn guard (trait objects only where dyn-guard.allow says why)"
exit $rc
