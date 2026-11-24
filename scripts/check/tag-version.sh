#!/usr/bin/env bash
# Tag/version consistency: when HEAD carries a tag tokio-shim-v<X>-gk.<N>, the shim version must be
# <X>+gk.<N> and the macros version must end in +gk.<N>. No such tag: nothing to check (pass).
#   tag-version.sh [root]      (GK_TAG_VERSION_TAGS overrides the tags read from git; used by selftest)
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
root="${1:-$GK_ROOT}"
if [ -n "${GK_TAG_VERSION_TAGS+x}" ]; then tags="$GK_TAG_VERSION_TAGS"
else tags="$(git -C "$root" tag --points-at HEAD 2>/dev/null)"; fi
ver() { sed -n 's/^version *= *"\(.*\)".*/\1/p' "$1" | head -n1; }
rc=0; seen=0
for t in $tags; do
  case "$t" in tokio-shim-v*-gk.*) ;; *) continue ;; esac
  seen=1
  body="${t#tokio-shim-v}"; x="${body%-gk.*}"; n="${body##*-gk.}"
  shim="$(ver "$root/tokio-shim/Cargo.toml")"; mac="$(ver "$root/tokio-shim-macros/Cargo.toml")"
  if [ "$shim" != "$x+gk.$n" ]; then gk_fail "tag $t: tokio-shim version is '$shim', want '$x+gk.$n'"; rc=1; fi
  case "$mac" in *"+gk.$n") ;; *) gk_fail "tag $t: tokio-shim-macros version is '$mac', want it to end in '+gk.$n'"; rc=1 ;; esac
done
[ $seen = 0 ] && gk_info "no tokio-shim-v*-gk.* tag on HEAD: nothing to check"
exit $rc
