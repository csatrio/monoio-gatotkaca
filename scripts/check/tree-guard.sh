#!/usr/bin/env bash
# Dependency-tree guard. All of these must hold for the whole workspace (all dependency kinds,
# all targets, the repo's feature set):
#   * tower-service is absent (`cargo tree -i tower-service` is empty);
#   * no native-tls / openssl (or boring) crates: TLS is rustls + kTLS only;
#   * at most one tokio, and it is the monoio-gatotkaca shim, not the registry crate;
#   * no second async runtime (async-std, smol, glommio, tokio-uring, actix-rt).
# Violations listed in scripts/check/tree-guard.known are reported but tolerated (each line is
# `<id>  # reason / task that removes it`); an entry that no longer matches is reported as stale.
# GK_TREE_STRICT=1 ignores the known file. Violation ids: the crate name, or tokio-multiple /
# tokio-not-shim.
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1

tree="$(cargo tree --workspace -e normal,build,dev --target all "${GK_FEATURE_ARGS[@]}" --prefix none --format '{p}' 2>&1)" || {
  gk_fail "cargo tree failed:"; printf '%s\n' "$tree" >&2; exit 2; }
# Normalise: drop dedupe/kind markers, keep unique "name vX (source)".
pkgs="$(printf '%s\n' "$tree" | grep -v ' feature "' | sed -E 's/ \((\*|proc-macro)\)//g; s/ \(proc-macro\)//g' | sort -u)"

declare -a violations=()
add() { local v; for v in "${violations[@]:-}"; do [ "$v" = "$1" ] && return; done; violations+=("$1"); }

has_crate() { printf '%s\n' "$pkgs" | awk -v n="$1" '$1==n{f=1} END{exit !f}'; }
for c in "${GK_FORBIDDEN_CRATES[@]}" "${GK_FORBIDDEN_RUNTIMES[@]}"; do has_crate "$c" && add "$c"; done

tokios="$(printf '%s\n' "$pkgs" | awk '$1=="tokio"')"
if [ -n "$tokios" ]; then
  [ "$(printf '%s\n' "$tokios" | wc -l)" -gt 1 ] && add tokio-multiple
  while IFS= read -r line; do
    # shim = the workspace member in a directory named tokio-shim (monoio-gatotkaca-zc), or a git
    # source (has a #commit) of a monoio-gatotkaca repository (how salvo and the forks consume it)
    case "$line" in
      *"/tokio-shim)"*|*"("*"monoio-gatotkaca"*"#"*) ;;
      *) add tokio-not-shim ;;
    esac
  done <<<"$tokios"
fi

known=()
if [ "${GK_TREE_STRICT:-0}" != 1 ] && [ -f "$GK_TREE_KNOWN_FILE" ]; then
  while IFS= read -r l; do l="${l%%#*}"; l="$(echo "$l" | xargs)"; [ -n "$l" ] && known+=("$l"); done < "$GK_TREE_KNOWN_FILE"
fi
in_list() { local x; for x in "${@:2}"; do [ "$x" = "$1" ] && return 0; done; return 1; }

rc=0
for v in "${violations[@]:-}"; do
  [ -z "$v" ] && continue
  case "$v" in
    tokio-multiple|tokio-not-shim) printf '%s\n' "$tokios" | sed 's/^/       /' >&2; ;;
    *) cargo tree --workspace -e normal,build,dev --target all "${GK_FEATURE_ARGS[@]}" -i "$v" 2>/dev/null | head -n 12 | sed 's/^/       /' >&2 ;;
  esac
  if in_list "$v" "${known[@]:-}"; then gk_warn "tree guard: $v present (known, tolerated; see tree-guard.known)"
  else gk_fail "tree guard: $v present"; rc=1; fi
done
for k in "${known[@]:-}"; do
  [ -z "$k" ] && continue
  in_list "$k" "${violations[@]:-}" || gk_warn "tree-guard.known: stale entry '$k' (no longer present: remove it)"
done
[ $rc = 0 ] && gk_ok "tree guard (tower-service, native-tls/openssl, single shim tokio, no other runtime)"
exit $rc
