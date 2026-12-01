#!/usr/bin/env bash
# Test suites of our dependencies (hyper, h2, tokio-util, quinn, ...) built against the private `tokio`
# shim (tokio-shim/, tokio-shim-macros/) instead of crates.io tokio. Run before every tag.
#   scripts/check/deps-suites.sh [--only a,b] [--list]
# Suites, pinned revs, cargo test args and per-suite skips (each with a reason): deps-suites.list.
# Clones live in ${GK_DEPS_DIR:-$GK_ROOT/target/deps-suites}/<name> (shallow fetch of the pinned rev,
# reused later), logs in <deps dir>/logs/<name>.{build,test}.log, one CARGO_TARGET_DIR per clone.
# Per suite: (1) redirect tokio to the shim, (2) one-tokio assertion: `cargo metadata` must show exactly
# one package `tokio` (and at most one `tokio-macros`) and their manifests must be this worktree's shim;
# a suite that silently tests crates.io tokio is worthless, so it fails otherwise, (3) build the tests
# (-j 4, outside the lock), (4) run them under the shared test lock (gk_with_lock).
# A hanging test must not hide the rest of the suite: every test binary runs under `timeout` (cargo
# target runner), so a hang fails that binary (exit status 124) and cargo goes on with the next one.
# Env: GK_DEPS_DIR, GK_DEPS_JOBS (cargo -j, default 4), GK_DEPS_BIN_TIMEOUT (seconds per test binary,
# default 300), GK_DEPS_TIMEOUT (seconds per whole suite run, default 3600).
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1
gk_need git "install git" || exit 1
gk_need python3 "needed to read cargo metadata" || exit 1

LIST="${GK_DEPS_LIST:-$GK_SCRIPTS_DIR/check/deps-suites.list}"
DEPS_DIR="${GK_DEPS_DIR:-$GK_ROOT/target/deps-suites}"
LOG_DIR="$DEPS_DIR/logs"
JOBS="${GK_DEPS_JOBS:-4}"
TIMEOUT="${GK_DEPS_TIMEOUT:-3600}"
BIN_TIMEOUT="${GK_DEPS_BIN_TIMEOUT:-300}"
HOST_TRIPLE="$(rustc -vV | sed -n 's/^host: //p')"
# ssh forks (git@github.com:csatrio/...) are fetched by cargo through the git CLI (ssh-agent, ~/.ssh/config).
export CARGO_NET_GIT_FETCH_WITH_CLI=true
SHIM="$GK_ROOT/tokio-shim"
SHIM_MACROS="$GK_ROOT/tokio-shim-macros"

only=""; list_only=0
while [ $# -gt 0 ]; do
  case "$1" in
    --only) only="$2"; shift 2 ;;
    --list) list_only=1; shift ;;
    -h|--help) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) gk_fail "unknown argument: $1"; exit 2 ;;
  esac
done

declare -a names=()
declare -A url=() rev=() wdir=() targs=() skips=() minpass=() lockpins=() patchrevs=()
while IFS='|' read -r kind a b c d e; do
  case "$kind" in
    ''|'#'*) ;;
    suite) names+=("$a"); url[$a]="$b"; rev[$a]="$c"; wdir[$a]="$d"; targs[$a]="$e" ;;
    skip)
      if [ -z "$c" ]; then gk_fail "$LIST: skip '$b' of '$a' has no reason"; exit 2; fi
      skips[$a]+="$b"$'\n' ;;
    min)
      case "$b" in ''|*[!0-9]*) gk_fail "$LIST: min of '$a' is not a number: '$b'"; exit 2 ;; esac
      minpass[$a]="$b" ;;
    lockpin)
      if [ -z "$b" ] || [ -z "$c" ]; then gk_fail "$LIST: lockpin of '$a' needs <crate>|<version>"; exit 2; fi
      lockpins[$a]+="$b $c"$'\n' ;;
    patchrev)
      case "$c" in [0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f][0-9a-f]*) ;; *) gk_fail "$LIST: patchrev of '$a' needs <repo>|<hex rev>"; exit 2 ;; esac
      if [ -z "$b" ]; then gk_fail "$LIST: patchrev of '$a' needs <repo>|<hex rev>"; exit 2; fi
      patchrevs[$a]+="$b $c"$'\n' ;;
    *) gk_fail "$LIST: unknown line kind '$kind'"; exit 2 ;;
  esac
done < <(grep -v '^[[:space:]]*#' "$LIST" | grep -v '^[[:space:]]*$')

for s in ${only//,/ }; do
  case " ${names[*]} " in *" $s "*) ;; *) gk_fail "unknown suite '$s' (suites: ${names[*]})"; exit 2 ;; esac
done
selected() { [ -z "$only" ] || case ",$only," in *",$1,"*) return 0 ;; *) return 1 ;; esac; }

if [ $list_only = 1 ]; then
  for n in "${names[@]}"; do
    printf '%-16s %s %s  [%s]\n' "$n" "${url[$n]}" "${rev[$n]}" "${targs[$n]}"
    while IFS= read -r t; do [ -n "$t" ] && printf '%-16s   skip: %s\n' "" "$t"; done <<< "${skips[$n]:-}"
  done
  exit 0
fi

mkdir -p "$LOG_DIR"

# Shallow fetch of the pinned rev into $2 (reused when HEAD is already the rev).
fetch_suite() { # name
  local n="$1" d="$DEPS_DIR/$1" head
  if [ ! -d "$d/.git" ]; then
    mkdir -p "$d" && git -C "$d" init -q && git -C "$d" remote add origin "${url[$n]}" || return 1
  fi
  git -C "$d" remote set-url origin "${url[$n]}"
  head="$(git -C "$d" rev-parse -q --verify HEAD 2>/dev/null || true)"
  if [ "$head" != "${rev[$n]}" ]; then
    git -C "$d" fetch -q --depth 1 origin "${rev[$n]}" || return 1
    git -C "$d" checkout -q -f "${rev[$n]}" || return 1
    git -C "$d" clean -q -fdx -e target || true
  fi
}

# tokio repo (tokio-util, tokio-stream): this tag's root Cargo.toml lists every tokio crate as a workspace
# member and patches `tokio`/`tokio-macros` to the repo's own sources, which would test the real tokio.
# Rewritten from the committed file on every run (idempotent): members = the two crates under test, and
# the two patch lines point at the shim. tokio-test, tokio-stream and tokio-util keep their repo paths.
prep_tokio_repo() { # dir
  local d="$1"
  git -C "$d" show HEAD:Cargo.toml | awk -v shim="$SHIM" -v macros="$SHIM_MACROS" '
    /^members = \[/ { print "members = [\"tokio-stream\", \"tokio-util\", \"tokio-test\"]"; skip = 1; next }
    skip { if ($0 ~ /^\]/) skip = 0; next }
    /^tokio = \{ path/ { print "tokio = { path = \"" shim "\" }"; next }
    /^tokio-macros = \{ path/ { print "tokio-macros = { path = \"" macros "\" }"; next }
    { print }' > "$d/Cargo.toml.gk" && mv "$d/Cargo.toml.gk" "$d/Cargo.toml"
  grep -q "path = \"$SHIM\"" "$d/Cargo.toml" || { gk_fail "tokio repo root manifest: patch rewrite did not apply"; return 1; }
}

# The one-tokio assertion. Prints what it found; returns 1 unless exactly one `tokio` (the shim) is resolved.
assert_one_tokio() { # workdir, cargo args...
  local wd="$1"; shift
  (cd "$wd" && cargo "$@" metadata --format-version 1 --manifest-path Cargo.toml 2>>"$LOG") |
    python3 -I -c '
import json, os, sys
shim, macros = sys.argv[1:3]
m = json.load(sys.stdin)
bad = False
for name, want, required in (("tokio", shim, True), ("tokio-macros", macros, False)):
    pk = [p for p in m["packages"] if p["name"] == name]
    paths = [os.path.realpath(p["manifest_path"]) for p in pk]
    print("%s: %d package(s): %s" % (name, len(pk), ", ".join("%s %s (%s)" % (p["version"], q, p["source"] or "path") for p, q in zip(pk, paths)) or "-"))
    if len(pk) > 1 or (required and not pk) or any(q != os.path.realpath(os.path.join(want, "Cargo.toml")) for q in paths):
        bad = True
sys.exit(1 if bad else 0)' "$SHIM" "$SHIM_MACROS"
}

declare -A res=() counts=() failing=() hung=()

sum_results() { # logfile -> "passed failed ignored"
  awk '/^test result:/ { for (i = 1; i <= NF; i++) { if ($i ~ /^passed;?$/) p += $(i-1); if ($i ~ /^failed;?$/) f += $(i-1); if ($i ~ /^ignored;?$/) g += $(i-1) } }
       END { print p + 0, f + 0, g + 0 }' "$1"
}

# Phase 1 (outside the lock): fetch, redirect, one-tokio assertion, build.
build_suite() { # name
  local n="$1" d="$DEPS_DIR/$1" wd cfg
  LOG="$LOG_DIR/$n.build.log"; : > "$LOG"
  gk_step "suite $n (${rev[$n]:0:12})"
  fetch_suite "$n" >>"$LOG" 2>&1 || { gk_fail "$n: fetch failed (see $LOG)"; res[$n]="FAIL fetch"; return 1; }
  case "${url[$n]}" in *tokio-rs/tokio*) prep_tokio_repo "$d" >>"$LOG" 2>&1 || { res[$n]="FAIL prep"; return 1; } ;; esac
  wd="$d/${wdir[$n]}"
  # The clone sits inside this repository's directory tree: a manifest without a [workspace] table would
  # find our root workspace and be rejected as a non-member. Single-package suites get an empty table
  # (idempotent; the checkout above restores the manifest when the rev changes).
  if ! grep -q '^\[workspace' "$wd/Cargo.toml"; then printf '\n[workspace]\n' >> "$wd/Cargo.toml"; fi
  # patchrev| lines: the suite's own [patch.crates-io] git entries of <repo> (csatrio/<repo>) get <rev>, so the
  # suite runs against the dependency rev salvo ships. Idempotent; a rev change of the suite restores the file.
  local pr_r pr_v
  while read -r pr_r pr_v; do
    [ -n "$pr_r" ] || continue
    sed -i -E "/^\[patch/,\$ s#(csatrio/$pr_r\"[^}]*rev = \")[0-9a-f]+#\1$pr_v#" "$wd/Cargo.toml"
    grep -q "csatrio/$pr_r\".*rev = \"$pr_v\"" "$wd/Cargo.toml" || { gk_fail "$n: patchrev $pr_r $pr_v did not apply to $wd/Cargo.toml"; res[$n]="FAIL patchrev"; return 1; }
  done <<< "${patchrevs[$n]:-}"
  # crates.io dependents: cargo's --config [patch] (no manifest edit). Tokio-repo suites: the rewritten root manifest.
  cfg=(--config "patch.crates-io.tokio.path=\"$SHIM\"" --config "patch.crates-io.tokio-macros.path=\"$SHIM_MACROS\"")
  export CARGO_TARGET_DIR="$d/target"

  # A committed Cargo.lock that pins registry tokio keeps the patch unused (and `cargo update -p tokio`
  # prefers the registry 1.54.1 over the equal-precedence shim 1.54.1+gk.1), so the clone resolves fresh,
  # as salvo does. Clone-local; a rev change restores the file with the checkout.
  rm -f "$wd/Cargo.lock"

  if out="$(assert_one_tokio "$wd" "${cfg[@]}")"; then
    gk_ok "$n: one tokio: $(printf '%s' "$out" | tr '\n' ';')"
  else
    gk_fail "$n: one-tokio assertion: $(printf '%s' "$out" | tr '\n' ';')"
    res[$n]="FAIL one-tokio ($(printf '%s' "$out" | tr '\n' ' '))"; return 1
  fi

  # lockpin| lines: hold a transitive dependency at the version the suite's tests were written for
  # (the fresh resolve above floats it, e.g. hyper 1.13.0 breaks two hyper-util pr184 tests).
  local lp_c lp_v
  while read -r lp_c lp_v; do
    [ -n "$lp_c" ] || continue
    if ! (cd "$wd" && cargo "${cfg[@]}" update -p "$lp_c" --precise "$lp_v") >>"$LOG" 2>&1; then
      gk_fail "$n: cannot pin $lp_c to $lp_v"; res[$n]="FAIL lockpin"; return 1
    fi
  done <<< "${lockpins[$n]:-}"

  # shellcheck disable=SC2206  # args are whitespace separated by definition
  local a=(${targs[$n]})
  gk_info "$n: building tests (-j $JOBS), log $LOG"
  if ! (cd "$wd" && cargo "${cfg[@]}" test -j "$JOBS" --no-run --no-fail-fast "${a[@]}") >>"$LOG" 2>&1; then
    gk_fail "$n: does not compile against the shim"
    grep -E '^error' -A4 "$LOG" | head -n 40 >&2
    res[$n]="FAIL compile"; return 1
  fi
  gk_ok "$n: compiled"
  res[$n]=built
}

# Phase 2 (under the test lock): run the built tests.
run_suite() { # name
  local n="$1" d="$DEPS_DIR/$1" wd cfg skipargs docskips t slow run_rc=0
  wd="$d/${wdir[$n]}"
  cfg=(--config "patch.crates-io.tokio.path=\"$SHIM\"" --config "patch.crates-io.tokio-macros.path=\"$SHIM_MACROS\"")
  export CARGO_TARGET_DIR="$d/target"
  # shellcheck disable=SC2206
  local a=(${targs[$n]})
  gk_step "run $n"
  # Skips: exact libtest names for lib/bins/tests; `doc:<substring>` for doctests (cargo hands doctest
  # arguments to rustdoc split at whitespace, so a doctest name "x.rs - f (line 9)" cannot be given exactly).
  skipargs=(); docskips=()
  while IFS= read -r t; do
    [ -z "$t" ] && continue
    case "$t" in doc:*) docskips+=(--skip "${t#doc:}") ;; *) skipargs+=(--skip "$t") ;; esac
  done <<< "${skips[$n]:-}"
  local tlog="$LOG_DIR/$n.test.log"; : > "$tlog"
  # shellcheck disable=SC2317  # called through gk_with_lock
  run_tests() {
    local rc=0
    (cd "$wd" && timeout "$TIMEOUT" cargo "${cfg[@]}" --config "target.$HOST_TRIPLE.runner=[\"timeout\",\"-k\",\"10\",\"$BIN_TIMEOUT\"]" test -j "$JOBS" --lib --bins --tests --no-fail-fast "${a[@]}" -- --exact "${skipargs[@]}") >"$tlog" 2>&1 || rc=$?
    # doctests (no runner: they are bounded by the suite timeout); a package without a lib has none
    (cd "$wd" && timeout "$TIMEOUT" cargo "${cfg[@]}" test -j "$JOBS" --doc --no-fail-fast "${a[@]}" -- "${docskips[@]}") >"$tlog.doc" 2>&1
    local drc=$?
    cat "$tlog.doc" >>"$tlog"; rm -f "$tlog.doc"
    if [ "$drc" != 0 ] && grep -q 'no library targets found' "$tlog"; then drc=0; fi
    [ "$rc" = 0 ] && rc="$drc"
    return "$rc"
  }
  gk_with_lock "deps-suites: $n tests (in $d)" run_tests || run_rc=$?
  local p f i
  read -r p f i < <(sum_results "$tlog")
  counts[$n]="$p passed, $f failed, $i ignored"
  failing[$n]="$(grep -E '^test .* \.\.\. FAILED$' "$tlog" | sed -E 's/^test (.*) \.\.\. FAILED$/\1/' | sort -u | tr '\n' ' ')"
  hung[$n]="$(grep -E 'exit status: 124' "$tlog" | sed -E 's/.*timeout.* ([^ ]+\/deps\/[^ ]+)`.*/\1/;s/.*\/deps\///' | sort -u | tr '\n' ' ')"
  slow="$(grep -E 'has been running for over' "$tlog" | sed -E 's/^test (.*) has been.*/\1/' | sort -u | tr '\n' ' ')"
  [ -n "$slow" ] && hung[$n]+="(tests running > 60 s: $slow)"
  [ -n "${hung[$n]}" ] && gk_fail "$n: test binaries hit the ${BIN_TIMEOUT}s timeout (hang): ${hung[$n]}"
  if [ "$run_rc" = 124 ]; then
    res[$n]="FAIL timeout (${TIMEOUT}s)"
    gk_fail "$n: timed out; long runners: $(grep -E 'has been running for over' "$tlog" | sed -E 's/^test (.*) has been.*/\1/' | sort -u | tr '\n' ' ')"
    return 1
  fi
  if [ "$run_rc" != 0 ] || [ "$f" != 0 ]; then
    res[$n]="FAIL tests"; gk_fail "$n: ${counts[$n]} (log $tlog)"; return 1
  fi
  if [ "$p" = 0 ]; then res[$n]="FAIL no tests ran"; gk_fail "$n: no tests ran"; return 1; fi
  if [ "$p" -lt "${minpass[$n]:-0}" ]; then
    res[$n]="FAIL too few"; gk_fail "$n: $p passed, fewer than the recorded minimum ${minpass[$n]} (min| line in $LIST)"; return 1
  fi
  res[$n]="pass"; gk_ok "$n: ${counts[$n]}"
}

rc=0
for n in "${names[@]}"; do
  selected "$n" || continue
  build_suite "$n" || rc=1
done
for n in "${names[@]}"; do
  selected "$n" || continue
  [ "${res[$n]:-}" = built ] && { run_suite "$n" || rc=1; }
done

gk_step "deps-suites summary"
for n in "${names[@]}"; do
  selected "$n" || continue
  printf '  %-16s %-14s %s\n' "$n" "${res[$n]:-not run}" "${counts[$n]:-}" >&2
  [ -n "${failing[$n]:-}" ] && printf '  %-16s   failing: %s\n' "" "${failing[$n]}" >&2
  [ -n "${hung[$n]:-}" ] && printf '  %-16s   hung (timeout): %s\n' "" "${hung[$n]}" >&2
done
if [ $rc = 0 ]; then gk_info "all dependency suites passed"; else gk_info "DEPENDENCY SUITES FAILED (logs: $LOG_DIR)"; fi
exit $rc
