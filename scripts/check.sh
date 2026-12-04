#!/usr/bin/env bash
# Local checks required before every merge to main (no CI in this fork). See AGENTS.md.
#   scripts/check.sh [--only a,b] [--skip a,b] [--fail-fast] [--zc] [--deps] [--tag] [-- <cargo test args>]
# Steps: kernel fmt clippy test loom-miri tree dyn shim subset [zc] [deps] [strace]. Needs Linux >= 6.13
# with the `tls` module (kTLS) and io_uring. `test` and `loom-miri` take /tmp/test.lock (wait while
# another run holds it). `--zc` also runs the zero-copy proof (scripts/zc-check.sh --require); required
# for IO-path changes. `--deps` runs the dependency suites on the shim (scripts/check/deps-suites.sh)
# and the shim's zero-copy proof (scripts/check/strace-zc.sh); `--tag` (before every release or shim
# tag) = `--zc --deps` + `tagver` (tag/version consistency, scripts/check/tag-version.sh).
set -uo pipefail
. "$(dirname "$0")/lib/common.sh"
cd "$GK_ROOT" || exit 1

ALL=(kernel fmt clippy test loom-miri tree dyn shim subset)
only=""; skip=""; fail_fast=0; zc=0; deps=0; tagver=0; passthru=()
while [ $# -gt 0 ]; do
  case "$1" in
    --only) only="$2"; shift 2 ;;
    --skip) skip="$2"; shift 2 ;;
    --fail-fast) fail_fast=1; shift ;;
    --zc) zc=1; shift ;;
    --deps) deps=1; shift ;;
    --tag) zc=1; deps=1; tagver=1; shift ;;
    -h|--help) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    --) shift; passthru=("$@"); break ;;
    *) gk_fail "unknown argument: $1"; exit 2 ;;
  esac
done
# Reject unknown step names (a typo in --only must not end in "all checks passed" with nothing run).
for s in ${only//,/ } ${skip//,/ }; do
  case " ${ALL[*]} zc deps strace tagver " in *" $s "*) ;; *) gk_fail "unknown step '$s' (steps: ${ALL[*]} zc deps strace tagver)"; exit 2 ;; esac
done
case ",$only," in *,zc,*) zc=1 ;; esac
case ",$only," in *,tagver,*) tagver=1 ;; esac
case ",$only," in *,deps,*|*,strace,*) deps=1 ;; esac
[ $zc = 1 ] && ALL+=(zc)
[ $deps = 1 ] && ALL+=(deps strace)
[ $tagver = 1 ] && ALL+=(tagver)

selected() {
  local s="$1"
  if [ -n "$only" ]; then case ",$only," in *",$s,"*) ;; *) return 1 ;; esac; fi
  case ",$skip," in *",$s,"*) return 1 ;; esac
  return 0
}

declare -A result=()
declare -a order=()
run_step() { # name, command...
  local name="$1"; shift
  selected "$name" || { result[$name]=skipped; order+=("$name"); return 0; }
  gk_step "$name"
  order+=("$name")
  local t0=$SECONDS
  if "$@"; then result[$name]="pass ($((SECONDS - t0))s)"; else result[$name]="FAIL ($((SECONDS - t0))s)"; return 1; fi
}

failed=0
step() { run_step "$@" || { failed=1; [ $fail_fast = 1 ] && summary_and_exit; }; }
summary_and_exit() {
  gk_step "summary"
  for s in "${order[@]}"; do printf '  %-10s %s\n' "$s" "${result[$s]}" >&2; done
  if [ $failed = 0 ]; then gk_info "all checks passed"; else gk_info "CHECKS FAILED"; fi
  exit $failed
}

step kernel gk_kernel_requirements
step fmt    "$GK_SCRIPTS_DIR/check/fmt.sh"
step clippy "$GK_SCRIPTS_DIR/check/clippy.sh"
step test   "$GK_SCRIPTS_DIR/check/test.sh" "${passthru[@]}"
step loom-miri "$GK_SCRIPTS_DIR/check/loom-miri.sh"
step tree   "$GK_SCRIPTS_DIR/check/tree-guard.sh"
step dyn    "$GK_SCRIPTS_DIR/check/dyn-guard.sh"
step shim   "$GK_SCRIPTS_DIR/check/shim-build.sh"
step subset "$GK_SCRIPTS_DIR/check/tokio-subset.sh"
[ $zc = 1 ] && step zc "$GK_SCRIPTS_DIR/zc-check.sh" --require
[ $deps = 1 ] && step deps "$GK_SCRIPTS_DIR/check/deps-suites.sh"
[ $deps = 1 ] && step strace "$GK_SCRIPTS_DIR/check/strace-zc.sh"
[ $tagver = 1 ] && step tagver "$GK_SCRIPTS_DIR/check/tag-version.sh"
summary_and_exit
