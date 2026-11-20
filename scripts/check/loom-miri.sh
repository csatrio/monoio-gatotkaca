#!/usr/bin/env bash
# The engine's concurrency models and miri (fork/01 E16), under the machine-wide test lock.
#
# 1. loom: every `*::loom_tests` module, built with `--cfg loom` in release mode
#    (CARGO_TARGET_DIR=target/loom), one cargo run per group so each gets its own
#    LOOM_MAX_PREEMPTIONS. A group that runs fewer tests than listed fails: a cfg or feature slip
#    must not turn a model into a silent "0 passed".
#    Release with debug assertions and overflow checks on: the models rely on the code's own
#    `debug_assert!`s (state transitions, ref-count underflow, wheel invariants).
#    Only `--lib` (the lib's test build): loom is a dev-dependency, so the plain lib build (and with
#    it the integration tests) does not compile under `--cfg loom`. Unfiltered, some non-model
#    tests fail under loom (std threads outside a model, op sizes with loom's larger `Arc`).
# 2. miri: the lib unit tests of the parts without io_uring FFI (nightly + the miri component,
#    CARGO_TARGET_DIR=target/miri). `-Zmiri-disable-isolation`: tests open /dev/null and read the
#    clock. Leaks are reported, except in the modules of MIRI_LEAKY (they leak on purpose), which
#    run with `-Zmiri-ignore-leaks`. The modules of MIRI_TLS_MODULES (split rustls streams over an
#    in-memory transport with a pure-Rust test crypto provider) build with `tls-rustls` on top
#    (MIRI_TLS_PKG). The modules of MIRI_SHIM_MODULES are unit tests of the tokio shim (the zero-copy
#    lend registry, `gk::zc`; MIRI_SHIM_PKG). Every module, of any list, must run at least one test.
#
#   scripts/check/loom-miri.sh [loom|miri]      # both by default
set -uo pipefail
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 1
gk_need cargo "install rustup + stable toolchain" || exit 1

PKG=(-p adaptif-gatotkaca-monoio --features sync --lib)

# <test-name filter> <LOOM_MAX_PREEMPTIONS> <minimum number of tests>
LOOM_GROUPS=(
  "task::loom_tests 3 15"
  "blocking::loom_tests 2 4"
  "utils::spin_lock::loom_tests 2 2"
  "time::driver::loom_tests 3 11"
  "driver::readiness::loom_tests 3 11"
  "driver::shared_fd::loom_tests 3 4"
)

# Lib test modules miri runs (a filter each; every one must run at least one test).
# Left out (io_uring or other FFI miri cannot run): driver::gk_arena (shared mmap),
# driver::fixed_buf, driver::buf_ring, time::deadline, blocking::tests (io_uring_setup),
# multi_thread::steer (getifaddrs), the msghdr_pool probe test.
MIRI_MODULES=(
  utils::slab utils::linked_list utils::spin_lock utils::rand utils::gk_rc
  buf::vec_wrapper
  driver::msghdr_pool::tests::free_list driver::uring::lifecycle
  driver::op::send:: driver::chain
  blocking::queue blocking::mpmc blocking::idle
  io::ready io::interest io::util::split io::util::prefixed_io time::driver::wheel
  task::owned
)
# Modules that leak on purpose (a handle in driver::shared_fd, `Box::leak` for 'static buffers in
# buf::io_buf): run with -Zmiri-ignore-leaks.
MIRI_LEAKY=(driver::shared_fd buf::io_buf)
# Modules that need the rustls TLS layer (no crypto provider feature: the tests bring their own).
MIRI_TLS_PKG=(-p adaptif-gatotkaca-monoio --features sync,tls-rustls --lib)
MIRI_TLS_MODULES=(tls::rustls::stream::split_tests)
# Unit tests of the tokio shim without io_uring FFI (the lend registry of `gk::zc`, Z1).
MIRI_SHIM_PKG=(-p tokio --no-default-features --features gk,net --lib)
MIRI_SHIM_MODULES=(gk::zc::tests)

# The "N passed" of the last libtest summary in a log.
passed() { awk '/^test result:/ { for (i=1;i<=NF;i++) if ($i ~ /^passed;?$/) n=$(i-1) } END { print n+0 }' "$1"; }

run_loom() {
  local rc=0 g filter pre min log n
  for g in "${LOOM_GROUPS[@]}"; do
    read -r filter pre min <<<"$g"
    log="$(mktemp)"
    gk_info "loom: $filter (LOOM_MAX_PREEMPTIONS=$pre)"
    RUSTFLAGS="--cfg loom -C debug-assertions -C overflow-checks" LOOM_MAX_PREEMPTIONS="$pre" CARGO_TARGET_DIR="$GK_ROOT/target/loom" \
      cargo test "${PKG[@]}" --release -- "$filter" 2>&1 | tee "$log"
    if [ "${PIPESTATUS[0]}" != 0 ]; then
      gk_fail "loom: $filter"; rc=1
    else
      n="$(passed "$log")"
      if [ "$n" -lt "$min" ]; then gk_fail "loom: $filter ran $n tests (expected >= $min)"; rc=1
      else gk_ok "loom: $filter ($n tests)"; fi
    fi
    rm -f "$log"
  done
  return $rc
}

run_miri() {
  if ! cargo +nightly miri --version >/dev/null 2>&1; then
    gk_fail "miri missing: rustup toolchain install nightly && rustup +nightly component add miri"
    return 1
  fi
  local rc=0 m log n flags pkg
  for m in "${MIRI_MODULES[@]}" "${MIRI_LEAKY[@]}" "${MIRI_TLS_MODULES[@]}" "${MIRI_SHIM_MODULES[@]}"; do
    log="$(mktemp)"
    flags="-Zmiri-disable-isolation"
    case " ${MIRI_LEAKY[*]} " in *" $m "*) flags+=" -Zmiri-ignore-leaks" ;; esac
    pkg=("${PKG[@]}")
    case " ${MIRI_TLS_MODULES[*]} " in *" $m "*) pkg=("${MIRI_TLS_PKG[@]}") ;; esac
    case " ${MIRI_SHIM_MODULES[*]} " in *" $m "*) pkg=("${MIRI_SHIM_PKG[@]}") ;; esac
    gk_info "miri: $m ($flags; ${pkg[*]})"
    MIRIFLAGS="${MIRIFLAGS:-$flags}" \
      CARGO_TARGET_DIR="$GK_ROOT/target/miri" \
      cargo +nightly miri test "${pkg[@]}" -- "$m" 2>&1 | tee "$log"
    if [ "${PIPESTATUS[0]}" != 0 ]; then
      gk_fail "miri: $m"; rc=1
    else
      n="$(passed "$log")"
      if [ "$n" -lt 1 ]; then gk_fail "miri: $m ran no test"; rc=1; else gk_ok "miri: $m ($n tests)"; fi
    fi
    rm -f "$log"
  done
  return $rc
}

run_all() {
  local rc=0
  case "${1:-all}" in
    loom) run_loom || rc=1 ;;
    miri) run_miri || rc=1 ;;
    all) run_loom || rc=1; run_miri || rc=1 ;;
    *) gk_fail "unknown part '$1' (loom|miri)"; return 2 ;;
  esac
  return $rc
}

gk_with_lock "loom models + miri (in $GK_ROOT)" run_all "$@"
