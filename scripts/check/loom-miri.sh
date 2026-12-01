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
#    SHIM_LOOM_GROUPS are the tokio shim's vendored models (tokio 1.54.1 `sync::tests::loom_*` and
#    `sync::watch::tests`), built the same way with SHIM_LOOM_PKG; SHIM_GK_LOOM_GROUPS are the shim's own
#    models (the `gk::zc` lend registry), built with SHIM_GK_LOOM_PKG; the engine is then a `--cfg loom`
#    dependency (its `loom` is a `cfg(loom)` normal dependency for that). LOOM_MAX_BRANCHES: loom's
#    default (1000) for the engine, 10000 for the shim as in tokio's own loom runs.
# 2. miri: the lib unit tests of the parts without io_uring FFI (nightly + the miri component,
#    CARGO_TARGET_DIR=target/miri). `-Zmiri-disable-isolation`: tests open /dev/null and read the
#    clock. Leaks are reported, except in the modules of MIRI_LEAKY (they leak on purpose), which
#    run with `-Zmiri-ignore-leaks`. The modules of MIRI_TLS_MODULES (split rustls streams over an
#    in-memory transport with a pure-Rust test crypto provider) build with `tls-rustls` on top
#    (MIRI_TLS_PKG). The modules of MIRI_SHIM_MODULES are unit tests of the tokio shim (the zero-copy
#    lend registry `gk::zc` and the vendored tokio unit tests without FFI; MIRI_SHIM_PKG). Every
#    module, of any list, must run at least one test. The modules of MIRI_SEEDED (what runs
#    `adaptif-gatotkaca-utils`' channel and job queue across threads) run again, once per seed of
#    MIRI_SEEDS, with freed addresses handed out again (races of the compare-and-swap-on-an-address
#    kind show only then) and more preemption. No `-Zmiri-strict-provenance`: utils makes pointers
#    again from addresses.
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
  "driver::thread::loom_tests 3 4"
)

SHIM_LOOM_PKG=(-p tokio --features full --lib)
# Same format, plus optional libtest arguments after the minimum. Minimums = the number of `#[test]`s
# in the vendored files (56 + 2). Three models run with one preemption instead of tokio's two: at two,
# `loom_watch::wait_for_test` alone did not finish in 35 min and `loom_mpsc::try_recv` and
# `loom_rwlock::concurrent_read_write` took several minutes each (workstation, 2026-11-21).
SHIM_LOOM_GROUPS=(
  "sync::tests::loom_ 2 53 --skip loom_watch::wait_for_test --skip loom_mpsc::try_recv --skip loom_rwlock::concurrent_read_write"
  "sync::tests::loom_watch::wait_for_test 1 3 sync::tests::loom_mpsc::try_recv sync::tests::loom_rwlock::concurrent_read_write --exact"
  "sync::watch::tests 2 2"
)
# The shim's own models, which need its `gk` feature: the lend registry of `gk::zc` (#1497; the
# loom build compiles only `gk/zc/lent.rs` of it, `crate::net` is left out under loom).
SHIM_GK_LOOM_PKG=(-p tokio --features "full,gk" --lib)
SHIM_GK_LOOM_GROUPS=(
  "gk::zc::lent::loom_tests 3 5"
)

# Lib test modules miri runs (a filter each; every one must run at least one test).
# driver::gk_arena, driver::thread and the event channel run their `miri_tests` (the arena, the
# channel over it, and the two sleep protocols over that channel without a ring, lost wakeups
# included: a deadlock report). Of driver::gk_arena::tests, those without a ring that are quick
# enough; the rest need a ring or minutes (many_threads_and_leftovers_are_dropped: about 4 min).
# Left out (io_uring or other FFI miri cannot run): driver::fixed_buf, driver::buf_ring, time::deadline, blocking::tests (io_uring_setup),
# multi_thread::steer (getifaddrs), the msghdr_pool probe test.
MIRI_MODULES=(
  utils::slab utils::linked_list utils::spin_lock utils::rand utils::gk_rc
  buf::vec_wrapper
  driver::msghdr_pool::tests::free_list driver::uring::lifecycle
  driver::gk_arena::miri_tests driver::msg_ring::event_channel::miri_tests
  driver::thread::miri_tests
  driver::gk_arena::tests::reuses_freed_blocks driver::gk_arena::tests::grows_by_segments
  driver::gk_arena::tests::large_block driver::gk_arena::tests::concurrent_allocate_and_free
  driver::gk_arena::tests::sender_outlives
  driver::op::send:: driver::chain
  blocking::queue blocking::mpmc blocking::idle
  io::ready io::interest io::util::split io::util::prefixed_io time::driver::wheel
  task::owned scheduler::tests
)
# Rerun over MIRI_SEEDS seeds with forced address reuse (see the header).
MIRI_SEEDED=(
  driver::gk_arena::miri_tests driver::msg_ring::event_channel::miri_tests
  driver::thread::miri_tests blocking::mpmc
)
MIRI_SEEDS="${MIRI_SEEDS:-8}"
MIRI_SEEDED_FLAGS="-Zmiri-disable-isolation -Zmiri-address-reuse-rate=1.0 -Zmiri-preemption-rate=0.1"
# Modules that leak on purpose (a handle in driver::shared_fd, `Box::leak` for 'static buffers in
# buf::io_buf): run with -Zmiri-ignore-leaks.
MIRI_LEAKY=(driver::shared_fd buf::io_buf)
# Modules that need the rustls TLS layer (no crypto provider feature: the tests bring their own).
MIRI_TLS_PKG=(-p adaptif-gatotkaca-monoio --features "sync,tls-rustls" --lib)
MIRI_TLS_MODULES=(tls::rustls::stream::split_tests)
# Unit tests of the tokio shim without io_uring FFI: the lend registry of `gk::zc` (Z1) and the vendored
# tokio unit tests (sync, io::util, util, future, signal's ReusableBoxFuture, the engine Ready/Interest
# mapping). Left out: tests that build a runtime (io_uring_setup: `sync::tests::notify::watch_test`,
# `util::idle_notified_set`), sockets and signal handlers (`net::sys`, `signal::unix`,
# `signal::registry`); `io::stdio_common` is `cfg_attr(miri, ignore)` upstream.
MIRI_SHIM_PKG=(-p tokio --no-default-features --features "full,gk" --lib)
MIRI_SHIM_MODULES=(
  gk::zc::tests gk::fixed::tests
  future::maybe_done io::engine io::util:: signal::reusable_box
  sync::broadcast sync::mpsc:: sync::mutex sync::rwlock sync::semaphore::
  sync::tests::atomic_waker sync::tests::notify::notify_ sync::tests::semaphore_batch
  util::linked_list util::memchr util::rand
)

# The "N passed" of the last libtest summary in a log.
passed() { awk '/^test result:/ { for (i=1;i<=NF;i++) if ($i ~ /^passed;?$/) n=$(i-1) } END { print n+0 }' "$1"; }

# <LOOM_MAX_BRANCHES> <package args...> -- <groups...>
run_loom_groups() {
  local rc=0 g filter pre min extra log n pkg=() branches="$1"
  shift
  while [ "$1" != -- ]; do pkg+=("$1"); shift; done
  shift
  for g in "$@"; do
    read -r filter pre min extra <<<"$g"
    log="$(mktemp)"
    gk_info "loom: $filter $extra (LOOM_MAX_PREEMPTIONS=$pre; ${pkg[*]})"
    # $extra unquoted on purpose: libtest arguments, none with a space.
    # shellcheck disable=SC2086  # $extra: several libtest arguments, split on purpose
    RUSTFLAGS="--cfg loom -C debug-assertions -C overflow-checks" LOOM_MAX_PREEMPTIONS="$pre" LOOM_MAX_BRANCHES="$branches" \
      CARGO_TARGET_DIR="$GK_ROOT/target/loom" \
      cargo test "${pkg[@]}" --release -- "$filter" $extra 2>&1 | tee "$log"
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

run_loom() {
  local rc=0
  run_loom_groups 1000 "${PKG[@]}" -- "${LOOM_GROUPS[@]}" || rc=1
  run_loom_groups 10000 "${SHIM_LOOM_PKG[@]}" -- "${SHIM_LOOM_GROUPS[@]}" || rc=1
  run_loom_groups 10000 "${SHIM_GK_LOOM_PKG[@]}" -- "${SHIM_GK_LOOM_GROUPS[@]}" || rc=1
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
  local seed
  for m in "${MIRI_SEEDED[@]}"; do
    gk_info "miri: $m ($MIRI_SEEDS seeds; $MIRI_SEEDED_FLAGS)"
    for ((seed = 0; seed < MIRI_SEEDS; seed++)); do
      log="$(mktemp)"
      if ! MIRIFLAGS="$MIRI_SEEDED_FLAGS -Zmiri-seed=$seed" CARGO_TARGET_DIR="$GK_ROOT/target/miri" \
        cargo +nightly miri test "${PKG[@]}" -- "$m" >"$log" 2>&1 || [ "$(passed "$log")" -lt 1 ]; then
        cat "$log"; gk_fail "miri: $m (seed $seed)"; rc=1; rm -f "$log"; break
      fi
      rm -f "$log"
    done
    [ "$seed" = "$MIRI_SEEDS" ] && gk_ok "miri: $m ($MIRI_SEEDS seeds)"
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
