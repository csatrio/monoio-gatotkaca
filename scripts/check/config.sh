# shellcheck shell=bash
# shellcheck disable=SC2034  # the settings are read by the scripts that source this file
# Per-repository settings for the check scripts (monoio-gatotkaca-zc).

# Cargo features used by clippy, tests and the tree guard: every feature of the engine that builds on
# stable (checked: `cargo check --workspace` with each added on top of the list). Left out on purpose:
#   unstable              nightly-only, does not compile on stable;
#   tls-rustls-ring       alternative crypto provider to tls-rustls-aws-lc-rs (pick one).
#   test-util is IN the list: monoio/tests/time_pause.rs and time/clock.rs unit tests need it.
# Not listed because they are implied or default: async-cancel, macros, utils (default), tls-rustls,
# min-kernel-6-1 and 6-7 (implied by min-kernel-6-13).
GK_FEATURES="${GK_FEATURES-metrics,sync,splice,mkdirat,unlinkat,renameat,symlinkat,signal,signal-termination,zero-copy,udp-zc,debug,min-kernel-6-13,tls-rustls-aws-lc-rs,ktls,test-util}"
GK_FEATURE_ARGS=(); [ -n "$GK_FEATURES" ] && GK_FEATURE_ARGS=(--features "$GK_FEATURES")

# Extra arguments for `cargo test` (after the workspace flags).
GK_TEST_EXTRA=()

# Crates that must not appear in the dependency tree (any dependency kind, all targets).
GK_FORBIDDEN_CRATES=(tower-service native-tls tokio-native-tls hyper-tls openssl openssl-sys openssl-src boring boring-sys)
# Other async runtimes (the engine itself is the runtime here; salvo uses the tokio shim).
GK_FORBIDDEN_RUNTIMES=(async-std smol glommio tokio-uring actix-rt)

# Violation ids tolerated for now (kept in scripts/check/tree-guard.known).
GK_TREE_KNOWN_FILE="${GK_TREE_KNOWN_FILE:-$GK_SCRIPTS_DIR/check/tree-guard.known}"

# Features for the `tokio` shim's own test run (scripts/check/test.sh runs it after the workspace tests).
# gk-ktls: tests/gk_ktls.rs (`tokio::gk::ktls`); gk-udp-zc: tests/gk_udp_zc.rs (`tokio::gk::udp_zc`);
# gk-metrics: tests/gk_zc.rs (`tokio::gk::zc::zc_stats`).
GK_SHIM_TEST_FEATURES="${GK_SHIM_TEST_FEATURES:-full,test-util,gk,gk-ktls,gk-udp-zc,gk-metrics}"

# tokio test subset (scripts/check/tokio-subset.sh): upstream files listed in tokio-shim-tests/SKIPPED.md and
# `#[ignore]`d tests in the ported files. Both may only shrink: lower them when you port or un-ignore.
# SH-VALIDATE part 2 raised the ignored count once (74 -> 83): porting 8 skipped rt_*/clock files brought
# their known-difference #[ignore]s (block_in_place, worker_index, RLIMIT_NPROC) where the whole file was skipped.
# SH-VALIDATE coop_budget: +1 ignore (coop_budget_udp_send_recv, yield_now run-queue difference), 83 -> 84.
GK_TOKIO_SKIPPED_MAX="${GK_TOKIO_SKIPPED_MAX:-48}"
GK_TOKIO_IGNORED_MAX="${GK_TOKIO_IGNORED_MAX:-78}"
