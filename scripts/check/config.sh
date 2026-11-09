# shellcheck shell=bash
# Per-repository settings for the check scripts (monoio-gatotkaca-zc).

# Cargo features used by clippy, tests and the tree guard (every feature except nightly-only
# `unstable`, which does not compile on stable, and the alternative `tls-rustls-aws-lc-rs` provider).
GK_FEATURES="${GK_FEATURES-metrics,sync,splice,mkdirat,unlinkat,renameat,symlinkat,signal,tls-rustls-ring,tls-native}"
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
GK_SHIM_TEST_FEATURES="${GK_SHIM_TEST_FEATURES:-full,test-util}"
