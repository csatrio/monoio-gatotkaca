//! Adapted from tokio 1.54.1 tests/signal_no_rt.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: none.
//! Skipped: none. Ignored: `no_runtime_panics_creating_signals` (known difference, README signal row).
#![warn(rust_2018_idioms)]
#![cfg(feature = "full")]
#![cfg(unix)]
#![cfg(not(miri))] // No `sigaction` on Miri.

use tokio::signal::unix::{signal, SignalKind};

#[cfg_attr(target_os = "wasi", ignore = "Wasi does not support panic recovery")]
#[test]
#[should_panic]
#[ignore = "gk: known difference: signal() works outside a runtime (README, signal row)"]
fn no_runtime_panics_creating_signals() {
    let _ = signal(SignalKind::hangup());
}
