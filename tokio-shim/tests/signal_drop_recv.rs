//! adapted from tokio 1.54.1 tests/signal_drop_recv.rs (MIT, Copyright (c) Tokio Contributors).
//! gk: the `#![cfg(feature = "full")]` gate is the `required-features` of the `[[test]]` entry. No test skipped.
#![warn(rust_2018_idioms)]
// gk: gated by required-features in Cargo.toml
#![cfg(unix)]
#![cfg(not(miri))] // No `sigaction` in Miri.

mod support {
    pub mod signal;
}
use support::signal::send_signal;

use tokio::signal::unix::{signal, SignalKind};

#[tokio::test]
async fn drop_then_get_a_signal() {
    let kind = SignalKind::user_defined1();
    let sig = signal(kind).expect("failed to create first signal");
    drop(sig);

    send_signal(libc::SIGUSR1);
    let mut sig = signal(kind).expect("failed to create second signal");

    let _ = sig.recv().await;
}
