//! adapted from tokio 1.54.1 tests/signal_usr1.rs (MIT, Copyright (c) Tokio Contributors).
//! gk: `tokio_test::assert_ok!` is a local macro (the shim has no tokio-test dependency); the `#![cfg(feature = "full")]`
//! gate is the `required-features` of the `[[test]]` entry. No test skipped.
#![warn(rust_2018_idioms)]
// gk: gated by required-features in Cargo.toml
#![cfg(unix)]
#![cfg(not(miri))] // No `sigaction` in Miri.

// gk: local stand-in for `tokio_test::assert_ok!` (the shim has no tokio-test dependency)
macro_rules! assert_ok {
    ($e:expr) => {
        match $e {
            Ok(v) => v,
            Err(e) => panic!("assertion failed, expected Ok(..), got Err({:?})", e),
        }
    };
    ($e:expr, $($arg:tt)+) => {
        match $e {
            Ok(v) => v,
            Err(e) => panic!("{}: {:?}", format_args!($($arg)+), e),
        }
    };
}

mod support {
    pub mod signal;
}
use support::signal::send_signal;

use tokio::signal::unix::{signal, SignalKind};

#[tokio::test]
async fn signal_usr1() {
    let mut signal = assert_ok!(
        signal(SignalKind::user_defined1()),
        "failed to create signal"
    );

    send_signal(libc::SIGUSR1);

    signal.recv().await;
}
