//! adapted from tokio 1.54.1 tests/signal_ctrl_c.rs (MIT, Copyright (c) Tokio Contributors).
//! gk: `tokio_test::assert_ok!` is a local macro (the shim has no tokio-test dependency); the `#![cfg(feature = "full")]`
//! gate is the `required-features` of the `[[test]]` entry. No test skipped.
#![warn(rust_2018_idioms)]
// gk: gated by required-features in Cargo.toml
#![cfg(unix)]
#![cfg(not(miri))] // No `sigaction` on Miri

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

use tokio::signal;

#[tokio::test]
async fn ctrl_c() {
    let ctrl_c = signal::ctrl_c();

    tokio::spawn(async {
        send_signal(libc::SIGINT);
    });

    assert_ok!(ctrl_c.await);
}
