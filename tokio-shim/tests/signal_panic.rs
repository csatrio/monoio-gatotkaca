//! Adapted from tokio 1.54.1 tests/signal_panic.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: none.
//! Skipped: none. Ignored: `signal_panic_caller` (known difference, README signal row).
#![warn(rust_2018_idioms)]
#![cfg(feature = "full")]
#![cfg(unix)]
#![cfg(panic = "unwind")]
#![cfg(not(miri))] // No `sigaction` on Miri.

use std::error::Error;
use tokio::runtime::Builder;
use tokio::signal::unix::{signal, SignalKind};

mod support {
    pub mod panic;
}
use support::panic::test_panic;

#[test]
#[ignore = "gk: known difference: signal() works with or without enable_all, from any thread (README, signal row); tokio panics without a signal driver"]
fn signal_panic_caller() -> Result<(), Box<dyn Error>> {
    let panic_location_file = test_panic(|| {
        let rt = Builder::new_current_thread().build().unwrap();

        rt.block_on(async {
            let kind = SignalKind::from_raw(-1);
            let _ = signal(kind);
        });
    });

    // The panic location should be in this file
    assert_eq!(&panic_location_file.unwrap(), file!());

    Ok(())
}
