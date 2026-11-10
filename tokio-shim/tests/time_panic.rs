//! Panic locations of the time API, adapted from tokio 1.54.1 tests/time_panic.rs
//! (MIT, Copyright (c) Tokio Contributors).
//!
//! Adapted: `pause_panic_caller` calls `pause()` twice as upstream; in the shim the first call already
//! panics (no virtual clock, E5) and its `#[track_caller]` location must still be this file.
//! `resume_panic_caller` likewise (the panic is the "needs the engine's virtual clock" one).
//!
//! Adapted: the closure that captures a `Runtime` is wrapped in `AssertUnwindSafe` (the engine's
//! `Runtime` is not `RefUnwindSafe`; tokio's is `UnwindSafe`).
//!
//! Skipped:
//! - `timeout_panic_caller`, `timeout_at_panic_caller`: a runtime built without `enable_time` has no
//!   timer in tokio; in the shim `enable_time` is accepted and ignored (timers are always on), so
//!   nothing panics.
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "time",
    feature = "test-util"
))]
#![cfg(panic = "unwind")]

use std::error::Error;
use std::panic::AssertUnwindSafe;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use tokio::time::{self, interval, interval_at, Instant};

mod support {
    pub mod panic;
}
use support::panic::test_panic;

fn rt_combinations() -> Vec<Runtime> {
    let mut rts = vec![];

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rts.push(rt);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rts.push(rt);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rts.push(rt);

    rts
}

#[test]
fn pause_panic_caller() -> Result<(), Box<dyn Error>> {
    for rt in rt_combinations() {
        let panic_location_file = test_panic(AssertUnwindSafe(|| {
            rt.block_on(async {
                time::pause();
                time::pause();
            });
        }));

        // The panic location should be in this file
        assert_eq!(&panic_location_file.unwrap(), file!());
    }

    Ok(())
}

#[test]
fn resume_panic_caller() -> Result<(), Box<dyn Error>> {
    let panic_location_file = test_panic(|| {
        let rt = current_thread();

        rt.block_on(async {
            time::resume();
        });
    });

    // The panic location should be in this file
    assert_eq!(&panic_location_file.unwrap(), file!());

    Ok(())
}

#[test]
fn interval_panic_caller() -> Result<(), Box<dyn Error>> {
    let panic_location_file = test_panic(|| {
        let _ = interval(Duration::from_millis(0));
    });

    // The panic location should be in this file
    assert_eq!(&panic_location_file.unwrap(), file!());

    Ok(())
}

#[test]
fn interval_at_panic_caller() -> Result<(), Box<dyn Error>> {
    let panic_location_file = test_panic(|| {
        let _ = interval_at(Instant::now(), Duration::from_millis(0));
    });

    // The panic location should be in this file
    assert_eq!(&panic_location_file.unwrap(), file!());

    Ok(())
}

fn current_thread() -> Runtime {
    Builder::new_current_thread().enable_all().build().unwrap()
}
