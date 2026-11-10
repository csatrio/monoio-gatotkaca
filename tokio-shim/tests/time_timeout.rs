//! `tokio::time::timeout` tests, adapted from tokio 1.54.1 tests/time_timeout.rs
//! (MIT, Copyright (c) Tokio Contributors).
//!
//! Skipped:
//! - `future_and_deadline_in_future`, `future_and_timeout_in_future`, `very_large_timeout`,
//!   `deadline_now_elapses`, `deadline_future_elapses`: needs paused clock (E5) (`time::pause`,
//!   `time::advance`);
//! - `timeout_is_not_exhausted_by_future`: the shim's `task::coop` is a placeholder that never runs out
//!   of budget, so the inner `io::empty().read()` loop never returns `Pending` and the timeout is
//!   never polled again (hangs). Needs the coop budget (SH-RT follow-up).
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "time",
    feature = "sync",
    feature = "io-util"
))]

use tokio::time::{timeout_at, Instant};
use tokio_test::*;

use std::time::Duration;

#[tokio::test]
async fn simultaneous_deadline_future_completion() {
    // Create a future that is immediately ready
    let mut fut = task::spawn(timeout_at(Instant::now(), async {}));

    // Ready!
    assert_ready_ok!(fut.poll());
}

#[tokio::test]
async fn completed_future_past_deadline() {
    // Wrap it with a deadline
    let mut fut = task::spawn(timeout_at(Instant::now() - ms(1000), async {}));

    // Ready!
    assert_ready_ok!(fut.poll());
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}
