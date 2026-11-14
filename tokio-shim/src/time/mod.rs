//! Utilities for tracking time: [`sleep`], [`timeout`], [`interval()`] and [`Instant`].
//!
//! This module is tokio 1.54.1's `time` API over the engine's timer wheel
//! (`adaptif-gatotkaca-monoio`).
//!
//! # Where the items come from
//!
//! * **Engine** (`monoio::time`, re-exported): [`sleep`], [`sleep_until`], [`Sleep`], [`timeout`],
//!   [`timeout_at`], [`Timeout`], [`Instant`], [`error`] (`Elapsed`, `Error`). `Sleep` and `Timeout<F>`
//!   are `Send + Sync` when `F` is, as in tokio. [`Duration`] is `std::time::Duration`.
//! * **Vendored tokio 1.54.1** (`interval.rs`, MIT): [`Interval`], [`interval()`], [`interval_at`],
//!   [`MissedTickBehavior`], including `reset`, `reset_immediately`, `reset_after`, `reset_at`,
//!   `period`, `poll_tick` and the missed-tick behaviours. It runs over the engine's `Sleep`; the only
//!   local edit is marked `gk:`. The engine's own `Interval` is not re-exported.
//! * **Engine, `test-util`**: the clock functions `pause`, `resume` and `advance` (the engine's
//!   virtual clock, re-exported; `runtime::Builder::start_paused` sets it up).
//!
//! # Differences from tokio
//!
//! * **Timer granularity.** The engine's timer wheel has a tick of its own (not tokio's 1 ms wheel),
//!   so a `Sleep` can complete somewhat after its deadline and never before it. Tests should use
//!   generous bounds on a real clock.
//! * **Paused clock** (`test-util`). As tokio's: while paused, [`Instant::now`] only moves with
//!   `advance` or by auto-advance (the runtime has nothing to run, a timer is pending: it jumps to
//!   the timer instead of sleeping; a running `spawn_blocking` closure holds the jump back). It works
//!   on current-thread runtimes only: `pause` panics on a multi-thread runtime (its workers and its
//!   `block_on`) and `runtime::Builder::start_paused(true)` panics in `build` there, as tokio. Unlike
//!   tokio's single clock per runtime, the engine's clock is **per ring**: a current-thread runtime
//!   whose `block_on` is entered from several threads has one clock per thread, and `pause`,
//!   `advance` and `start_paused` act on the calling thread's ring. The messages of the engine's
//!   panics differ from tokio's (their caller locations are the caller's, as tokio).

mod interval;
pub use interval::{interval, interval_at, Interval, MissedTickBehavior};

pub use monoio::time::error;
pub use monoio::time::{sleep, sleep_until, timeout, timeout_at, Duration, Instant, Sleep, Timeout};

// gk: tokio's `time::safe_delay` (`time/mod.rs`), used by `interval.rs`.
fn safe_delay(duration: Duration) -> Duration {
    // Roughly 30 years from now.
    // 1000 years overflows on macOS, 100 years overflows on FreeBSD.
    duration.min(Duration::from_secs(86400 * 365 * 30))
}

cfg_test_util! {
    // The engine's virtual clock (`monoio::time::clock`): see the module docs.
    pub use monoio::time::{advance, pause, resume};
}
