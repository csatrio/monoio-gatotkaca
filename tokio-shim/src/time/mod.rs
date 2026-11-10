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
//! * **Shim** (this file): the `test-util` clock functions [`pause`], [`resume`] and [`advance`].
//!
//! # Differences from tokio
//!
//! * **Timer granularity.** The engine's timer wheel has a tick of its own (not tokio's 1 ms wheel),
//!   so a `Sleep` can complete somewhat after its deadline and never before it. Tests should use
//!   generous bounds on a real clock.
//! * **No paused clock yet.** The engine has no virtual clock (E5, task E-TIME). With the `test-util`
//!   feature [`pause`], [`resume`] and [`advance`] exist with tokio's signatures but **panic** with
//!   `tokio shim: time::pause/resume/advance need the engine's virtual clock (E5, task E-TIME), which
//!   has not landed yet`, and `runtime::Builder::start_paused(true)` panics in `build`. Tests that
//!   depend on auto-advancing time cannot run until E5 lands.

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
    // gk: the engine has no virtual clock yet (E5, task E-TIME); see the module docs.
    const NO_CLOCK: &str = "tokio shim: time::pause/resume/advance need the engine's virtual clock (E5, task E-TIME), which has not landed yet";

    /// Pauses time (tokio's `time::pause`). Panics in the shim: the engine's virtual clock (E5) has
    /// not landed. See the module docs.
    #[track_caller]
    pub fn pause() {
        panic!("{}", NO_CLOCK)
    }

    /// Resumes time (tokio's `time::resume`). Panics in the shim: the engine's virtual clock (E5) has
    /// not landed. See the module docs.
    #[track_caller]
    pub fn resume() {
        panic!("{}", NO_CLOCK)
    }

    /// Advances the paused clock (tokio's `time::advance`). Panics in the shim: the engine's virtual
    /// clock (E5) has not landed. See the module docs.
    pub async fn advance(duration: Duration) {
        let _ = duration;
        panic!("{}", NO_CLOCK)
    }
}
