//! `sleep`, `timeout`, `interval` and `Instant` over the engine's timer wheel.
//!
//! gk: facade stage 1. These are the engine's items under tokio's names. The engine timer is not yet
//! `Send`/`Sync` and has no paused clock (`pause`/`advance`/`resume`, `test-util`): those arrive with
//! E1/E-TIME in the engine and the refinement of this module in SH-RT, which also checks tokio's method
//! set (`Instant::into_std`, `Sleep::deadline`, …) item by item.

pub use monoio::time::error;
pub use monoio::time::{
    interval, interval_at, sleep, sleep_until, timeout, timeout_at, Duration, Instant, Interval,
    MissedTickBehavior, Sleep, Timeout,
};
