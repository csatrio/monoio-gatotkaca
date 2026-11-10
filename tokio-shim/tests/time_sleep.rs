//! `tokio::time::sleep` tests, adapted from tokio 1.54.1 tests/time_sleep.rs
//! (MIT, Copyright (c) Tokio Contributors).
//!
//! The engine has no paused clock yet (E5), so tests that need `time::pause()`, `start_paused` or
//! `time::advance` are skipped, and so are the ones whose `assert_elapsed!` (exact duration +- 1 ms)
//! only holds on a virtual clock.
//!
//! Adapted (real clock, durations multiplied so every bound has a margin of 5x or more):
//! - `is_elapsed`: `pause()` dropped, sleeps 50 ms instead of 10 ms;
//! - `reset_sleep_to_past`: `pause()` dropped, 400/200/160 ms instead of 100/50/40 ms;
//! - `drop_after_reschedule_at_new_scheduled_time`, `drop_from_wake`: `pause()` dropped (no timing
//!   assertion in them);
//! - `issue_5183`: `pause()` dropped.
//!
//! Skipped (all "needs paused clock (E5)" unless noted):
//! - `immediate_sleep` (start_paused, exact elapsed), `delayed_sleep_level_0`, `sub_ms_delayed_sleep`,
//!   `delayed_sleep_wrapping_level_0` (exact elapsed on a paused clock);
//! - `reset_future_sleep_before_fire`, `reset_past_sleep_before_turn`, `reset_past_sleep_before_fire`,
//!   `reset_future_sleep_after_fire` (exact elapsed);
//! - `greater_than_max`, `multi_long_sleeps`, `long_sleeps`, `exactly_max`,
//!   `no_out_of_bounds_close_to_max` (await years of virtual time);
//! - `long_wait_sleep_does_not_break_other_timers`, `long_wait_sleep_does_not_corrupt_wheel`
//!   (`time::advance`; also tokio's wheel internals).
#![warn(rust_2018_idioms)]
#![allow(clippy::manual_noop_waker)] // gk: upstream test code, kept verbatim
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "time",
    feature = "sync"
))]

use std::future::Future;
use std::task::Context;

use futures::task::noop_waker_ref;

use tokio::time::{self, Duration, Instant};
use tokio_test::{assert_pending, assert_ready, task};

#[tokio::test]
async fn is_elapsed() {
    let sleep = time::sleep(Duration::from_millis(50));

    tokio::pin!(sleep);

    assert!(!sleep.is_elapsed());

    assert!(futures::poll!(sleep.as_mut()).is_pending());

    assert!(!sleep.is_elapsed());

    sleep.as_mut().await;

    assert!(sleep.is_elapsed());
}

#[tokio::test]
async fn reset_sleep_to_past() {
    let now = Instant::now();

    let mut sleep = task::spawn(Box::pin(time::sleep_until(now + ms(400))));
    assert_pending!(sleep.poll());

    time::sleep(ms(200)).await;

    assert!(!sleep.is_woken());

    sleep.as_mut().reset(now + ms(160));

    // TODO: is this required?
    //assert!(sleep.is_woken());

    assert_ready!(sleep.poll());
}

#[test]
#[should_panic]
fn creating_sleep_outside_of_context() {
    let now = Instant::now();

    // This creates a delay outside of the context of a mock timer. This tests
    // that it will panic.
    let _fut = time::sleep_until(now + ms(500));
}

#[tokio::test]
async fn short_sleeps() {
    for _ in 0..1000 {
        tokio::time::sleep(std::time::Duration::from_millis(0)).await;
    }
}

#[tokio::test]
async fn reset_after_firing() {
    let timer = tokio::time::sleep(std::time::Duration::from_millis(1));
    tokio::pin!(timer);

    let deadline = timer.deadline();

    timer.as_mut().await;
    assert_ready!(timer
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref())));
    timer
        .as_mut()
        .reset(tokio::time::Instant::now() + std::time::Duration::from_secs(600));

    assert_ne!(deadline, timer.deadline());

    assert_pending!(timer
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref())));
    assert_pending!(timer
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref())));
}

#[tokio::test]
async fn issue_5183() {
    let big = std::time::Duration::from_secs(u64::MAX / 10);
    // This is a workaround since awaiting sleep(big) will never finish.
    #[rustfmt::skip]
    tokio::select! {
	biased;
        _ = tokio::time::sleep(big) => {}
        _ = tokio::time::sleep(std::time::Duration::from_nanos(1)) => {}
    }
}

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

#[tokio::test]
async fn drop_after_reschedule_at_new_scheduled_time() {
    use futures::poll;

    let start = tokio::time::Instant::now();

    let mut a = Box::pin(tokio::time::sleep(Duration::from_millis(5)));
    let mut b = Box::pin(tokio::time::sleep(Duration::from_millis(5)));
    let mut c = Box::pin(tokio::time::sleep(Duration::from_millis(10)));

    let _ = poll!(&mut a);
    let _ = poll!(&mut b);
    let _ = poll!(&mut c);

    b.as_mut().reset(start + Duration::from_millis(10));
    a.await;

    drop(b);
}

#[tokio::test]
async fn drop_from_wake() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::Context;

    let panicked = Arc::new(AtomicBool::new(false));
    let list: Arc<Mutex<Vec<Pin<Box<tokio::time::Sleep>>>>> = Arc::new(Mutex::new(Vec::new()));

    let arc_wake = Arc::new(DropWaker(panicked.clone(), list.clone()));
    let arc_wake = futures::task::waker(arc_wake);

    {
        let mut lock = list.lock().unwrap();

        for _ in 0..100 {
            let mut timer = Box::pin(tokio::time::sleep(Duration::from_millis(10)));

            let _ = timer.as_mut().poll(&mut Context::from_waker(&arc_wake));

            lock.push(timer);
        }
    }

    tokio::time::sleep(Duration::from_millis(11)).await;

    assert!(
        !panicked.load(Ordering::SeqCst),
        "panicked when dropping timers"
    );

    #[derive(Clone)]
    struct DropWaker(
        Arc<AtomicBool>,
        Arc<Mutex<Vec<Pin<Box<tokio::time::Sleep>>>>>,
    );

    impl futures::task::ArcWake for DropWaker {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                *arc_self.1.lock().expect("panic in lock") = Vec::new()
            }));

            if result.is_err() {
                arc_self.0.store(true, Ordering::SeqCst);
            }
        }
    }
}

#[tokio::test]
async fn drop_from_waker_drop() {
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Wake, Waker};
    use tokio::time::Sleep;

    struct TimerOwner {
        secondary: Option<Pin<Box<Sleep>>>,
    }

    impl Wake for TimerOwner {
        fn wake(self: Arc<Self>) {}
    }

    impl Drop for TimerOwner {
        fn drop(&mut self) {
            drop(self.secondary.take());
        }
    }

    let mut secondary = Box::pin(tokio::time::sleep(Duration::from_secs(3600)));
    assert_pending!(secondary
        .as_mut()
        .poll(&mut Context::from_waker(noop_waker_ref())));

    let waker = Waker::from(Arc::new(TimerOwner {
        secondary: Some(secondary),
    }));
    let mut primary = Box::pin(tokio::time::sleep(Duration::from_secs(3600)));
    assert_pending!(primary.as_mut().poll(&mut Context::from_waker(&waker)));

    drop(waker);
    drop(primary);
}
