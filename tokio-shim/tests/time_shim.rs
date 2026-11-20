//! Shim-specific `tokio::time` checks (not from tokio): `Send`/`Sync`, the `Interval` `reset*` family
//! and missed tick behaviours on a real clock (short periods, generous bounds), `Instant`, `Sleep`,
//! `Timeout` and `Elapsed` method parity, and the `test-util` paused clock on the compat runtime
//! (current-thread only, one clock per `block_on` ring, kept between `block_on` calls).
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "time",
    feature = "test-util"
))]

use std::future::pending;
use std::pin::pin;
use std::time::Duration;

use tokio::time::error::Elapsed;
use tokio::time::{interval, interval_at, sleep, sleep_until, timeout, timeout_at};
use tokio::time::{Instant, Interval, MissedTickBehavior, Sleep, Timeout};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

// ===== static assertions =====

fn is_send<T: Send>() {}
fn is_sync<T: Sync>() {}
fn is_unpin<T: Unpin>() {}

fn assert_send_sync<T: Send + Sync>() {}
fn val_send<T: Send>(_: &T) {}
fn val_sync<T: Sync>(_: &T) {}

#[test]
fn send_sync() {
    assert_send_sync::<Sleep>();
    assert_send_sync::<Interval>();
    assert_send_sync::<Timeout<std::future::Pending<()>>>();
    assert_send_sync::<Instant>();
    assert_send_sync::<MissedTickBehavior>();
    assert_send_sync::<Elapsed>();
    assert_send_sync::<tokio::time::error::Error>();
    is_unpin::<Interval>();
    is_unpin::<Instant>();
    // `Timeout<F>` is Send iff F is Send, Sync iff F is Sync.
    is_send::<Timeout<Box<dyn std::future::Future<Output = ()> + Send>>>();
    is_sync::<Timeout<Box<dyn std::future::Future<Output = ()> + Send + Sync>>>();
}

#[tokio::test]
async fn futures_are_send_sync() {
    let f = sleep(ms(1));
    val_send(&f);
    val_sync(&f);
    let f = timeout(ms(1), pending::<()>());
    val_send(&f);
    val_sync(&f);
    let mut i = interval(ms(1));
    let f = i.tick();
    val_send(&f);
    val_sync(&f);
    let f = sleep_until(Instant::now());
    val_send(&f);
    val_sync(&f);
}

#[test]
fn interval_moves_across_threads() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let i = rt.block_on(async { interval(ms(5)) });
    let h = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut i = i;
        rt.block_on(async {
            i.tick().await;
            i.tick().await;
        });
    });
    h.join().unwrap();
}

// ===== Interval =====

#[tokio::test]
async fn interval_accessors() {
    let mut i = interval(ms(100));
    assert_eq!(i.period(), ms(100));
    assert_eq!(i.missed_tick_behavior(), MissedTickBehavior::Burst);
    assert_eq!(MissedTickBehavior::default(), MissedTickBehavior::Burst);
    i.set_missed_tick_behavior(MissedTickBehavior::Skip);
    assert_eq!(i.missed_tick_behavior(), MissedTickBehavior::Skip);
    i.set_missed_tick_behavior(MissedTickBehavior::Delay);
    assert_eq!(i.missed_tick_behavior(), MissedTickBehavior::Delay);
}

#[tokio::test]
async fn interval_first_tick_is_immediate_and_returns_start() {
    let start = Instant::now();
    let mut i = interval_at(start, ms(300));
    let t = i.tick().await;
    assert_eq!(t, start);
    assert!(start.elapsed() < ms(150));
}

#[tokio::test]
async fn interval_at_future_start() {
    let start = Instant::now() + ms(200);
    let mut i = interval_at(start, ms(100));
    let t = i.tick().await;
    assert_eq!(t, start);
    assert!(Instant::now() >= start);
}

#[tokio::test]
async fn interval_ticks_are_period_apart() {
    let start = Instant::now();
    let mut i = interval_at(start, ms(40));
    for n in 0..5u32 {
        let t = i.tick().await;
        assert_eq!(t, start + ms(40) * n);
        assert!(Instant::now() >= t);
    }
}

#[tokio::test]
async fn interval_reset() {
    let mut i = interval(ms(300));
    i.tick().await; // immediate
    tokio::time::sleep(ms(100)).await;
    let before = Instant::now();
    i.reset();
    let t = i.tick().await;
    // The next tick is one period after the reset, not after the first tick.
    assert!(t >= before + ms(300), "tick at {:?} too early", t - before);
    assert!(Instant::now() >= before + ms(300));
    assert!(before.elapsed() < ms(1500));
}

#[tokio::test]
async fn interval_reset_immediately() {
    let mut i = interval(ms(2000));
    i.tick().await; // immediate
    let before = Instant::now();
    i.reset_immediately();
    i.tick().await;
    assert!(before.elapsed() < ms(1000));
    // and the one after is a full period later
    let second = i.tick().await;
    assert!(second >= before + ms(2000));
}

#[tokio::test]
async fn interval_reset_after() {
    let mut i = interval(ms(2000));
    i.tick().await; // immediate
    let before = Instant::now();
    i.reset_after(ms(300));
    let t = i.tick().await;
    assert!(t >= before + ms(300));
    assert!(before.elapsed() >= ms(300));
    assert!(before.elapsed() < ms(1500));
    // the following tick is `period` after the reset tick
    let t2 = i.tick().await;
    assert_eq!(t2, t + ms(2000));
}

#[tokio::test]
async fn interval_reset_at() {
    let mut i = interval(ms(2000));
    i.tick().await; // immediate
    let at = Instant::now() + ms(300);
    i.reset_at(at);
    let t = i.tick().await;
    assert_eq!(t, at);
    assert!(Instant::now() >= at);
    assert!(at.elapsed() < ms(1500));
}

#[tokio::test]
async fn interval_reset_at_past_ticks_now() {
    let mut i = interval(ms(2000));
    i.tick().await;
    let at = Instant::now() - ms(10);
    i.reset_at(at);
    let t = i.tick().await;
    assert_eq!(t, at);
}

#[tokio::test]
async fn interval_poll_tick() {
    use futures::task::noop_waker_ref;
    use std::task::{Context, Poll};
    let start = Instant::now();
    let mut i = interval_at(start, ms(2000));
    let mut cx = Context::from_waker(noop_waker_ref());
    // As in tokio on a real clock: a deadline inside the current 1 ms tick is `Pending` on its
    // first poll (#106; see `first_poll_*` below). Let it pass first.
    tokio::time::sleep(ms(20)).await;
    assert_eq!(i.poll_tick(&mut cx), Poll::Ready(start));
    assert_eq!(i.poll_tick(&mut cx), Poll::Pending);
}

#[tokio::test]
async fn interval_burst_catches_up() {
    let start = Instant::now();
    let mut i = interval_at(start, ms(50));
    i.set_missed_tick_behavior(MissedTickBehavior::Burst);
    assert_eq!(i.tick().await, start);
    tokio::time::sleep(ms(400)).await;
    // The missed ticks come back to back, on the original grid.
    for n in 1..=4u32 {
        assert_eq!(i.tick().await, start + ms(50) * n);
    }
    assert!(start.elapsed() < ms(1500));
}

#[tokio::test]
async fn interval_delay_restarts_the_grid() {
    let start = Instant::now();
    let mut i = interval_at(start, ms(200));
    i.set_missed_tick_behavior(MissedTickBehavior::Delay);
    assert_eq!(i.tick().await, start);
    tokio::time::sleep(ms(500)).await;
    // tick 1 (due at 200 ms) was missed: it is returned late
    assert_eq!(i.tick().await, start + ms(200));
    let late = Instant::now();
    // the next one is one period after the late tick, not on the old grid (400 ms)
    let t = i.tick().await;
    assert!(
        t >= late + ms(190),
        "next tick scheduled {:?} after",
        t - late
    );
    assert!(t > start + ms(600));
}

#[tokio::test]
async fn interval_skip_stays_on_the_grid() {
    let start = Instant::now();
    let mut i = interval_at(start, ms(200));
    i.set_missed_tick_behavior(MissedTickBehavior::Skip);
    assert_eq!(i.tick().await, start);
    tokio::time::sleep(ms(500)).await;
    assert_eq!(i.tick().await, start + ms(200)); // returned late
    let t = i.tick().await;
    // the ticks due at 400 ms was skipped; the next one is on the grid, in the future of the late tick
    assert_eq!(t.duration_since(start).as_nanos() % ms(200).as_nanos(), 0);
    assert!(t >= start + ms(600));
}

#[tokio::test]
async fn interval_max_duration_is_clamped() {
    let mut i = interval(Duration::MAX);
    assert!(i.period() <= Duration::from_secs(86400 * 365 * 30));
    i.tick().await;
    i.reset_after(Duration::MAX);
    i.reset();
}

#[tokio::test]
#[should_panic(expected = "`period` must be non-zero.")]
async fn interval_zero_period_message() {
    let _ = interval(Duration::ZERO);
}

// ===== Instant =====

#[tokio::test]
async fn instant_api() {
    let a = Instant::now();
    let std_a: std::time::Instant = a.into_std();
    assert_eq!(Instant::from_std(std_a), a);
    assert_eq!(Instant::from(std_a), a);
    let b = a + ms(5);
    assert_eq!(b - a, ms(5));
    assert_eq!(b.duration_since(a), ms(5));
    assert_eq!(a.duration_since(b), Duration::ZERO);
    assert_eq!(b.checked_duration_since(a), Some(ms(5)));
    assert_eq!(a.checked_duration_since(b), None);
    assert_eq!(a.saturating_duration_since(b), Duration::ZERO);
    assert_eq!(a.checked_add(ms(5)), Some(b));
    assert_eq!(b.checked_sub(ms(5)), Some(a));
    assert_eq!(a.checked_add(Duration::MAX), None);
    assert_eq!(b - ms(5), a);
    let mut c = a;
    c += ms(5);
    assert_eq!(c, b);
    c -= ms(5);
    assert_eq!(c, a);
    assert!(a.elapsed() < ms(1000));
    let back: std::time::Instant = b.into();
    assert_eq!(back, std_a + ms(5));
    assert!(a < b);
    let _ = format!("{a:?}");
}

// ===== Sleep =====

#[tokio::test]
async fn sleep_basics() {
    let start = Instant::now();
    let dl = start + ms(100);
    let s = sleep_until(dl);
    let mut s = pin!(s);
    assert_eq!(s.deadline(), dl);
    assert!(!s.is_elapsed());
    s.as_mut().await;
    assert!(s.is_elapsed());
    assert!(Instant::now() >= dl);
    // reset after completion: pending again, deadline moved
    let dl2 = Instant::now() + ms(100);
    s.as_mut().reset(dl2);
    assert_eq!(s.deadline(), dl2);
    assert!(!s.is_elapsed());
    s.as_mut().await;
    assert!(Instant::now() >= dl2);
}

#[tokio::test]
async fn sleep_never_fires_early() {
    for n in [1u64, 5, 20] {
        let start = Instant::now();
        sleep(ms(n)).await;
        assert!(start.elapsed() >= ms(n), "{n} ms sleep returned early");
    }
}

// ===== Timeout / Elapsed =====

#[tokio::test]
async fn timeout_elapses() {
    let start = Instant::now();
    let r = timeout(ms(100), pending::<()>()).await;
    let e = r.unwrap_err();
    assert!(start.elapsed() >= ms(100));
    assert_eq!(e.to_string(), "deadline has elapsed");
    let _: &dyn std::error::Error = &e;
    let io: std::io::Error = e.into();
    assert_eq!(io.kind(), std::io::ErrorKind::TimedOut);
}

#[tokio::test]
async fn timeout_completes() {
    let r = timeout(ms(2000), async { 7 }).await;
    assert_eq!(r.unwrap(), 7);
    let r = timeout_at(Instant::now() + ms(2000), async { 8 }).await;
    assert_eq!(r.unwrap(), 8);
}

#[tokio::test]
async fn timeout_inner_access() {
    let mut t = timeout(ms(2000), async { 1u8 });
    let _ = t.get_ref();
    let _ = t.get_mut();
    assert_eq!(t.into_inner().await, 1);
}

#[tokio::test]
async fn timeout_with_late_completion_wakes_task() {
    let (tx, rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        sleep(ms(50)).await;
        tx.send(5).unwrap();
    });
    assert_eq!(timeout(ms(3000), rx).await.unwrap().unwrap(), 5);
}

// ===== test-util paused clock (the engine's virtual clock, per `block_on` ring) =====

fn current_thread(paused: bool) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(paused)
        .build()
        .unwrap()
}

#[test]
#[should_panic(expected = "time cannot be frozen from outside the runtime")]
fn pause_outside_runtime_panics() {
    tokio::time::pause();
}

#[test]
#[should_panic(expected = "`time::pause()` requires the `current_thread` Tokio runtime")]
fn start_paused_multi_thread_build_panics() {
    let _ = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .start_paused(true)
        .build();
}

#[test]
fn pause_on_multi_thread_panics_in_block_on_and_on_workers() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        rt.block_on(async { tokio::time::pause() })
    }));
    assert!(r.is_err(), "pause in a multi-thread block_on must panic");
    let r = rt.block_on(async { tokio::spawn(async { tokio::time::pause() }).await });
    assert!(r.unwrap_err().is_panic(), "pause on a worker must panic");
}

#[test]
fn start_paused_current_thread_auto_advances() {
    let rt = current_thread(true);
    let real = std::time::Instant::now();
    rt.block_on(async {
        let start = Instant::now();
        sleep(Duration::from_secs(3600)).await;
        assert_eq!(start.elapsed(), Duration::from_secs(3600));
        // A spawned task runs on the same ring, by the same clock.
        let t = tokio::spawn(async move {
            sleep(Duration::from_secs(60)).await;
            Instant::now()
        });
        assert_eq!(t.await.unwrap() - start, Duration::from_secs(3660));
    });
    assert!(real.elapsed() < Duration::from_secs(30));
}

#[test]
fn clock_persists_across_block_on_calls() {
    let rt = current_thread(true);
    let t0 = rt.block_on(async {
        tokio::time::advance(Duration::from_secs(10)).await;
        Instant::now()
    });
    std::thread::sleep(ms(5));
    let t1 = rt.block_on(async { Instant::now() });
    assert_eq!(
        t0, t1,
        "the ring (and its paused clock) is kept between block_on calls"
    );
}

#[test]
fn pause_resume_on_current_thread() {
    let rt = current_thread(false);
    rt.block_on(async {
        tokio::time::pause();
        let frozen = Instant::now();
        std::thread::sleep(ms(5));
        assert_eq!(Instant::now(), frozen);
        tokio::time::advance(ms(250)).await;
        assert_eq!(frozen.elapsed(), ms(250));
        tokio::time::resume();
        std::thread::sleep(ms(5));
        assert!(frozen.elapsed() > ms(250));
    });
}

#[test]
fn start_paused_false_is_real_time() {
    let rt = current_thread(false);
    rt.block_on(async {
        let start = Instant::now();
        std::thread::sleep(ms(5));
        assert!(start.elapsed() >= ms(5));
    });
}

/// #106: on the paused clock a deadline that is due now is `Ready` on its first poll, as in tokio
/// (tokio 1.54.1, measured: `Ready` 200 of 200 times for each of these).
#[tokio::test(start_paused = true)]
async fn first_poll_of_a_due_timer_on_the_paused_clock() {
    use futures::task::noop_waker_ref;
    use std::future::Future;
    use std::task::{Context, Poll};
    let mut cx = Context::from_waker(noop_waker_ref());
    let mut s = std::pin::pin!(tokio::time::sleep(Duration::ZERO));
    assert_eq!(s.as_mut().poll(&mut cx), Poll::Ready(()));
    let mut s = std::pin::pin!(tokio::time::sleep_until(Instant::now()));
    assert_eq!(s.as_mut().poll(&mut cx), Poll::Ready(()));
    let start = Instant::now();
    let mut i = interval(ms(1000));
    assert_eq!(i.poll_tick(&mut cx), Poll::Ready(start));
    let mut t = std::pin::pin!(timeout(Duration::ZERO, pending::<()>()));
    assert!(matches!(t.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
}

/// #106: on a real clock a deadline that has passed is `Ready` on its first poll (here right
/// after a sleep, so the wheel is current). A deadline inside the current 1 ms tick is `Pending`
/// in tokio 1.54.1 as well (measured: `sleep(0)`, `sleep_until(now)`, a fresh `interval`'s first
/// tick and `timeout(0, ..)` were `Ready` 0 of 200 times), so it is not asserted either way.
#[tokio::test]
async fn first_poll_of_a_passed_deadline_on_a_real_clock() {
    use futures::task::noop_waker_ref;
    use std::future::Future;
    use std::task::{Context, Poll};
    let mut cx = Context::from_waker(noop_waker_ref());
    tokio::time::sleep(ms(20)).await;
    let past = Instant::now() - ms(10);
    let mut s = std::pin::pin!(tokio::time::sleep_until(past));
    assert_eq!(s.as_mut().poll(&mut cx), Poll::Ready(()));
    let mut i = interval_at(past, ms(1000));
    assert_eq!(i.poll_tick(&mut cx), Poll::Ready(past));
    let mut t = std::pin::pin!(tokio::time::timeout_at(past, pending::<()>()));
    assert!(matches!(t.as_mut().poll(&mut cx), Poll::Ready(Err(_))));
}
