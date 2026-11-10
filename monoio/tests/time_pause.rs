//! The paused (virtual) clock: `time::{pause, resume, advance}`, `start_paused`, auto-advance.
//! Ported in part from tokio 1.54 `tests/time_pause.rs` and `tests/time_rt.rs` (the
//! current-thread cases), plus the invariants of this runtime: auto-advance never skips ready IO
//! and waits for running `spawn_blocking` closures.
#![cfg(all(feature = "test-util", feature = "sync"))]

use std::{
    cell::RefCell,
    future::{poll_fn, Future},
    pin::pin,
    rc::Rc,
    task::Poll,
    time::Duration,
};

use monoio::{
    time::{self, sleep, sleep_until, Instant},
    IoUringDriver, RuntimeBuilder,
};

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

/// A current-thread runtime with the timer; paused from the start if `paused`.
fn rt(paused: bool) -> monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .start_paused(paused)
        .build()
        .unwrap()
}

/// Polls `f` once with the current task's waker.
async fn poll_once<F: Future + Unpin>(f: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(std::pin::Pin::new(&mut *f).poll(cx))).await
}

async fn yields(n: usize) {
    for _ in 0..n {
        monoio::task::yield_now().await;
    }
}

#[test]
fn pause_and_advance_move_now_exactly() {
    rt(false).block_on(async {
        time::pause();
        let t0 = Instant::now();
        std::thread::sleep(ms(5));
        assert_eq!(Instant::now(), t0, "frozen time does not move");
        time::advance(ms(10)).await;
        assert_eq!(Instant::now() - t0, ms(10));
        time::advance(Duration::from_micros(51_592)).await;
        assert_eq!(Instant::now() - t0, ms(10) + Duration::from_micros(51_592));
    });
}

/// tokio `test_time_advance_sub_ms`.
#[test]
fn advance_sub_ms() {
    rt(true).block_on(async {
        let now = Instant::now();
        let dur = Duration::from_micros(51_592);
        time::advance(dur).await;
        assert_eq!(now.elapsed(), dur);

        let now = Instant::now();
        let dur = Duration::from_micros(1);
        time::advance(dur).await;
        assert_eq!(now.elapsed(), dur);
    });
}

/// tokio `test_time_advance_3ms_and_change`.
#[test]
fn advance_3ms_and_change() {
    rt(true).block_on(async {
        let now = Instant::now();
        let dur = Duration::from_micros(3_141_592);
        time::advance(dur).await;
        assert_eq!(now.elapsed(), dur);

        let now = Instant::now();
        let dur = Duration::from_micros(3_123_456);
        time::advance(dur).await;
        assert_eq!(now.elapsed(), dur);
    });
}

#[test]
fn start_paused_sleep_one_hour_is_instant() {
    let real = std::time::Instant::now();
    rt(true).block_on(async {
        let start = Instant::now();
        sleep(Duration::from_secs(3600)).await;
        assert!(start.elapsed() >= Duration::from_secs(3600));
        // Auto-advance jumps to the timer, no further.
        assert!(start.elapsed() < Duration::from_secs(3600) + ms(2));
    });
    assert!(
        real.elapsed() < Duration::from_secs(1),
        "{:?}",
        real.elapsed()
    );
}

/// tokio `time_rt.rs` `timer_with_current_thread_scheduler`, paused.
#[test]
fn timer_with_current_thread_scheduler_paused() {
    let real = std::time::Instant::now();
    rt(true).block_on(async {
        let (tx, rx) = futures::channel::oneshot::channel();
        monoio::spawn(async move {
            let when = Instant::now() + ms(10);
            sleep_until(when).await;
            assert!(Instant::now() >= when);
            tx.send(()).unwrap();
        });
        rx.await.unwrap();
    });
    assert!(real.elapsed() < Duration::from_secs(1));
}

/// tokio `time_rt.rs` `starving`: a future that yields every time it is polled, raced against
/// a sleep. Real clock only, as tokio's: a future that is always runnable never lets the runtime
/// park, so a paused clock would never auto-advance (in tokio too).
#[test]
fn starving() {
    struct Starve<T: Future<Output = ()> + Unpin>(T, u64);

    impl<T: Future<Output = ()> + Unpin> Future for Starve<T> {
        type Output = u64;

        fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<u64> {
            if std::pin::Pin::new(&mut self.0).poll(cx).is_ready() {
                return Poll::Ready(self.1);
            }
            self.1 += 1;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    }

    rt(false).block_on(async {
        let when = Instant::now() + ms(10);
        let starve = Starve(Box::pin(sleep_until(when)), 0);
        starve.await;
        assert!(Instant::now() >= when);
    });
}

/// tokio `time_rt.rs` `timeout_value`.
#[test]
fn timeout_value() {
    rt(true).block_on(async {
        let (_tx, rx) = futures::channel::oneshot::channel::<()>();
        let now = Instant::now();
        let dur = ms(10);
        let res = time::timeout(dur, rx).await;
        assert!(res.is_err());
        assert!(Instant::now() >= now + dur);
    });
}

#[test]
fn advance_fires_timers_in_deadline_order() {
    rt(false).block_on(async {
        time::pause();
        let order = Rc::new(RefCell::new(Vec::new()));
        for d in [30u64, 10, 20, 40] {
            let order = order.clone();
            monoio::spawn(async move {
                sleep(ms(d)).await;
                order.borrow_mut().push(d);
            });
        }
        // Let them register.
        yields(3).await;
        assert!(order.borrow().is_empty());

        time::advance(ms(15)).await;
        yields(3).await;
        assert_eq!(*order.borrow(), [10]);

        time::advance(ms(20)).await;
        yields(3).await;
        assert_eq!(*order.borrow(), [10, 20, 30]);

        time::advance(ms(5)).await;
        yields(3).await;
        assert_eq!(*order.borrow(), [10, 20, 30, 40]);
    });
}

/// tokio `advance_after_poll`.
#[test]
fn advance_after_poll() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut s = Box::pin(sleep_until(start + ms(300)));
        assert!(poll_once(&mut s).await.is_pending());

        let before = Instant::now();
        time::advance(ms(100)).await;
        assert_eq!(before.elapsed(), ms(100));
        assert!(poll_once(&mut s).await.is_pending());

        time::advance(ms(200)).await;
        assert!(poll_once(&mut s).await.is_ready());
    });
}

/// tokio `sleep_no_poll`: the deadline passed before the first poll.
#[test]
fn sleep_no_poll() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut s = Box::pin(sleep_until(start + ms(300)));

        time::advance(ms(100)).await;
        time::advance(ms(200)).await;
        assert!(poll_once(&mut s).await.is_ready());
    });
}

/// tokio `sleep_same_task`.
#[test]
fn sleep_same_task() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut first = Box::pin(sleep_until(start + ms(300)));
        let mut second = Box::pin(sleep_until(start + ms(200)));
        assert!(poll_once(&mut first).await.is_pending());

        time::advance(ms(300)).await;
        assert!(poll_once(&mut second).await.is_ready());
        assert!(poll_once(&mut first).await.is_ready());
    });
}

/// tokio `interval`.
#[test]
fn interval_ticks_with_advance() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut i = time::interval_at(start, ms(300));
        assert_eq!(
            poll_fn(|cx| Poll::Ready(i.poll_tick(cx))).await,
            Poll::Ready(start)
        );
        assert!(poll_fn(|cx| Poll::Ready(i.poll_tick(cx)))
            .await
            .is_pending());

        time::advance(ms(100)).await;
        assert!(poll_fn(|cx| Poll::Ready(i.poll_tick(cx)))
            .await
            .is_pending());

        time::advance(ms(200)).await;
        assert_eq!(
            poll_fn(|cx| Poll::Ready(i.poll_tick(cx))).await,
            Poll::Ready(start + ms(300))
        );
        assert!(poll_fn(|cx| Poll::Ready(i.poll_tick(cx)))
            .await
            .is_pending());

        // To 950 ms (tokio's `burst`): the ticks at 600 and 900 are both due.
        time::advance(ms(650)).await;
        assert_eq!(
            poll_fn(|cx| Poll::Ready(i.poll_tick(cx))).await,
            Poll::Ready(start + ms(600))
        );
        // Burst: the missed tick at 900 follows at once.
        assert_eq!(
            poll_fn(|cx| Poll::Ready(i.poll_tick(cx))).await,
            Poll::Ready(start + ms(900))
        );
    });
}

#[test]
fn interval_ticks_with_auto_advance() {
    let real = std::time::Instant::now();
    rt(true).block_on(async {
        let start = Instant::now();
        let mut i = time::interval(Duration::from_secs(60));
        for n in 0..10u32 {
            let t = i.tick().await;
            assert_eq!(t, start + Duration::from_secs(60) * n);
            assert_eq!(Instant::now(), t);
        }
    });
    assert!(real.elapsed() < Duration::from_secs(1));
}

#[test]
fn interval_reset_family() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut i = time::interval(ms(100));
        assert_eq!(i.tick().await, start);

        // reset: one period from now.
        sleep(ms(50)).await;
        i.reset();
        assert_eq!(i.tick().await, start + ms(150));
        assert_eq!(i.tick().await, start + ms(250));

        // reset_immediately: ticks now.
        sleep(ms(50)).await;
        i.reset_immediately();
        assert_eq!(i.tick().await, start + ms(300));
        assert_eq!(Instant::now(), start + ms(300));
        assert_eq!(i.tick().await, start + ms(400));

        // reset_after.
        sleep(ms(50)).await;
        i.reset_after(ms(20));
        assert_eq!(i.tick().await, start + ms(470));
        assert_eq!(i.tick().await, start + ms(570));

        // reset_at.
        i.reset_at(start + ms(1000));
        assert_eq!(i.tick().await, start + ms(1000));
        assert_eq!(i.tick().await, start + ms(1100));
        assert_eq!(Instant::now(), start + ms(1100));
    });
}

#[test]
fn resume_continues_from_virtual_time() {
    rt(true).block_on(async {
        let t0 = Instant::now();
        time::advance(Duration::from_secs(3600)).await;
        time::resume();
        let t1 = Instant::now();
        assert!(t1 - t0 >= Duration::from_secs(3600));
        // Real time again: a real sleep is needed.
        let real = std::time::Instant::now();
        sleep(ms(20)).await;
        assert!(real.elapsed() >= ms(19));
        assert!(Instant::now() - t1 >= ms(20));
        // And pause again.
        time::pause();
        let t2 = Instant::now();
        assert!(t2 >= t1 + ms(20));
        time::advance(ms(5)).await;
        assert_eq!(Instant::now() - t2, ms(5));
    });
}

#[test]
fn recent_never_ahead_of_now() {
    rt(true).block_on(async {
        for step in [1u64, 7, 1000, 3_600_000] {
            let _ = Instant::recent();
            time::advance(ms(step)).await;
            let recent = Instant::recent();
            let now = Instant::now();
            assert!(recent <= now);
            assert_eq!(recent, now, "paused: nothing moves between the two reads");
        }
        sleep(Duration::from_secs(10)).await;
        assert!(Instant::recent() <= Instant::now());
        time::resume();
        assert!(Instant::recent() <= Instant::now());
    });
}

#[test]
fn pause_errors() {
    rt(true).block_on(async {
        let again = std::panic::catch_unwind(time::pause);
        assert!(again.is_err(), "already frozen");
        time::resume();
        let not_frozen = std::panic::catch_unwind(time::resume);
        assert!(not_frozen.is_err());
    });
    // Outside a runtime, and in a runtime without the timer.
    assert!(std::panic::catch_unwind(time::pause).is_err());
    RuntimeBuilder::<IoUringDriver>::new()
        .build()
        .unwrap()
        .block_on(async {
            assert!(std::panic::catch_unwind(time::pause).is_err());
        });
}

#[test]
fn pause_panics_on_multi_thread() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let res = rt.block_on(|_| async { std::panic::catch_unwind(time::pause).is_err() });
    assert_eq!(res.len(), 2);
    for r in res {
        assert!(r.unwrap(), "pause() must panic on a multi_thread worker");
    }
}

#[test]
fn start_paused_panics_on_multi_thread() {
    let built = std::panic::catch_unwind(|| {
        RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .start_paused(true)
            .multi_thread()
            .worker_threads(1)
            .build()
            .map(|_| ())
    });
    assert!(built.is_err());
}

/// Auto-advance must not jump over IO that is ready: the datagram is there before the select,
/// so the read wins against an hour of (virtual) sleep.
#[test]
fn auto_advance_does_not_skip_ready_udp() {
    rt(true).block_on(async {
        let a = monoio::net::udp::UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = monoio::net::udp::UdpSocket::bind("127.0.0.1:0").unwrap();
        let b_addr = b.local_addr().unwrap();
        for round in 0..10u8 {
            let (res, _) = a.send_to(vec![round; 8], b_addr).await;
            assert_eq!(res.unwrap(), 8);
            let start = Instant::now();
            let got = monoio::select! {
                (res, buf) = b.recv_from(vec![0u8; 64]) => {
                    let (n, _) = res.unwrap();
                    Some(buf[..n].to_vec())
                }
                _ = sleep(Duration::from_secs(3600)) => None,
            };
            assert_eq!(got, Some(vec![round; 8]), "round {round}: the sleep won");
            assert!(start.elapsed() < Duration::from_secs(3600));
        }
    });
}

/// The same over TCP, with the read already in flight when the peer writes from another task.
#[test]
fn auto_advance_does_not_skip_ready_tcp() {
    use monoio::io::{AsyncReadRent, AsyncWriteRentExt};

    rt(true).block_on(async {
        let listener = monoio::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (client, server) =
            monoio::join!(monoio::net::TcpStream::connect(addr), listener.accept());
        let mut client = client.unwrap();
        let (mut server, _) = server.unwrap();
        for round in 0..10u8 {
            let (res, _) = client.write_all(vec![round; 16]).await;
            res.unwrap();
            let start = Instant::now();
            let got = monoio::select! {
                (res, buf) = server.read(vec![0u8; 64]) => {
                    let n = res.unwrap();
                    Some(buf[..n].to_vec())
                }
                _ = sleep(Duration::from_secs(3600)) => None,
            };
            assert_eq!(got, Some(vec![round; 16]), "round {round}: the sleep won");
            assert!(start.elapsed() < Duration::from_secs(3600));
        }
    });
}

/// A running `spawn_blocking` closure holds auto-advance back: its result arrives before the
/// clock jumps an hour.
#[test]
fn spawn_blocking_inhibits_auto_advance() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .start_paused(true)
        .attach_thread_pool(Box::new(monoio::blocking::DefaultThreadPool::new(2)))
        .build()
        .unwrap();
    rt.block_on(async {
        let start = Instant::now();
        let fired = Rc::new(RefCell::new(None));
        let f = fired.clone();
        monoio::spawn(async move {
            sleep(Duration::from_secs(3600)).await;
            *f.borrow_mut() = Some(Instant::now());
        });
        let v = monoio::spawn_blocking(|| {
            std::thread::sleep(ms(50));
            7
        })
        .await
        .unwrap();
        assert_eq!(v, 7);
        assert!(
            fired.borrow().is_none(),
            "the clock jumped while the blocking closure ran"
        );
        assert!(start.elapsed() < Duration::from_secs(3600));

        // A panicking closure releases the inhibition too.
        let r = monoio::spawn_blocking(|| -> u8 { panic!("boom") }).await;
        assert!(r.is_err());

        // Now nothing holds it back.
        sleep(Duration::from_secs(7200)).await;
        assert!(fired.borrow().is_some());
        assert!(start.elapsed() >= Duration::from_secs(7200));
    });
}

/// Pinned sleeps raced in `select!` under auto-advance resolve in deadline order.
#[test]
fn select_shortest_sleep_wins() {
    rt(true).block_on(async {
        let start = Instant::now();
        let mut a = pin!(sleep(Duration::from_secs(30)));
        let b = sleep(Duration::from_secs(20));
        let which = monoio::select! {
            _ = &mut a => 30,
            _ = b => 20,
        };
        assert_eq!(which, 20);
        assert_eq!(start.elapsed(), Duration::from_secs(20));
        a.await;
        assert_eq!(start.elapsed(), Duration::from_secs(30));
    });
}
