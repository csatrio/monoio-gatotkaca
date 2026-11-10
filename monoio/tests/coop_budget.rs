//! The coop budget on by default (128 per task poll, tokio's): `task::coop::{poll_proceed,
//! RestoreOnPending, has_budget_remaining}`, `consume_budget`, the readiness and timer hooks, and
//! a self-waking main future (without `sync`) that must not starve IO and timers. Port of tokio
//! 1.54 `tests/coop_budget.rs`, made deterministic (no reliance on the kernel never returning
//! `WouldBlock`).

use std::{
    cell::Cell,
    future::{poll_fn, Future},
    pin::pin,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use monoio::{
    net::udp::UdpSocket,
    task::{
        consume_budget,
        coop::{has_budget_remaining, poll_proceed},
        yield_now,
    },
    time::{sleep, TimeDriver},
    IoUringDriver, Runtime, RuntimeBuilder,
};

const BUDGET: usize = 128;

fn rt() -> Runtime<TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// Aborts the process if `f` takes longer than 30 s: the failure mode of these tests is a hang
/// (a starved timer or IO op), which must not block the test run forever.
fn watchdog<R>(name: &'static str, f: impl FnOnce() -> R) -> R {
    let done = Arc::new(AtomicBool::new(false));
    let d = done.clone();
    std::thread::spawn(move || {
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(30) {
            if d.load(Ordering::Acquire) {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        eprintln!("{name}: hung for 30 s (starved)");
        std::process::abort();
    });
    let r = f();
    done.store(true, Ordering::Release);
    r
}

/// Counts its wakes.
struct CountWake(AtomicUsize);

impl Wake for CountWake {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// (a) tokio `test_has_budget_remaining`, with the default builder.
#[test]
fn has_budget_remaining_default() {
    rt().block_on(async {
        assert!(has_budget_remaining());
        for _ in 0..BUDGET {
            consume_budget().await;
        }
        assert!(!has_budget_remaining());
        // Next poll: a fresh budget.
        consume_budget().await;
        assert!(has_budget_remaining());
    });
    // Outside the runtime nothing is budgeted (the runtime leaves the thread unconstrained).
    assert!(has_budget_remaining());
}

// (e) `coop_budget(None)` turns it off.
#[test]
fn coop_budget_none_is_off() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .coop_budget(None)
        .build()
        .unwrap();
    rt.block_on(async {
        for _ in 0..1000 {
            consume_budget().await;
            assert!(has_budget_remaining());
        }
    });
}

/// Two units per iteration, as tokio's `coop_budget_udp_send_recv` (a send and a receive).
#[derive(Clone, Copy)]
enum Units {
    /// Two `consume_budget` calls.
    Consume,
    /// `poll_write_ready` + `poll_read_ready` on UDP sockets whose cached readiness is set
    /// (always `Ready`: the readiness hook spends one unit each).
    Readiness,
}

/// tokio's `coop_budget_udp_send_recv` shape: `N` iterations of 2 units in the main future
/// while a spawned task counts its `yield_now` loops. Returns the count.
///
/// `task_budget(1)` makes a round run one task, so the counter runs exactly once each time the
/// main future yields (with `sync` the main future is that one task in its turn; without it, it
/// is polled after the round). Derivation: every poll of the main future starts with 128 units,
/// 64 iterations spend them, and the 65th iteration's first unit finds the budget at 0 and
/// yields. 1024 iterations are 16 batches of 64, and the last batch ends with the budget at
/// exactly 0 without asking for more, so the main future yields 15 times: 1024 / 64 - 1. (tokio's
/// test expects 16 because its UDP receive also yields once on the kernel.)
fn count_yields(units: Units) -> usize {
    const N_ITERATIONS: usize = 1024;
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .task_budget(1)
        .build()
        .unwrap();
    rt.block_on(async move {
        let tx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let rx = UdpSocket::bind("127.0.0.1:0").unwrap();
        let tracker = Rc::new(Cell::new(0usize));
        let t = tracker.clone();

        // Start the loop at the beginning of a poll.
        yield_now().await;

        let _counter = monoio::spawn(async move {
            loop {
                t.set(t.get() + 1);
                yield_now().await;
            }
        });

        for _ in 0..N_ITERATIONS {
            match units {
                Units::Consume => {
                    consume_budget().await;
                    consume_budget().await;
                }
                Units::Readiness => {
                    let w = poll_fn(|cx| tx.poll_write_ready(cx)).await.unwrap();
                    assert!(w.is_writable());
                    let r = poll_fn(|cx| rx.poll_read_ready(cx)).await.unwrap();
                    assert!(r.is_readable());
                }
            }
        }
        let n = tracker.get();
        assert_eq!(N_ITERATIONS / (BUDGET / 2) - 1, n);
        n
    })
}

// (b)
#[test]
fn coop_budget_consume_two_units() {
    assert_eq!(count_yields(Units::Consume), 15);
}

// (b), the readiness hook.
#[test]
fn coop_budget_readiness_two_units() {
    assert_eq!(count_yields(Units::Readiness), 15);
}

// (c) A task that loops forever on `consume_budget` cannot starve a timer (default builder).
#[test]
fn spinning_task_cannot_starve_timer() {
    watchdog("spinning_task_cannot_starve_timer", || {
        rt().block_on(async {
            let stop = Rc::new(Cell::new(false));
            let spins = Rc::new(Cell::new(0u64));
            let (s, n) = (stop.clone(), spins.clone());
            let spinner = monoio::spawn(async move {
                while !s.get() {
                    consume_budget().await;
                    n.set(n.get() + 1);
                }
            });
            let timer = monoio::spawn(async {
                let start = Instant::now();
                sleep(Duration::from_millis(10)).await;
                start.elapsed()
            });
            let took = timer.await.unwrap();
            assert!(took >= Duration::from_millis(10), "{took:?}");
            stop.set(true);
            spinner.await.unwrap();
            assert!(spins.get() > 0);
        });
    });
}

// (d) `RestoreOnPending`: dropped without `made_progress` it gives the unit back; with it the
// unit stays spent. A `Pending` caused by the budget wakes the task and spends nothing.
#[test]
fn restore_on_pending() {
    rt().block_on(async {
        // A fresh poll, 128 units.
        yield_now().await;
        poll_fn(|cx| {
            // Dropped without progress: restored.
            for _ in 0..1000 {
                let Poll::Ready(g) = poll_proceed(cx) else {
                    panic!("budget spent by restored guards");
                };
                drop(g);
            }
            // With progress: exactly 128 units.
            for _ in 0..BUDGET {
                let Poll::Ready(g) = poll_proceed(cx) else {
                    panic!("fewer than {BUDGET} units");
                };
                g.made_progress();
            }
            assert!(!has_budget_remaining());

            // Spent: `Pending`, the task is woken once per call, nothing consumed.
            let count = Arc::new(CountWake(AtomicUsize::new(0)));
            let waker = Waker::from(count.clone());
            let mut cx2 = Context::from_waker(&waker);
            assert!(poll_proceed(&mut cx2).is_pending());
            assert!(poll_proceed(&mut cx2).is_pending());
            assert_eq!(count.0.load(Ordering::SeqCst), 2);
            assert!(!has_budget_remaining());
            Poll::Ready(())
        })
        .await;
        // The guard holds the budget it saw: dropping it after spending more puts that back too
        // (tokio's semantics: the guard restores the value from before its own unit).
        yield_now().await;
        poll_fn(|cx| {
            let Poll::Ready(g) = poll_proceed(cx) else {
                unreachable!()
            };
            for _ in 0..BUDGET - 1 {
                let Poll::Ready(h) = poll_proceed(cx) else {
                    unreachable!()
                };
                h.made_progress();
            }
            assert!(!has_budget_remaining());
            drop(g);
            assert!(has_budget_remaining());
            Poll::Ready(())
        })
        .await;
        // Inside `unconstrained` nothing is spent or restored.
        monoio::task::unconstrained(poll_fn(|cx| {
            for _ in 0..1000 {
                let Poll::Ready(g) = poll_proceed(cx) else {
                    unreachable!()
                };
                g.made_progress();
            }
            assert!(has_budget_remaining());
            Poll::Ready(())
        }))
        .await;
    });
}

// (f) An elapsed `Sleep` polled in a loop yields after 128 polls.
#[test]
fn elapsed_sleep_yields_after_budget() {
    rt().block_on(async {
        let mut s = pin!(sleep(Duration::from_millis(1)));
        s.as_mut().await;
        // A fresh poll, 128 units.
        yield_now().await;
        let n = poll_fn(|cx| {
            let mut n = 0;
            while s.as_mut().poll(cx).is_ready() {
                n += 1;
                assert!(n <= BUDGET, "never yielded");
            }
            Poll::Ready(n)
        })
        .await;
        assert_eq!(n, BUDGET);
        // It is still elapsed on the next poll.
        s.as_mut().await;
    });
}

// (f), the same through `Interval`: a tick is a `Sleep` completion. With 200 missed ticks of
// 1 ms (`MissedTickBehavior::Burst`, the default) every tick is due at once; a loop of
// `poll_tick` gets 128 of them, then yields.
#[test]
fn interval_burst_yields_after_budget() {
    rt().block_on(async {
        let mut iv = monoio::time::interval(Duration::from_millis(1));
        iv.tick().await;
        sleep(Duration::from_millis(200)).await;
        // A fresh poll, 128 units.
        yield_now().await;
        let n = poll_fn(|cx| {
            let mut n = 0;
            while iv.poll_tick(cx).is_ready() {
                n += 1;
                assert!(n <= BUDGET, "never yielded");
            }
            Poll::Ready(n)
        })
        .await;
        assert_eq!(n, BUDGET);
        // The budget is spent for this poll: the next tick waits for a fresh one.
        assert!(poll_fn(|cx| Poll::Ready(iv.poll_tick(cx).is_pending())).await);
        // Still behind: after a yield (fresh budget) the next poll ticks at once.
        yield_now().await;
        poll_fn(|cx| Poll::Ready(iv.poll_tick(cx).is_ready()))
            .await
            .then_some(())
            .expect("tick due");
    });
}

// (g) Without `sync` the main future is not a task: one that wakes itself and returns `Pending`
// until a flag is set must still let a timer fire and an IO op complete (its own and those of
// spawned tasks).
#[cfg(not(feature = "sync"))]
#[test]
fn self_waking_main_future_does_not_starve() {
    watchdog("self_waking_main_future_does_not_starve", || {
        rt().block_on(async {
            let a = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b = UdpSocket::bind("127.0.0.1:0").unwrap();
            let b_addr = b.local_addr().unwrap();

            let task_timer = Rc::new(Cell::new(false));
            let t = task_timer.clone();
            let _h = monoio::spawn(async move {
                sleep(Duration::from_millis(5)).await;
                t.set(true);
            });

            let mut timer = pin!(sleep(Duration::from_millis(10)));
            let mut send = pin!(a.send_to(b"ping".to_vec(), b_addr));
            let mut recv = pin!(b.recv_from(vec![0u8; 16]));
            let (mut timer_done, mut sent, mut received) = (false, false, false);
            let mut polls = 0u64;
            poll_fn(|cx| {
                polls += 1;
                if !timer_done {
                    timer_done = timer.as_mut().poll(cx).is_ready();
                }
                if !sent {
                    if let Poll::Ready((res, _)) = send.as_mut().poll(cx) {
                        assert_eq!(res.unwrap(), 4);
                        sent = true;
                    }
                }
                if !received {
                    if let Poll::Ready((res, buf)) = recv.as_mut().poll(cx) {
                        let (n, _) = res.unwrap();
                        assert_eq!(&buf[..n], b"ping");
                        received = true;
                    }
                }
                if timer_done && sent && received && task_timer.get() {
                    return Poll::Ready(());
                }
                // Busy: wake itself, never waits for anything else.
                cx.waker().wake_by_ref();
                Poll::Pending
            })
            .await;
            assert!(polls > 1);
        });
    });
}
