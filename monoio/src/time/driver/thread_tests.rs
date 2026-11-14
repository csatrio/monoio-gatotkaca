//! Timers that move between threads (`sync`): see "Threads" in `entry.rs`.

use std::{
    future::{poll_fn, Future},
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant as StdInstant},
};

use super::Handle;
use crate::{
    time::{sleep, Deadline, Sleep},
    utils::thread_id::get_current_thread_id,
};

fn runtime() -> crate::Runtime<crate::time::TimeDriver<crate::IoUringDriver>> {
    crate::RuntimeBuilder::<crate::IoUringDriver>::new()
        .enable_timer()
        .build()
        .expect("runtime")
}

/// Polls `f` once with a waker that does nothing.
fn poll_once<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

/// Whether the current runtime's wheel holds no timer.
fn wheel_is_empty() -> bool {
    Handle::current().lock().poll_at().is_none()
}

/// Runs `f` on this thread (no runtime), parking the thread between polls.
fn block_on_plain<F: Future>(f: F) -> F::Output {
    struct Unpark(thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut f = std::pin::pin!(f);
    loop {
        if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
            return v;
        }
        thread::park_timeout(Duration::from_secs(5));
    }
}

/// A sleep registered on runtime A and polled on runtime B moves to B's wheel, fires there
/// once, and leaves A's wheel empty.
#[test]
fn sleep_moves_to_the_polling_runtime() {
    let (to_b, from_a) = mpsc::channel::<Pin<Box<Sleep>>>();
    let (done_tx, done_rx) = mpsc::channel::<()>();

    let a = thread::spawn(move || {
        runtime().block_on(async move {
            let ring_a = get_current_thread_id();
            let mut s = Box::pin(sleep(Duration::from_millis(100)));
            assert!(poll_once(s.as_mut()).is_pending());
            assert_eq!(s.wheel_ring(), ring_a);
            assert!(!wheel_is_empty());
            to_b.send(s).unwrap();
            // Block this runtime until B is done: A must not fire the moved timer.
            done_rx.recv().unwrap();
            assert!(wheel_is_empty(), "the moved timer is still on A's wheel");
            ring_a
        })
    });

    let b = thread::spawn(move || {
        runtime().block_on(async move {
            let ring_b = get_current_thread_id();
            let mut s = from_a.recv().unwrap();
            let start = StdInstant::now();
            crate::time::timeout(Duration::from_secs(5), s.as_mut())
                .await
                .expect("the moved sleep fired");
            assert!(start.elapsed() < Duration::from_secs(2));
            assert!(s.is_elapsed());
            assert_eq!(s.wheel_ring(), ring_b);
            // Fired once: it stays elapsed and is in no wheel.
            assert!(poll_once(s.as_mut()).is_ready());
            assert!(wheel_is_empty());
            done_tx.send(()).unwrap();
            ring_b
        })
    });

    let ring_b = b.join().unwrap();
    let ring_a = a.join().unwrap();
    assert_ne!(ring_a, ring_b);
}

/// Registered timers dropped on another thread unlink themselves from their wheel, also while
/// the wheel fires others.
#[test]
fn sleeps_dropped_on_another_thread() {
    const N: usize = 2000;
    let (to_dropper, from_a) = mpsc::channel::<Vec<Pin<Box<Sleep>>>>();
    let dropper = thread::spawn(move || {
        for batch in from_a {
            drop(batch);
        }
    });
    runtime().block_on(async move {
        for round in 0..5u64 {
            let mut batch = Vec::with_capacity(N);
            for i in 0..N as u64 {
                // Spread over the next few milliseconds, so the wheel fires some of them while
                // the other thread drops the rest.
                let mut s = Box::pin(sleep(Duration::from_millis(1 + (i + round) % 8)));
                assert!(poll_once(s.as_mut()).is_pending());
                batch.push(s);
            }
            to_dropper.send(batch).unwrap();
            sleep(Duration::from_millis(15)).await;
        }
        drop(to_dropper);
        sleep(Duration::from_millis(20)).await;
        assert!(wheel_is_empty());
    });
    dropper.join().unwrap();
}

/// A sleep polled on a thread without a runtime registers on its runtime's wheel in place and
/// wakes that runtime, which fires it on time although it parked for longer.
#[test]
fn sleep_polled_without_a_runtime() {
    let (to_plain, from_a) = mpsc::channel::<Sleep>();
    let a = thread::spawn(move || {
        runtime().block_on(async move {
            to_plain.send(sleep(Duration::from_millis(100))).unwrap();
            // Parks for up to 2 s: only the wake from the plain thread makes it fire the
            // 100 ms sleep in time.
            sleep(Duration::from_secs(2)).await;
        })
    });
    let s = from_a.recv().unwrap();
    let start = StdInstant::now();
    block_on_plain(s);
    let took = start.elapsed();
    assert!(took < Duration::from_millis(1000), "fired after {took:?}");
    a.join().unwrap();
}

/// A deadline armed on A can be disarmed and re-armed on B: it moves to B's wheel and expires
/// there.
#[test]
fn deadline_rearmed_on_another_runtime() {
    let (to_b, from_a) = mpsc::channel::<Pin<Box<Deadline>>>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let a = thread::spawn(move || {
        runtime().block_on(async move {
            let mut d = Box::pin(Deadline::new());
            d.as_mut().arm(Duration::from_secs(10));
            assert!(d.is_armed());
            assert_eq!(d.wheel_ring(), get_current_thread_id());
            to_b.send(d).unwrap();
            done_rx.recv().unwrap();
            assert!(wheel_is_empty());
        })
    });
    runtime().block_on(async move {
        let mut d = from_a.recv().unwrap();
        // In place on A's wheel: nothing moves for a disarm.
        d.as_mut().disarm();
        assert!(!d.is_armed());
        assert_ne!(d.wheel_ring(), get_current_thread_id());
        d.as_mut().arm(Duration::from_millis(30));
        assert_eq!(d.wheel_ring(), get_current_thread_id());
        let start = StdInstant::now();
        poll_fn(|cx| d.as_mut().poll_expired(cx)).await;
        assert!(start.elapsed() < Duration::from_secs(2));
        assert!(d.is_expired());
        d.as_mut().disarm();
        done_tx.send(()).unwrap();
    });
    a.join().unwrap();
}

/// Sleeps bounce between three runtimes, each polling every sleep it receives once (which moves
/// it to its wheel) and passing it on until it fired. Every sleep completes exactly once.
#[test]
fn sleeps_bounce_between_runtimes() {
    const RUNTIMES: usize = 3;
    const SLEEPS: usize = 300;
    let fired = Arc::new(AtomicUsize::new(0));
    let (txs, rxs): (Vec<_>, Vec<_>) = (0..RUNTIMES)
        .map(|_| mpsc::channel::<Pin<Box<Sleep>>>())
        .unzip();
    let start_tx = txs[0].clone();
    let threads: Vec<_> = rxs
        .into_iter()
        .enumerate()
        .map(|(i, rx)| {
            let next = txs[(i + 1) % RUNTIMES].clone();
            let fired = fired.clone();
            thread::spawn(move || {
                runtime().block_on(async move {
                    let deadline = StdInstant::now() + Duration::from_secs(20);
                    while fired.load(Ordering::SeqCst) < SLEEPS {
                        assert!(StdInstant::now() < deadline, "sleeps did not all fire");
                        while let Ok(mut s) = rx.try_recv() {
                            match poll_once(s.as_mut()) {
                                Poll::Ready(()) => {
                                    fired.fetch_add(1, Ordering::SeqCst);
                                }
                                Poll::Pending => {
                                    let _ = next.send(s);
                                }
                            }
                        }
                        // Lets this wheel run (and fire what moved here).
                        crate::time::sleep(Duration::from_millis(1)).await;
                    }
                })
            })
        })
        .collect();
    let creator = thread::spawn(move || {
        runtime().block_on(async move {
            for i in 0..SLEEPS as u64 {
                let mut s = Box::pin(sleep(Duration::from_millis(1 + i % 40)));
                let _ = poll_once(s.as_mut());
                start_tx.send(s).unwrap();
            }
        })
    });
    creator.join().unwrap();
    drop(txs);
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(fired.load(Ordering::SeqCst), SLEEPS);
}

/// A timer whose runtime is gone, polled on a thread that runs no timer-enabled runtime, panics
/// (as tokio's do after a shutdown) instead of waiting for a fire that nothing will make.
#[test]
#[should_panic(expected = "the runtime of this timer is gone")]
fn timer_of_a_gone_runtime_panics_without_a_runtime() {
    // Made inside the runtime (it needs its timer), returned unpolled.
    let s = runtime().block_on(async {
        let s = sleep(Duration::from_millis(50));
        Box::new(s)
    });
    block_on_plain(*s);
}

/// The same timer polled on another timer-enabled runtime moves there and fires.
#[test]
fn timer_of_a_gone_runtime_fires_on_another_runtime() {
    // Made inside the runtime (it needs its timer), returned unpolled.
    let s = runtime().block_on(async {
        let s = sleep(Duration::from_millis(20));
        Box::new(s)
    });
    runtime().block_on(async move {
        crate::time::timeout(Duration::from_secs(5), *s)
            .await
            .expect("fired on the new runtime");
    });
}

/// Timers polled on runtime A, with wakers held outside A's tasks, when A is dropped: the drop
/// takes the wakers out of the wheel and wakes them (issue #63), and leaves each entry
/// registered at its tick, so on runtime B the `Sleep` fires at its deadline (not earlier) and
/// the armed `Deadline` still expires.
#[test]
fn polled_timers_of_a_dropped_runtime_keep_their_deadlines() {
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let start = StdInstant::now();
    let (mut s, mut d) = runtime().block_on(async {
        let mut s = Box::pin(sleep(Duration::from_millis(60)));
        let mut d = Box::pin(Deadline::new());
        d.as_mut().arm(Duration::from_millis(60));
        let mut cx = Context::from_waker(&waker);
        assert!(s.as_mut().poll(&mut cx).is_pending());
        assert!(d.as_mut().poll_expired(&mut cx).is_pending());
        (s, d)
    });
    // A is gone: both wakers were woken once and are no longer in the entries.
    assert_eq!(count.0.load(Ordering::SeqCst), 2);
    assert_eq!(Arc::strong_count(&count), 2, "a waker stayed in A's wheel");
    assert!(!s.is_elapsed());
    assert!(d.is_armed() && !d.is_expired());
    runtime().block_on(async move {
        crate::time::timeout(Duration::from_secs(5), s.as_mut())
            .await
            .expect("the sleep fired on the new runtime");
        assert!(start.elapsed() >= Duration::from_millis(60), "fired early");
        crate::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| d.as_mut().poll_expired(cx)),
        )
        .await
        .expect("the deadline expired on the new runtime");
        assert!(wheel_is_empty());
    });
}
