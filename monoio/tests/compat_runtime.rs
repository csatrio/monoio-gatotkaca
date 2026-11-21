//! The tokio-shaped runtime (`multi_thread::compat`): placement, context, shutdown.
#![cfg(feature = "sync")]

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc, Barrier,
    },
    thread,
    time::Duration,
};

use monoio::multi_thread::{
    compat::{spawn, spawn_blocking, Builder, Handle, RuntimeFlavor},
    worker_index,
};

fn multi(n: usize) -> monoio::multi_thread::compat::Runtime {
    Builder::new_multi_thread()
        .worker_threads(n)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn block_on_and_spawn_multi() {
    let rt = multi(2);
    assert_eq!(rt.handle().runtime_flavor(), RuntimeFlavor::MultiThread);
    let out = rt.block_on(async {
        // `block_on` runs on this thread, not on a worker.
        assert_eq!(worker_index(), None);
        let h = spawn(async { worker_index() });
        h.await.unwrap()
    });
    assert!(matches!(out, Some(0 | 1)));
}

#[test]
fn spawn_from_outside_any_context_runs_on_workers() {
    let rt = multi(2);
    let (tx, rx) = mpsc::channel();
    // No `block_on` running: the workers run the task anyway.
    rt.spawn(async move {
        tx.send(worker_index()).unwrap();
    });
    let w = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert!(w.is_some());
}

/// 10k tasks spawned from `block_on` (not a worker) spread over the workers within ±10 %.
#[test]
fn placement_spreads_from_block_on() {
    let n = 4;
    let rt = multi(n);
    let per = rt.block_on(async move {
        let gate = Arc::new(Barrier::new(1));
        let counts: Arc<Vec<AtomicUsize>> = Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
        let mut hs = Vec::new();
        for _ in 0..10_000 {
            let c = counts.clone();
            let _g = gate.clone();
            hs.push(spawn(async move {
                c[worker_index().unwrap()].fetch_add(1, Ordering::Relaxed);
                // Stay alive a while so the loads stay counted.
                monoio::time::sleep(Duration::from_millis(50)).await;
            }));
        }
        for h in hs {
            h.await.unwrap();
        }
        counts
            .iter()
            .map(|c| c.load(Ordering::Relaxed))
            .collect::<Vec<_>>()
    });
    let mean = 10_000 / n;
    for (i, c) in per.iter().enumerate() {
        assert!(
            c.abs_diff(mean) * 10 <= mean,
            "worker {i}: {c} tasks, mean {mean}: {per:?}"
        );
    }
}

/// From a worker, tasks stay local within the slack and then spread.
#[test]
fn placement_from_a_worker_prefers_it_then_spreads() {
    let n = 4;
    let rt = multi(n);
    let per = rt.block_on(async move {
        spawn(async move {
            let me = worker_index().unwrap();
            let counts: Arc<Vec<AtomicUsize>> =
                Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
            let mut hs = Vec::new();
            // A few stay local.
            for _ in 0..4 {
                hs.push(spawn(async move { worker_index().unwrap() }));
            }
            let first: Vec<usize> = {
                let mut v = Vec::new();
                for h in hs.drain(..) {
                    v.push(h.await.unwrap());
                }
                v
            };
            assert!(first.iter().all(|&w| w == me), "{first:?} vs {me}");
            let mut hs = Vec::new();
            for _ in 0..10_000 {
                let c = counts.clone();
                hs.push(spawn(async move {
                    c[worker_index().unwrap()].fetch_add(1, Ordering::Relaxed);
                    monoio::time::sleep(Duration::from_millis(50)).await;
                }));
            }
            for h in hs {
                h.await.unwrap();
            }
            counts
                .iter()
                .map(|c| c.load(Ordering::Relaxed))
                .collect::<Vec<_>>()
        })
        .await
        .unwrap()
    });
    let mean = 10_000 / n;
    for (i, c) in per.iter().enumerate() {
        // The spawning worker keeps up to an eighth (plus the slack) more.
        assert!(
            c.abs_diff(mean) * 100 <= mean * 15,
            "worker {i}: {c} tasks, mean {mean}: {per:?}"
        );
    }
}

struct DropCount(Arc<AtomicUsize>);
impl Drop for DropCount {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// Dropping the runtime cancels the tasks parked on every worker: futures dropped, handles
/// cancelled.
#[test]
fn shutdown_cancels_per_core_tasks() {
    let rt = multi(3);
    let dropped = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..300)
        .map(|_| {
            let d = DropCount(dropped.clone());
            rt.spawn(async move {
                let _d = d;
                std::future::pending::<()>().await;
            })
        })
        .collect();
    // Let them start.
    thread::sleep(Duration::from_millis(100));
    drop(rt);
    assert_eq!(dropped.load(Ordering::SeqCst), 300);
    let other = multi(1);
    other.block_on(async move {
        for h in handles {
            assert!(h.await.unwrap_err().is_cancelled());
        }
    });
}

/// Records whether its drop ran with the compat runtime current (as a cancellation by the
/// shutdown does, on the worker).
struct DropInContext {
    with: Arc<AtomicUsize>,
    without: Arc<AtomicUsize>,
}
impl Drop for DropInContext {
    fn drop(&mut self) {
        let n = if Handle::try_current().is_ok() {
            &self.with
        } else {
            &self.without
        };
        n.fetch_add(1, Ordering::SeqCst);
    }
}

/// Tasks spawned from outside that still wait in the worker's inject queue (a local task keeps
/// it busy, so they are taken one per interval) are cancelled by the shutdown's sweep, with the
/// runtime current, not dropped later with the worker's ring.
#[test]
fn shutdown_cancels_remote_spawns_still_queued() {
    const N: usize = 2_000;
    let rt = multi(1);
    let with = Arc::new(AtomicUsize::new(0));
    let without = Arc::new(AtomicUsize::new(0));
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (started_tx, started_rx) = mpsc::channel::<()>();
    // Holds the worker until every spawn is queued, then keeps its local queue busy.
    rt.spawn(async move {
        started_tx.send(()).unwrap();
        go_rx.recv().unwrap();
        loop {
            monoio::task::yield_now().await;
        }
    });
    started_rx.recv().unwrap();
    for _ in 0..N {
        let d = DropInContext {
            with: with.clone(),
            without: without.clone(),
        };
        rt.spawn(async move {
            let _d = d;
            std::future::pending::<()>().await;
        });
    }
    go_tx.send(()).unwrap();
    // Let the worker take the spawns into its inject queue.
    thread::sleep(Duration::from_millis(50));
    drop(rt);
    assert_eq!(
        without.load(Ordering::SeqCst),
        0,
        "dropped without the runtime current"
    );
    assert_eq!(with.load(Ordering::SeqCst), N);
}

#[test]
fn spawn_after_shutdown_is_cancelled() {
    let rt = multi(2);
    let handle = rt.handle().clone();
    rt.shutdown_timeout(Duration::from_secs(5));
    let h = handle.spawn(async { 1 });
    let other = Builder::new_current_thread().build().unwrap();
    assert!(other.block_on(h).unwrap_err().is_cancelled());
}

#[test]
fn current_thread_runs_tasks_inside_block_on() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    assert_eq!(rt.handle().runtime_flavor(), RuntimeFlavor::CurrentThread);
    let me = thread::current().id();
    // Spawned outside `block_on`: queued until it runs.
    let early = rt.spawn(async move { thread::current().id() });
    let out = rt.block_on(async move {
        let inner = spawn(async move { thread::current().id() });
        (early.await.unwrap(), inner.await.unwrap())
    });
    assert_eq!(out, (me, me));
}

#[test]
fn current_thread_spawn_from_another_thread_wakes_block_on() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let handle = rt.handle().clone();
    let me = thread::current().id();
    let out = rt.block_on(async move {
        let (tx, rx) = futures::channel::oneshot::channel();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            let h = handle.spawn(async move { thread::current().id() });
            tx.send(h).unwrap();
        });
        rx.await.unwrap().await.unwrap()
    });
    assert_eq!(out, me);
}

#[test]
fn current_thread_drop_cancels_tasks() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let d = DropCount(dropped.clone());
    let h = rt.block_on(async move {
        let h = spawn(async move {
            let _d = d;
            std::future::pending::<()>().await;
        });
        monoio::task::yield_now().await;
        // Returned unawaited on purpose: the runtime's drop must cancel it.
        Some(h)
    });
    let h = h.unwrap();
    let queued = {
        let d = DropCount(dropped.clone());
        rt.spawn(async move {
            let _d = d;
        })
    };
    drop(rt);
    assert_eq!(dropped.load(Ordering::SeqCst), 2);
    let other = Builder::new_current_thread().build().unwrap();
    other.block_on(async move {
        assert!(h.await.unwrap_err().is_cancelled());
        assert!(queued.await.unwrap_err().is_cancelled());
    });
}

#[test]
fn handle_current_and_enter() {
    assert!(Handle::try_current().unwrap_err().is_missing_context());
    let rt = multi(1);
    {
        let _g = rt.enter();
        let h = Handle::current();
        assert_eq!(h.runtime_flavor(), RuntimeFlavor::MultiThread);
        // `spawn` works from an entered plain thread.
        let (tx, rx) = mpsc::channel();
        spawn(async move { tx.send(1).unwrap() });
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), 1);
    }
    assert!(Handle::try_current().is_err());
    // On a worker.
    let ok = rt.block_on(async {
        spawn(async { Handle::try_current().is_ok() })
            .await
            .unwrap()
    });
    assert!(ok);
}

#[test]
fn block_on_from_foreign_threads() {
    let rt = multi(2);
    let handle = rt.handle().clone();
    let ts: Vec<_> = (0..4)
        .map(|i| {
            let h = handle.clone();
            thread::spawn(move || {
                h.block_on(async move { spawn(async move { i * 2 }).await.unwrap() })
            })
        })
        .collect();
    let mut out: Vec<_> = ts.into_iter().map(|t| t.join().unwrap()).collect();
    out.sort();
    assert_eq!(out, vec![0, 2, 4, 6]);
}

#[test]
fn spawn_blocking_has_the_runtime_entered() {
    let rt = multi(1);
    let flavor = rt.block_on(async {
        spawn_blocking(|| {
            // tokio's pattern: back into async from a blocking thread.
            Handle::current().block_on(async { spawn(async { 7 }).await.unwrap() })
        })
        .await
        .unwrap()
    });
    assert_eq!(flavor, 7);
    // From outside any context.
    assert_eq!(rt.block_on(rt.spawn_blocking(|| 3)).unwrap(), 3);
}

#[test]
#[should_panic(expected = "Cannot start a runtime from within a runtime")]
fn block_on_inside_block_on_panics() {
    let rt = multi(1);
    let h = rt.handle().clone();
    rt.block_on(async move { h.block_on(async {}) });
}

#[test]
fn abort_a_placed_task() {
    let rt = multi(2);
    rt.block_on(async {
        let h = spawn(std::future::pending::<()>());
        h.abort();
        assert!(h.await.unwrap_err().is_cancelled());
    });
}

#[test]
fn panic_in_a_placed_task_reaches_its_handle() {
    let rt = multi(2);
    rt.block_on(async {
        let h = spawn(async { panic!("boom") });
        assert!(h.await.unwrap_err().is_panic());
        // The worker is still alive.
        assert_eq!(spawn(async { 5 }).await.unwrap(), 5);
    });
}

#[test]
fn thread_hooks_and_names() {
    let started = Arc::new(AtomicUsize::new(0));
    let s = started.clone();
    let rt = Builder::new_multi_thread()
        .worker_threads(3)
        .thread_name("compat-w")
        .on_thread_start(move || {
            s.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    let name = rt.block_on(async {
        spawn(async { thread::current().name().map(str::to_owned) })
            .await
            .unwrap()
    });
    assert_eq!(name.as_deref(), Some("compat-w"));
    // The task may finish on the first worker before the others ran their hook (#1336):
    // wait, bounded, until all three have started.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while started.load(Ordering::SeqCst) < 3 && std::time::Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(started.load(Ordering::SeqCst) >= 3);
}

/// Review finding: a short `block_on` on another thread must not take over the wakeup of a
/// long one, or a spawn from a third thread is never started.
#[test]
fn current_thread_two_block_ons_both_get_woken() {
    let rt = Arc::new(Builder::new_current_thread().enable_all().build().unwrap());
    let (tx, rx) = futures::channel::oneshot::channel::<u32>();
    let (done_tx, done_rx) = mpsc::channel();
    let a = {
        let rt = rt.clone();
        thread::spawn(move || {
            let v = rt.block_on(rx).unwrap();
            done_tx.send(v).unwrap();
        })
    };
    thread::sleep(Duration::from_millis(50));
    // B: a short block_on while A waits.
    let h = rt.handle().clone();
    thread::spawn(move || h.block_on(async {})).join().unwrap();
    // C: a spawn from outside any block_on.
    let h = rt.handle().clone();
    thread::spawn(move || {
        drop(h.spawn(async move { tx.send(7).unwrap() }));
    })
    .join()
    .unwrap();
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 7);
    a.join().unwrap();
}

/// Review finding: a current-thread task left on another thread's ring is cancelled when
/// that thread next enters a `block_on` (of any compat runtime) after the runtime shut down.
#[test]
fn current_thread_task_on_another_thread_cancelled_at_its_next_block_on() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let h = rt.handle().clone();
    let (jh_tx, jh_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let b = thread::spawn(move || {
        let jh = h
            .block_on(async { Some(spawn(std::future::pending::<()>())) })
            .unwrap();
        jh_tx.send(jh).unwrap();
        go_rx.recv().unwrap();
        // Another runtime's block_on on this thread prunes (and sweeps) the dead ring.
        Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {});
    });
    let jh = jh_rx.recv().unwrap();
    drop(rt);
    go_tx.send(()).unwrap();
    b.join().unwrap();
    let other = Builder::new_current_thread().build().unwrap();
    assert!(other.block_on(jh).unwrap_err().is_cancelled());
}

/// Review finding: with the tracked list just below its capacity, spawning stays O(1).
#[test]
fn many_live_tasks_keep_spawn_cheap() {
    let rt = multi(1);
    let elapsed = rt.block_on(async {
        spawn(async {
            let mut parked = Vec::new();
            for _ in 0..65_534 {
                parked.push(spawn(std::future::pending::<()>()));
            }
            let start = std::time::Instant::now();
            for i in 0..20_000u32 {
                spawn(async move { i }).await.unwrap();
            }
            let e = start.elapsed();
            for p in &parked {
                p.abort();
            }
            e
        })
        .await
        .unwrap()
    });
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

/// Review finding: a shutdown through the native handle also cancels later spawns (the race it
/// fixed, a spawn adopted between a worker's sweep and its exit, is timing-dependent).
#[test]
fn native_shutdown_closes_the_compat_runtime() {
    let rt = multi(2);
    rt.handle().workers().unwrap().shutdown();
    thread::sleep(Duration::from_millis(100));
    let h = rt.spawn(std::future::pending::<()>());
    let other = Builder::new_current_thread().build().unwrap();
    assert!(other.block_on(h).unwrap_err().is_cancelled());
}

/// Review finding: after a native shutdown, dropping the runtime still waits for the workers.
#[test]
fn drop_after_native_shutdown_waits_for_workers() {
    let stopped = Arc::new(AtomicUsize::new(0));
    let s = stopped.clone();
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .on_thread_stop(move || {
            thread::sleep(Duration::from_millis(200));
            s.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    rt.handle().workers().unwrap().shutdown();
    thread::sleep(Duration::from_millis(50));
    drop(rt);
    // The two workers, and the blocking pool's core thread (the drop waits a grace for it).
    assert_eq!(stopped.load(Ordering::SeqCst), 3);
}

/// Review finding: a short `block_on` on another thread, still alive afterwards, does not take
/// the foreign spawns meant for the long-running one.
#[test]
fn current_thread_short_block_on_does_not_strand_spawns() {
    let rt = Arc::new(Builder::new_current_thread().enable_all().build().unwrap());
    let (tx, rx) = futures::channel::mpsc::unbounded::<u32>();
    let (done_tx, done_rx) = mpsc::channel();
    let a = {
        let rt = rt.clone();
        thread::spawn(move || {
            use futures::StreamExt;
            let got: Vec<u32> = rt.block_on(async {
                // Keep this ring busy while the spawns and B's `block_on` happen.
                thread::sleep(Duration::from_millis(300));
                rx.take(8).collect().await
            });
            done_tx.send(got.len()).unwrap();
        })
    };
    thread::sleep(Duration::from_millis(50));
    for i in 0..8u32 {
        let tx = tx.clone();
        drop(rt.spawn(async move {
            monoio::task::yield_now().await;
            tx.unbounded_send(i).unwrap();
        }));
    }
    // B: a short block_on, then stays alive outside it.
    let (b_done, b_wait) = mpsc::channel::<()>();
    let h = rt.handle().clone();
    let b = thread::spawn(move || {
        h.block_on(async {});
        let _ = b_wait.recv_timeout(Duration::from_secs(5));
    });
    assert_eq!(done_rx.recv_timeout(Duration::from_secs(5)).unwrap(), 8);
    drop(b_done);
    a.join().unwrap();
    b.join().unwrap();
}

/// Review finding: a caught out-of-order `EnterGuard` panic leaves the context as it was, so
/// the other guard still drops cleanly.
#[test]
fn out_of_order_enter_guard_leaves_context_intact() {
    let rt1 = multi(1);
    let rt2 = multi(1);
    let a = rt1.enter();
    let b = rt2.enter();
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || drop(a)));
    assert!(r.is_err());
    // rt2 is still current; dropping its guard in order works.
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::MultiThread
    );
    drop(b);
}

// ===== #60: a current-thread task on another thread's ring at shutdown =====

/// Records the thread its value was dropped on.
struct DropProbe(Arc<std::sync::Mutex<Option<thread::ThreadId>>>);

impl Drop for DropProbe {
    fn drop(&mut self) {
        *self.0.lock().unwrap_or_else(|e| e.into_inner()) = Some(thread::current().id());
    }
}

type Dropped = Arc<std::sync::Mutex<Option<thread::ThreadId>>>;

/// A pending task that records where its future was dropped.
fn probed_pending() -> (
    Dropped,
    impl std::future::Future<Output = ()> + Send + 'static,
) {
    let dropped: Dropped = Arc::default();
    let probe = DropProbe(dropped.clone());
    (dropped, async move {
        let _probe = probe;
        std::future::pending::<()>().await
    })
}

/// Whether `jh` resolves cancelled within 5 s (waited on a plain executor thread).
fn resolves_cancelled(jh: monoio::task::JoinHandle<()>) -> bool {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(futures::executor::block_on(jh));
    });
    match rx.recv_timeout(Duration::from_secs(5)) {
        Ok(r) => r.unwrap_err().is_cancelled(),
        Err(_) => false,
    }
}

/// #60: a task on thread B, which is inside a `block_on` of the runtime when it shuts down on
/// another thread, is cancelled on B at once (the shutdown wakes B's `block_on`), not when B's
/// `block_on` returns.
#[test]
fn current_thread_shutdown_cancels_tasks_of_a_running_block_on() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let h = rt.handle().clone();
    let (dropped, fut) = probed_pending();
    let (jh_tx, jh_rx) = mpsc::channel();
    let (end_tx, end_rx) = futures::channel::oneshot::channel::<()>();
    let b = thread::spawn(move || {
        h.block_on(async move {
            jh_tx.send((spawn(fut), thread::current().id())).unwrap();
            // Stays inside `block_on` until the main thread checked the cancellation.
            let _ = end_rx.await;
        });
    });
    let (jh, b_id) = jh_rx.recv().unwrap();
    drop(rt);
    assert!(
        resolves_cancelled(jh),
        "the task was not cancelled while B ran its block_on"
    );
    assert_eq!(
        *dropped.lock().unwrap_or_else(|e| e.into_inner()),
        Some(b_id),
        "dropped on B, its ring's thread"
    );
    end_tx.send(()).unwrap();
    b.join().unwrap();
}

/// #60: when B's `block_on` returns right after the shutdown (its future is ready at the poll
/// the shutdown wakes), B's tasks are cancelled before `block_on` returns.
#[test]
fn current_thread_shutdown_cancels_tasks_before_block_on_returns() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let h = rt.handle().clone();
    let (dropped, fut) = probed_pending();
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (jh_tx, jh_rx) = mpsc::channel();
    let (done_tx, done_rx) = mpsc::channel();
    let b = {
        let (dropped, ready) = (dropped.clone(), ready.clone());
        thread::spawn(move || {
            h.block_on(async move {
                let mut jh = Some(spawn(fut));
                // Ready only once polled after `ready` is set; no wake of its own. The handle
                // goes out at the first poll, so `ready` is set only after that poll.
                std::future::poll_fn(|_| {
                    if let Some(jh) = jh.take() {
                        jh_tx.send(jh).unwrap();
                        return std::task::Poll::Pending;
                    }
                    if ready.load(Ordering::SeqCst) {
                        std::task::Poll::Ready(())
                    } else {
                        std::task::Poll::Pending
                    }
                })
                .await
            });
            // Back from `block_on`: the task's future is gone already.
            let gone = *dropped.lock().unwrap_or_else(|e| e.into_inner());
            done_tx.send(gone == Some(thread::current().id())).unwrap();
        })
    };
    let jh = jh_rx.recv().unwrap();
    ready.store(true, Ordering::SeqCst);
    // The shutdown's wake polls B's future first, which is ready: `block_on` returns.
    drop(rt);
    // Bounded: without the shutdown's wake B would stay in `block_on` (the thread is leaked).
    let gone = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the shutdown did not wake B's block_on");
    assert!(
        gone,
        "B's task was not cancelled before its block_on returned"
    );
    b.join().unwrap();
    assert!(resolves_cancelled(jh));
}

/// #60, accepted difference (documented in `compat.rs`): a task on thread B, which is not inside
/// a `block_on` of the runtime when it shuts down, is not cancelled by the shutdown (tokio drops
/// it there); it is cancelled on B when B exits (or at B's next compat `block_on`, see
/// `current_thread_task_on_another_thread_cancelled_at_its_next_block_on`).
#[test]
fn current_thread_shutdown_leaves_tasks_of_an_idle_thread_until_it_exits() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let h = rt.handle().clone();
    let (dropped, fut) = probed_pending();
    let (jh_tx, jh_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let b = thread::spawn(move || {
        // The handle is the output, awaited elsewhere.
        #[allow(clippy::async_yields_async)]
        let jh = h.block_on(async { spawn(fut) });
        jh_tx.send((jh, thread::current().id())).unwrap();
        // Idle (no `block_on`) through the shutdown, then exits.
        go_rx.recv().unwrap();
    });
    let (jh, b_id) = jh_rx.recv().unwrap();
    drop(rt);
    thread::sleep(Duration::from_millis(100));
    assert_eq!(
        *dropped.lock().unwrap_or_else(|e| e.into_inner()),
        None,
        "nothing runs B's ring while B is idle"
    );
    assert!(!jh.is_finished());
    go_tx.send(()).unwrap();
    b.join().unwrap();
    assert_eq!(
        *dropped.lock().unwrap_or_else(|e| e.into_inner()),
        Some(b_id),
        "dropped on B, when B exited"
    );
    assert!(resolves_cancelled(jh));
}

/// #60: the shutdown runs on B itself, inside B's `block_on` (the runtime dropped by the
/// `block_on`'s future), and the `block_on` returns at once: B's task is cancelled before the
/// `block_on` returns (its lease sweeps the ring the shutdown took off B's list).
#[test]
fn current_thread_shutdown_inside_block_on_cancels_before_it_returns() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let h = rt.handle().clone();
    let (dropped, fut) = probed_pending();
    let (gone, jh) = thread::spawn(move || {
        // The handle is the output, awaited elsewhere.
        #[allow(clippy::async_yields_async)]
        let jh = h.block_on(async move {
            let jh = spawn(fut);
            // The task runs (and parks) before the shutdown.
            monoio::time::sleep(Duration::from_millis(10)).await;
            drop(rt);
            jh
        });
        let gone = *dropped.lock().unwrap_or_else(|e| e.into_inner());
        (gone == Some(thread::current().id()), jh)
    })
    .join()
    .unwrap();
    assert!(
        gone,
        "B's task was not cancelled before its block_on returned"
    );
    assert!(resolves_cancelled(jh));
}
