//! `task::LocalSet`, `task::spawn_local`.
//!
//! Adapted from tokio 1.54.1 tests/task_local_set.rs (MIT).
//!
//! Every monoio task is local, so tokio's `multi_thread` flavor tests run on the (single
//! thread) monoio runtime: their "runs on the runtime thread" checks still apply. monoio's
//! `LocalSet` is not a future: tokio's `local.await` (drive the set until all its tasks are
//! done) becomes `local.run_until(<await the tasks>)`.
//!
// skipped: enter_guard_spawn — no `LocalSet::enter`
// skipped: block_in_place_cases::local_threadpool_blocking_in_place — monoio's `block_in_place` runs `f` inline and never panics (no multi-thread runtime)
// skipped: block_in_place_cases::block_in_place_in_run_until_mt — same (`block_in_place` never panics)
// skipped: block_in_place_cases::block_in_place_in_spawn_local_mt — same
// skipped: block_in_place_cases::block_in_place_in_spawn_local_drop_mt — same
// skipped: block_in_place_cases::block_in_place_in_run_until_ct — same
// skipped: block_in_place_cases::block_in_place_in_spawn_local_ct — same
// skipped: block_in_place_cases::block_in_place_in_spawn_local_drop_ct — same
// skipped: join_local_future_elsewhere — `tokio::spawn` onto another worker thread; monoio tasks never migrate
// skipped: localset_in_thread_local — needs a runtime `Handle`
// skipped: drop_cancels_tasks — dropping the set after `block_on` returned cancels only at the task's next poll, and dropping the runtime does not cancel tasks (deviation by design)
// skipped: unstable::shutdown_on_panic — no `unhandled_panic`
// skipped: unstable::run_until_does_not_get_own_budget — tokio's coop budget semantics
//
// Adapted:
// - drop_cancels_remote_tasks, local_tasks_wake_join_all: the tasks are spawned on the set
//   inside the runtime: `LocalSet::spawn_local` outside a runtime panics (library bug; see
//   `spawn_local_before_runtime_starts_on_run`, ignored).
// - sleep_with_local_enter_guard: without the guard (no `LocalSet::enter`).

use std::{
    cell::{Cell, RefCell},
    sync::atomic::{AtomicBool, AtomicUsize, Ordering, Ordering::SeqCst},
    time::Duration,
};

use futures::{
    channel::{mpsc, oneshot},
    future::{pending, ready},
    FutureExt, StreamExt,
};
use monoio::{
    task::{self, LocalSet},
    time::{self, timeout, TimeDriver},
    IoUringDriver, Runtime, RuntimeBuilder,
};

fn rt() -> Runtime<TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// A bound on every wait that a bug would turn into a hang.
const LIMIT: Duration = Duration::from_secs(5);

/// `#[tokio::test]`: run `fut` on a fresh runtime, bounded by [`LIMIT`].
fn run<F: std::future::Future<Output = ()>>(fut: F) {
    rt().block_on(async move { timeout(LIMIT, fut).await.expect("test timed out") });
}

thread_local! {
    static ON_RT_THREAD: Cell<bool> = const { Cell::new(false) };
}

fn on_rt_thread() -> bool {
    ON_RT_THREAD.with(|cell| cell.get())
}

#[test]
fn local_current_thread_scheduler() {
    run(async {
        LocalSet::new()
            .run_until(async {
                task::spawn_local(async {}).await.unwrap();
            })
            .await;
    });
}

#[test]
fn local_threadpool() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        LocalSet::new()
            .run_until(async {
                assert!(on_rt_thread());
                task::spawn_local(async {
                    assert!(on_rt_thread());
                })
                .await
                .unwrap();
            })
            .await;
    });
}

#[test]
fn localset_future_threadpool() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        let local = LocalSet::new();
        let h = local.spawn_local(async move {
            assert!(on_rt_thread());
        });
        local.run_until(h).await.unwrap();
    });
}

#[test]
fn localset_future_timers() {
    static RAN1: AtomicBool = AtomicBool::new(false);
    static RAN2: AtomicBool = AtomicBool::new(false);

    run(async {
        let local = LocalSet::new();
        let h1 = local.spawn_local(async move {
            time::sleep(Duration::from_millis(5)).await;
            RAN1.store(true, Ordering::SeqCst);
        });
        let h2 = local.spawn_local(async move {
            time::sleep(Duration::from_millis(10)).await;
            RAN2.store(true, Ordering::SeqCst);
        });
        local
            .run_until(async {
                h1.await.unwrap();
                h2.await.unwrap();
            })
            .await;
        assert!(RAN1.load(Ordering::SeqCst));
        assert!(RAN2.load(Ordering::SeqCst));
    });
}

#[test]
fn localset_future_drives_all_local_futs() {
    static RAN1: AtomicBool = AtomicBool::new(false);
    static RAN2: AtomicBool = AtomicBool::new(false);
    static RAN3: AtomicBool = AtomicBool::new(false);

    run(async {
        let local = LocalSet::new();
        let h1 = local.spawn_local(async move {
            task::spawn_local(async {
                task::yield_now().await;
                RAN3.store(true, Ordering::SeqCst);
            });
            task::yield_now().await;
            RAN1.store(true, Ordering::SeqCst);
        });
        let h2 = local.spawn_local(async move {
            task::yield_now().await;
            RAN2.store(true, Ordering::SeqCst);
        });
        local
            .run_until(async {
                h1.await.unwrap();
                h2.await.unwrap();
                // The detached nested task (bounded by `run`'s timeout).
                while !RAN3.load(Ordering::SeqCst) {
                    time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await;
        assert!(RAN1.load(Ordering::SeqCst));
        assert!(RAN2.load(Ordering::SeqCst));
        assert!(RAN3.load(Ordering::SeqCst));
    });
}

#[test]
fn local_threadpool_timer() {
    // This test ensures that runtime services like the timer are properly set for the local
    // task set.
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        LocalSet::new()
            .run_until(async {
                assert!(on_rt_thread());
                let join = task::spawn_local(async move {
                    assert!(on_rt_thread());
                    time::sleep(Duration::from_millis(10)).await;
                    assert!(on_rt_thread());
                });
                join.await.unwrap();
            })
            .await;
    });
}

#[cfg(feature = "sync")]
#[test]
fn local_threadpool_blocking_run() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .attach_thread_pool(Box::new(monoio::blocking::DefaultThreadPool::new(2)))
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        timeout(
            LIMIT,
            LocalSet::new().run_until(async {
                assert!(on_rt_thread());
                let join = task::spawn_local(async move {
                    assert!(on_rt_thread());
                    task::spawn_blocking(|| {
                        assert!(
                            !on_rt_thread(),
                            "blocking must not run on the local task set's thread"
                        );
                    })
                    .await
                    .unwrap();
                    assert!(on_rt_thread());
                });
                join.await.unwrap();
            }),
        )
        .await
        .expect("test timed out");
    });
}

#[test]
fn all_spawns_are_local() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        LocalSet::new()
            .run_until(async {
                assert!(on_rt_thread());
                let handles = (0..128)
                    .map(|_| {
                        task::spawn_local(async {
                            assert!(on_rt_thread());
                        })
                    })
                    .collect::<Vec<_>>();
                for joined in futures::future::join_all(handles).await {
                    joined.unwrap();
                }
            })
            .await;
    });
}

#[test]
fn nested_spawn_is_local() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        LocalSet::new()
            .run_until(async {
                assert!(on_rt_thread());
                task::spawn_local(async {
                    assert!(on_rt_thread());
                    task::spawn_local(async {
                        assert!(on_rt_thread());
                        task::spawn_local(async {
                            assert!(on_rt_thread());
                            task::spawn_local(async {
                                assert!(on_rt_thread());
                            })
                            .await
                            .unwrap();
                        })
                        .await
                        .unwrap();
                    })
                    .await
                    .unwrap();
                })
                .await
                .unwrap();
            })
            .await;
    });
}

/// Runs a test function in a separate thread, and panics if the test does not complete within
/// the specified timeout, or if the test function panics.
fn with_timeout(timeout: Duration, f: impl FnOnce() + Send + 'static) {
    use std::sync::mpsc::RecvTimeoutError;

    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        f();
        done_tx.send(()).unwrap();
    });

    match done_rx.recv_timeout(timeout) {
        Err(RecvTimeoutError::Timeout) => panic!(
            "test did not complete within {timeout:?} seconds, \
             we have (probably) entered an infinite loop!",
        ),
        Err(RecvTimeoutError::Disconnected) => {}
        Ok(()) => {}
    }

    thread.join().expect("test thread should not panic!")
}

/// `sync` only: `drop(tx)` wakes the task after `block_on` returned, which without `sync`
/// panics ("waker can only be sent across threads", upstream monoio behaviour).
#[cfg(feature = "sync")]
#[test]
fn drop_cancels_remote_tasks() {
    // This test reproduces tokio issue #1885.
    with_timeout(LIMIT, || {
        let (tx, mut rx) = mpsc::channel::<()>(1024);

        let mut rt = rt();

        let local = LocalSet::new();
        local.block_on(&mut rt, async {
            local.spawn_local(async move { while rx.next().await.is_some() {} });
            time::sleep(Duration::from_millis(1)).await;
        });

        drop(tx);

        // This enters an infinite loop if the remote notified tasks are not properly
        // cancelled.
        drop(local);
    });
}

#[test]
fn local_tasks_wake_join_all() {
    // This test reproduces tokio issue #2460.
    with_timeout(LIMIT, || {
        use futures::future::join_all;

        let mut rt = rt();
        let set = LocalSet::new();

        set.block_on(&mut rt, async {
            let mut handles = Vec::new();
            for _ in 1..=128 {
                handles.push(set.spawn_local(async move {
                    task::spawn_local(async move {}).await.unwrap();
                }));
            }
            join_all(handles).await
        });
    });
}

#[test]
fn local_tasks_are_polled_after_tick() {
    // This test depends on timing, so we run it up to five times.
    for _ in 0..4 {
        let res = std::panic::catch_unwind(local_tasks_are_polled_after_tick_inner);
        if res.is_ok() {
            // success
            return;
        }
    }

    // Test failed 4 times. Try one more time without catching panics. If it fails again, the
    // test fails.
    local_tasks_are_polled_after_tick_inner();
}

fn local_tasks_are_polled_after_tick_inner() {
    // Reproduces tokio issues #1899 and #1900

    static RX1: AtomicUsize = AtomicUsize::new(0);
    static RX2: AtomicUsize = AtomicUsize::new(0);
    const EXPECTED: usize = 500;

    RX1.store(0, SeqCst);
    RX2.store(0, SeqCst);

    run(async {
        let (tx, mut rx) = mpsc::unbounded();

        let local = LocalSet::new();

        local
            .run_until(async {
                let task2 = monoio::spawn(async move {
                    // Wait a bit
                    time::sleep(Duration::from_millis(10)).await;

                    let mut oneshots = Vec::with_capacity(EXPECTED);

                    // Send values
                    for _ in 0..EXPECTED {
                        let (oneshot_tx, oneshot_rx) = oneshot::channel();
                        oneshots.push(oneshot_tx);
                        tx.unbounded_send(oneshot_rx).unwrap();
                    }

                    time::sleep(Duration::from_millis(10)).await;

                    for tx in oneshots.drain(..) {
                        tx.send(()).unwrap();
                    }

                    loop {
                        time::sleep(Duration::from_millis(20)).await;
                        let rx1 = RX1.load(SeqCst);
                        let rx2 = RX2.load(SeqCst);

                        if rx1 == EXPECTED && rx2 == EXPECTED {
                            break;
                        }
                    }
                });

                while let Some(oneshot) = rx.next().await {
                    RX1.fetch_add(1, SeqCst);

                    task::spawn_local(async move {
                        oneshot.await.unwrap();
                        RX2.fetch_add(1, SeqCst);
                    });
                }

                task2.await.unwrap();
            })
            .await;
    });
}

#[test]
fn acquire_mutex_in_drop() {
    run(async {
        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel::<()>();
        let local = LocalSet::new();

        local.spawn_local(async move {
            let _ = rx2.await;
            unreachable!();
        });

        local.spawn_local(async move {
            let _ = rx1.await;
            tx2.send(()).unwrap();
            unreachable!();
        });

        // Spawn a task that will never notify
        local.spawn_local(async move {
            pending::<()>().await;
            tx1.send(()).unwrap();
        });

        // Tick the loop
        local
            .run_until(async {
                task::yield_now().await;
            })
            .await;

        // Drop the LocalSet
        drop(local);

        // monoio: let the aborted tasks be polled (and dropped) before the runtime goes.
        time::sleep(Duration::from_millis(1)).await;
    });
}

#[test]
fn spawn_wakes_localset() {
    run(async {
        let local = LocalSet::new();
        futures::select! {
            _ = local.run_until(pending::<()>()).fuse() => unreachable!(),
            ret = async { local.spawn_local(ready(())).await.unwrap()}.fuse() => ret
        }
    });
}

/// Checks that the task wakes up (tokio #5020; without tokio's `enter` guard).
#[test]
fn sleep_with_local_enter_guard() {
    run(async {
        let local = LocalSet::new();

        let (tx, rx) = oneshot::channel();

        local
            .run_until(async move {
                task::spawn_local(async move {
                    time::sleep(Duration::ZERO).await;

                    tx.send(()).expect("failed to send");
                });
                assert_eq!(rx.await, Ok(()));
            })
            .await;
    });
}

#[test]
fn store_local_set_in_thread_local_with_runtime() {
    thread_local! {
        static CURRENT: RtAndLocalSet = RtAndLocalSet::new();
    }

    struct RtAndLocalSet {
        rt: RefCell<Runtime<TimeDriver<IoUringDriver>>>,
        local: LocalSet,
    }

    impl RtAndLocalSet {
        fn new() -> RtAndLocalSet {
            RtAndLocalSet {
                rt: RefCell::new(rt()),
                local: LocalSet::new(),
            }
        }

        async fn inner_method(&self) {
            self.local
                .run_until(async move {
                    task::spawn_local(async {});
                })
                .await
        }

        fn method(&self) {
            self.rt.borrow_mut().block_on(self.inner_method());
        }
    }

    CURRENT.with(|f| {
        f.method();
    });
}

// ===== monoio-specific =====

/// Tasks spawned on a set before any runtime runs start when the set first runs (the
/// documented behaviour of `LocalSet::spawn_local` outside a runtime).
#[test]
#[ignore = "library bug: LocalSet::spawn_local outside a runtime panics in get_current_thread_id"]
fn spawn_local_before_runtime_starts_on_run() {
    let local = LocalSet::new();
    let h = local.spawn_local(async { 7u32 });
    let mut rt = rt();
    let v = local.block_on(&mut rt, async { timeout(LIMIT, h).await.unwrap().unwrap() });
    assert_eq!(v, 7);
}

/// Dropping a set inside the runtime cancels its started tasks at their next poll.
#[test]
fn drop_cancels_started_tasks_in_runtime() {
    use std::rc::Rc;

    run(async {
        let rc = Rc::new(());
        let local = LocalSet::new();
        let rc2 = rc.clone();
        let h = local.spawn_local(async move {
            let _rc2 = rc2;
            pending::<()>().await
        });
        local.run_until(task::yield_now()).await;
        assert_eq!(Rc::strong_count(&rc), 2);
        drop(local);
        assert!(h.await.unwrap_err().is_cancelled());
        assert_eq!(Rc::strong_count(&rc), 1);
    });
}

/// `block_in_place` runs its closure inline, in a `LocalSet` task too.
#[test]
fn block_in_place_runs_inline() {
    ON_RT_THREAD.with(|cell| cell.set(true));
    run(async {
        let local = LocalSet::new();
        let v = local
            .run_until(async {
                task::spawn_local(async { task::block_in_place(on_rt_thread) })
                    .await
                    .unwrap()
            })
            .await;
        assert!(v);
    });
}
