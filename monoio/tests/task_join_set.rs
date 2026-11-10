//! `task::JoinSet`.
//!
//! Adapted from tokio 1.54.1 tests/task_join_set.rs (MIT), plus monoio-specific tests.
//!
//! tokio's paused clock (`start_paused`) is replaced by real sleeps of milliseconds instead of
//! seconds; the `local` runtime flavor and the current-thread runtime are both the monoio
//! runtime (every monoio task is local).
//!
// skipped: runtime_gone — needs `JoinSet::spawn_on` and a runtime `Handle` (not in monoio)
// skipped: join_set_coop — tokio's coop budget semantics (deviation by design)
// skipped: extend — `JoinSet` implements neither `FromIterator` nor `Extend`
// skipped: spawn_local::panic_in_multi_thread_runtime — no multi-thread work-stealing runtime
// skipped: replace_parent_waker_drops_outside_lock — needs `JoinSet::spawn_on` and `Handle`
//
// spawn_local::panic_outside_any_runtime is ported without the expected message (monoio panics with
// "there is no reactor running ... (this thread runs no monoio runtime ...)").

use std::{cell::Cell, rc::Rc, time::Duration};

use futures::channel::oneshot;
use futures::future::pending;
use monoio::{
    task::{JoinSet, LocalSet},
    time::{sleep, timeout, TimeDriver},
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

// Spawn `N` tasks that return their index (`i`).
fn spawn_index_tasks(set: &mut JoinSet<usize>, n: usize, on: Option<&LocalSet>) {
    for i in 0..n {
        let rc = Rc::new(i);
        match on {
            None => set.spawn_local(async move { *rc }),
            Some(local) => set.spawn_local_on(async move { *rc }, local),
        };
    }
}

// Spawn `N` "pending" tasks that own a `oneshot::Sender`. When the task is aborted the sender
// is dropped, which is observed via the returned `Receiver`s.
fn spawn_pending_tasks(
    set: &mut JoinSet<()>,
    receivers: &mut Vec<oneshot::Receiver<()>>,
    n: usize,
    on: Option<&LocalSet>,
) {
    for _ in 0..n {
        let (tx, rx) = oneshot::channel::<()>();
        receivers.push(rx);

        let fut = async move {
            pending::<()>().await;
            drop(tx);
        };

        match on {
            None => set.spawn_local(fut),
            Some(local) => set.spawn_local_on(fut, local),
        };
    }
}

// Await every task in a JoinSet and assert every task returns its own index.
async fn drain_joinset_and_assert(mut set: JoinSet<usize>, n: usize) {
    let mut seen = vec![false; n];
    while let Some(res) = set.join_next().await {
        let idx = res.expect("task panicked");
        seen[idx] = true;
    }
    assert!(seen.into_iter().all(|b| b));
    assert!(set.is_empty());
}

// Await every receiver and assert they all return `Err` because the corresponding sender
// (inside an aborted task) was dropped.
async fn await_receivers_and_assert(receivers: Vec<oneshot::Receiver<()>>) {
    for rx in receivers {
        assert!(
            rx.await.is_err(),
            "the task should have been aborted and the sender dropped"
        );
    }
}

// ===== ported from tokio =====

#[test]
fn test_with_sleep() {
    run(async {
        let mut set = JoinSet::new();

        for i in 0..10 {
            set.spawn(async move { i });
            assert_eq!(set.len(), 1 + i);
        }
        set.detach_all();
        assert_eq!(set.len(), 0);

        assert!(set.join_next().await.is_none());

        for i in 0..10 {
            set.spawn(async move {
                sleep(Duration::from_millis(5 * i as u64)).await;
                i
            });
            assert_eq!(set.len(), 1 + i);
        }

        let mut seen = [false; 10];
        while let Some(res) = set.join_next().await.transpose().unwrap() {
            seen[res] = true;
        }

        for was_seen in &seen {
            assert!(was_seen);
        }
        assert!(set.join_next().await.is_none());

        // Do it again.
        for i in 0..10 {
            set.spawn(async move {
                sleep(Duration::from_millis(5 * i as u64)).await;
                i
            });
        }

        let mut seen = [false; 10];
        while let Some(res) = set.join_next().await.transpose().unwrap() {
            seen[res] = true;
        }

        for was_seen in &seen {
            assert!(was_seen);
        }
        assert!(set.join_next().await.is_none());
    });
}

#[test]
fn test_abort_on_drop() {
    run(async {
        let mut set = JoinSet::new();

        let mut recvs = Vec::new();

        for _ in 0..16 {
            let (send, recv) = oneshot::channel::<()>();
            recvs.push(recv);

            set.spawn(async {
                // This task will never complete on its own.
                pending::<()>().await;
                drop(send);
            });
        }

        drop(set);

        for recv in recvs {
            // The task is aborted soon and we will receive an error.
            assert!(recv.await.is_err());
        }
    });
}

#[test]
fn alternating() {
    run(async {
        let mut set = JoinSet::new();

        assert_eq!(set.len(), 0);
        set.spawn(async {});
        assert_eq!(set.len(), 1);
        set.spawn(async {});
        assert_eq!(set.len(), 2);

        for _ in 0..16 {
            let () = set.join_next().await.unwrap().unwrap();
            assert_eq!(set.len(), 1);
            set.spawn(async {});
            assert_eq!(set.len(), 2);
        }
    });
}

#[test]
fn abort_tasks() {
    run(async {
        let mut set = JoinSet::new();
        let mut num_canceled = 0;
        let mut num_completed = 0;
        for i in 0..16 {
            let abort = set.spawn(async move {
                sleep(Duration::from_millis(5 * i as u64)).await;
                i
            });

            if i % 2 != 0 {
                // abort odd-numbered tasks.
                abort.abort();
            }
        }
        loop {
            match set.join_next().await {
                Some(Ok(res)) => {
                    num_completed += 1;
                    assert_eq!(res % 2, 0);
                }
                Some(Err(e)) => {
                    assert!(e.is_cancelled());
                    num_canceled += 1;
                }
                None => break,
            }
        }

        assert_eq!(num_canceled, 8);
        assert_eq!(num_completed, 8);
    });
}

#[test]
fn join_all() {
    run(async {
        let mut set: JoinSet<i32> = JoinSet::new();

        for _ in 0..5 {
            set.spawn(async { 1 });
        }
        let res: Vec<i32> = set.join_all().await;

        assert_eq!(res.len(), 5);
        for itm in res.into_iter() {
            assert_eq!(itm, 1)
        }
    });
}

#[test]
fn task_panics() {
    run(async {
        let mut set: JoinSet<()> = JoinSet::new();

        let (tx, mut rx) = oneshot::channel();
        assert_eq!(set.len(), 0);

        set.spawn(async move {
            sleep(Duration::from_millis(40)).await;
            tx.send(()).unwrap();
        });
        assert_eq!(set.len(), 1);

        set.spawn(async {
            sleep(Duration::from_millis(20)).await;
            panic!();
        });
        assert_eq!(set.len(), 2);

        let panic = monoio::spawn(set.join_all()).await.unwrap_err();
        // Not received (empty, or the sender was dropped with its aborted task).
        assert!(!matches!(rx.try_recv(), Ok(Some(()))));
        assert!(panic.is_panic());
    });
}

#[test]
fn abort_all() {
    run(async {
        let mut set: JoinSet<()> = JoinSet::new();

        for _ in 0..5 {
            set.spawn(pending());
        }
        for _ in 0..5 {
            set.spawn(async {
                sleep(Duration::from_millis(10)).await;
            });
        }

        // The join set will now have 5 pending tasks and 5 ready tasks.
        sleep(Duration::from_millis(20)).await;

        set.abort_all();
        assert_eq!(set.len(), 10);

        let mut count = 0;
        while let Some(res) = set.join_next().await {
            if let Err(err) = res {
                assert!(err.is_cancelled());
            }
            count += 1;
        }
        assert_eq!(count, 10);
        assert_eq!(set.len(), 0);
    });
}

/// Release `TASK_NUM` tasks at once (tokio: a `watch` channel), then wait until all of them
/// finished (tokio: `send.closed()`), without joining.
struct Gate {
    open: Rc<Cell<bool>>,
    waiters: Rc<std::cell::RefCell<Vec<std::task::Waker>>>,
    done: Rc<Cell<u32>>,
}

impl Gate {
    fn new() -> Gate {
        Gate {
            open: Rc::new(Cell::new(false)),
            waiters: Default::default(),
            done: Rc::new(Cell::new(0)),
        }
    }

    /// A task body: wait for the gate, then count itself done.
    fn task(&self) -> impl std::future::Future<Output = ()> + 'static {
        let open = self.open.clone();
        let waiters = self.waiters.clone();
        let done = self.done.clone();
        async move {
            std::future::poll_fn(|cx| {
                if open.get() {
                    std::task::Poll::Ready(())
                } else {
                    waiters.borrow_mut().push(cx.waker().clone());
                    std::task::Poll::Pending
                }
            })
            .await;
            done.set(done.get() + 1);
        }
    }

    async fn open_and_wait(&self, n: u32) {
        self.open.set(true);
        for w in self.waiters.borrow_mut().drain(..) {
            w.wake();
        }
        while self.done.get() < n {
            sleep(Duration::from_millis(1)).await;
        }
    }
}

#[test]
fn try_join_next() {
    run(async {
        const TASK_NUM: u32 = 1000;

        let gate = Gate::new();
        let mut set = JoinSet::new();

        for _ in 0..TASK_NUM {
            set.spawn(gate.task());
        }

        assert!(set.try_join_next().is_none());

        gate.open_and_wait(TASK_NUM).await;

        let mut count = 0;
        loop {
            match set.try_join_next() {
                Some(Ok(())) => {
                    count += 1;
                }
                Some(Err(err)) => panic!("failed: {err}"),
                None => {
                    break;
                }
            }
        }

        assert_eq!(count, TASK_NUM);
    });
}

#[test]
fn try_join_next_with_id() {
    run(async {
        const TASK_NUM: u32 = 1000;

        let gate = Gate::new();
        let mut set = JoinSet::new();
        let mut spawned = std::collections::HashSet::with_capacity(TASK_NUM as usize);

        for _ in 0..TASK_NUM {
            let handle = set.spawn(gate.task());
            spawned.insert(handle.id());
        }

        assert!(set.try_join_next_with_id().is_none());

        gate.open_and_wait(TASK_NUM).await;

        let mut count = 0;
        let mut joined = std::collections::HashSet::with_capacity(TASK_NUM as usize);
        loop {
            match set.try_join_next_with_id() {
                Some(Ok((id, ()))) => {
                    count += 1;
                    joined.insert(id);
                }
                Some(Err(err)) => panic!("failed: {err}"),
                None => {
                    break;
                }
            }
        }

        assert_eq!(count, TASK_NUM);
        assert_eq!(joined, spawned);
    });
}

mod spawn_local {
    use super::*;

    #[test]
    #[should_panic]
    fn panic_outside_any_runtime() {
        let mut set = JoinSet::new();
        set.spawn_local(async {});
    }

    mod local_runtime {
        use super::*;

        /// Spawn several tasks, and then join all tasks.
        #[test]
        fn spawn_then_join_next() {
            run(async {
                const N: usize = 8;

                let mut set = JoinSet::new();
                spawn_index_tasks(&mut set, N, None);

                assert!(set.try_join_next().is_none());
                drain_joinset_and_assert(set, N).await;
            });
        }

        /// Spawn several pending-forever tasks, and then shutdown the [`JoinSet`].
        #[test]
        fn spawn_then_shutdown() {
            run(async {
                const N: usize = 8;

                let mut set = JoinSet::new();
                let mut receivers = Vec::new();

                spawn_pending_tasks(&mut set, &mut receivers, N, None);

                assert!(set.try_join_next().is_none());
                set.shutdown().await;
                assert!(set.is_empty());

                await_receivers_and_assert(receivers).await;
            });
        }

        /// Spawn several pending-forever tasks, and then drop the [`JoinSet`].
        #[test]
        fn spawn_then_drop() {
            run(async {
                const N: usize = 8;
                let mut set = JoinSet::new();
                let mut receivers = Vec::new();

                spawn_pending_tasks(&mut set, &mut receivers, N, None);

                assert!(set.try_join_next().is_none());
                drop(set);

                await_receivers_and_assert(receivers).await;
            });
        }
    }

    mod local_set {
        use super::*;

        /// Spawn several tasks, and then join all tasks.
        #[test]
        fn spawn_then_join_next() {
            run(async {
                const N: usize = 8;
                let local = LocalSet::new();

                local
                    .run_until(async move {
                        let mut set = JoinSet::new();
                        spawn_index_tasks(&mut set, N, None);
                        drain_joinset_and_assert(set, N).await;
                    })
                    .await;
            });
        }

        /// Spawn several pending-forever tasks, and then shutdown the [`JoinSet`].
        #[test]
        fn spawn_then_shutdown() {
            run(async {
                const N: usize = 8;
                let local = LocalSet::new();

                local
                    .run_until(async {
                        let mut set = JoinSet::new();
                        let mut receivers = Vec::new();

                        spawn_pending_tasks(&mut set, &mut receivers, N, None);
                        assert!(set.try_join_next().is_none());

                        set.shutdown().await;
                        assert!(set.is_empty());

                        await_receivers_and_assert(receivers).await;
                    })
                    .await;
            });
        }

        /// Spawn several pending-forever tasks, and then drop the [`JoinSet`].
        #[test]
        fn spawn_then_drop() {
            run(async {
                const N: usize = 8;
                let local = LocalSet::new();

                local
                    .run_until(async {
                        let mut set = JoinSet::new();
                        let mut receivers = Vec::new();

                        spawn_pending_tasks(&mut set, &mut receivers, N, None);
                        assert!(set.try_join_next().is_none());

                        drop(set);
                        await_receivers_and_assert(receivers).await;
                    })
                    .await;
            });
        }
    }
}

mod spawn_local_on {
    use super::*;

    mod local_runtime {
        use super::*;

        /// Spawn several tasks, and then join all tasks.
        #[test]
        fn spawn_then_join_next() {
            run(async {
                const N: usize = 8;

                let local = LocalSet::new();
                let mut set = JoinSet::new();

                spawn_index_tasks(&mut set, N, Some(&local));
                assert!(set.try_join_next().is_none());

                local
                    .run_until(async move {
                        drain_joinset_and_assert(set, N).await;
                    })
                    .await;
            });
        }
    }

    mod local_set {
        use super::*;

        /// Spawn several tasks, and then join all tasks.
        #[test]
        fn spawn_then_join_next() {
            run(async {
                const N: usize = 8;
                let local = LocalSet::new();
                let mut pending_set = JoinSet::new();

                spawn_index_tasks(&mut pending_set, N, Some(&local));
                assert!(pending_set.try_join_next().is_none());

                local
                    .run_until(async move {
                        drain_joinset_and_assert(pending_set, N).await;
                    })
                    .await;
            });
        }

        /// Spawn several pending-forever tasks, and then shutdown the [`JoinSet`].
        #[test]
        fn spawn_then_shutdown() {
            run(async {
                const N: usize = 8;
                let local = LocalSet::new();
                let mut set = JoinSet::new();
                let mut receivers = Vec::new();

                spawn_pending_tasks(&mut set, &mut receivers, N, Some(&local));
                assert!(set.try_join_next().is_none());

                local
                    .run_until(async move {
                        set.shutdown().await;
                        assert!(set.is_empty());
                        await_receivers_and_assert(receivers).await;
                    })
                    .await;
            });
        }

        /// Spawn several pending-forever tasks and then drop the [`JoinSet`] before the
        /// `LocalSet` is driven and while the `LocalSet` is already driven.
        #[test]
        fn spawn_then_drop() {
            run(async {
                const N: usize = 8;

                {
                    let local = LocalSet::new();
                    let mut set = JoinSet::new();
                    let mut receivers = Vec::new();

                    spawn_pending_tasks(&mut set, &mut receivers, N, Some(&local));
                    assert!(set.try_join_next().is_none());

                    drop(set);

                    local
                        .run_until(async move {
                            await_receivers_and_assert(receivers).await;
                        })
                        .await;
                }

                {
                    let local = LocalSet::new();
                    let mut set = JoinSet::new();
                    let mut receivers = Vec::new();

                    spawn_pending_tasks(&mut set, &mut receivers, N, Some(&local));
                    assert!(set.try_join_next().is_none());

                    local
                        .run_until(async move {
                            drop(set);
                            await_receivers_and_assert(receivers).await;
                        })
                        .await;
                }
            });
        }
    }
}

// ===== monoio-specific =====

/// 1000 tasks with varying sleeps are joined in the order they completed.
#[test]
fn many_tasks_complete_in_completion_order() {
    run(async {
        const N: usize = 1000;
        let finished = Rc::new(Cell::new(0usize));
        let mut set = JoinSet::new();
        for i in 0..N {
            let finished = finished.clone();
            set.spawn(async move {
                sleep(Duration::from_millis((i * 7 % 50) as u64)).await;
                let seq = finished.get();
                finished.set(seq + 1);
                (i, seq)
            });
        }
        let mut seen = vec![false; N];
        let mut next = 0;
        while let Some(res) = set.join_next().await {
            let (i, seq) = res.unwrap();
            assert_eq!(seq, next, "joined out of completion order");
            next += 1;
            assert!(!seen[i]);
            seen[i] = true;
        }
        assert_eq!(next, N);
        assert!(set.is_empty());
    });
}

/// Dropping the set aborts its tasks: their futures are dropped once the runtime polls them
/// again (lazily, on this thread), not inside `drop`.
#[test]
fn drop_aborts_tasks() {
    struct Guard(Rc<Cell<usize>>);
    impl Drop for Guard {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    run(async {
        const N: usize = 16;
        let dropped = Rc::new(Cell::new(0));
        let mut set = JoinSet::new();
        for _ in 0..N {
            let guard = Guard(dropped.clone());
            set.spawn(async move {
                let _guard = guard;
                pending::<()>().await
            });
        }
        // Let them start and park.
        sleep(Duration::from_millis(1)).await;
        assert_eq!(dropped.get(), 0);

        drop(set);
        // Cancelled at their next poll, which has not come yet.
        assert_eq!(dropped.get(), 0);

        sleep(Duration::from_millis(1)).await;
        assert_eq!(dropped.get(), N);
    });
}

/// `detach_all` empties the set but lets the tasks run to completion.
#[test]
fn detach_all_keeps_running() {
    run(async {
        const N: usize = 16;
        let done = Rc::new(Cell::new(0));
        let mut set = JoinSet::new();
        for i in 0..N {
            let done = done.clone();
            set.spawn(async move {
                sleep(Duration::from_millis(i as u64)).await;
                done.set(done.get() + 1);
            });
        }
        set.detach_all();
        assert!(set.is_empty());
        assert!(set.try_join_next().is_none());
        drop(set);

        while done.get() < N {
            sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(done.get(), N);
    });
}

/// `try_join_next` never waits: `None` on an empty set or while nothing finished.
#[test]
fn try_join_next_nonblocking() {
    run(async {
        let mut set: JoinSet<u32> = JoinSet::new();
        assert!(set.try_join_next().is_none());

        let (tx, rx) = oneshot::channel::<u32>();
        set.spawn(async move { rx.await.unwrap() });
        // Not started yet, then started but waiting.
        assert!(set.try_join_next().is_none());
        sleep(Duration::from_millis(1)).await;
        assert!(set.try_join_next().is_none());
        assert_eq!(set.len(), 1);

        tx.send(9).unwrap();
        // Let it finish.
        sleep(Duration::from_millis(1)).await;
        assert_eq!(set.try_join_next().unwrap().unwrap(), 9);
        assert!(set.is_empty());
        assert!(set.try_join_next().is_none());
    });
}
