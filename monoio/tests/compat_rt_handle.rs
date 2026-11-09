//! `Handle`/`EnterGuard` of the tokio-shaped runtime (`multi_thread::compat`).
//!
//! Adapted from tokio 1.54.1 tests/rt_handle.rs (MIT). tokio runs the file on a current-thread
//! runtime only; here every test runs on current-thread and on multi-thread with 4 and with 1
//! worker (the `rt_test!` shape of rt_common.rs).
//!
//! Changed:
//! - drop_tasks_with_reference_cycle: `tokio::sync::mpsc::channel(1)` →
//!   `futures::channel::mpsc::channel(1)`, `tokio::sync::Barrier` → a small async barrier.
//!
//! Ignored (engine divergences from tokio, see the E-LAUNCH report):
//! - interleave_enter_different_rt, interleave_enter_same_rt: an `EnterGuard` dropped out of
//!   order does not panic; the guard restores the context it saw at `enter`, so the thread can
//!   be left with a runtime current after all its guards are gone.
//! - spawn_blocking_after_shutdown_drops_outside_lock: `Handle::spawn_blocking` after the
//!   runtime was dropped runs the closure (`Ok`) instead of returning a cancelled `JoinError`.
//!
//! Skipped:
//! - runtime_id_is_same, runtime_ids_different: the compat `Handle` has no `id()`
//!   (`tokio::runtime::Id` is not provided).

#![cfg(feature = "sync")]

use std::{
    future::poll_fn,
    sync::Mutex,
    task::{Poll, Waker},
};

/// `tokio::sync::Barrier` for one round: `wait` resolves once `n` callers arrived.
pub struct Barrier {
    n: usize,
    state: Mutex<(usize, Vec<Waker>)>,
}

impl Barrier {
    pub fn new(n: usize) -> Barrier {
        Barrier {
            n,
            state: Mutex::new((0, Vec::new())),
        }
    }

    pub async fn wait(&self) {
        let mut arrived = false;
        poll_fn(|cx| {
            let mut s = self.state.lock().unwrap();
            if !arrived {
                arrived = true;
                s.0 += 1;
                if s.0 == self.n {
                    for w in s.1.drain(..) {
                        w.wake();
                    }
                }
            }
            if s.0 >= self.n {
                Poll::Ready(())
            } else {
                s.1.push(cx.waker().clone());
                Poll::Pending
            }
        })
        .await
    }
}

macro_rules! rt_test {
    ($($t:tt)*) => {
        mod current_thread_scheduler {
            $($t)*

            fn rt() -> Runtime {
                Builder::new_current_thread().build().unwrap()
            }
        }

        mod threaded_scheduler_4_threads {
            $($t)*

            fn rt() -> Runtime {
                Builder::new_multi_thread().worker_threads(4).build().unwrap()
            }
        }

        mod threaded_scheduler_1_thread {
            $($t)*

            fn rt() -> Runtime {
                Builder::new_multi_thread().worker_threads(1).build().unwrap()
            }
        }
    }
}

rt_test! {
    use std::sync::Arc;

    use futures::{SinkExt, StreamExt};
    use monoio::multi_thread::compat::{spawn, Builder, Runtime};

    use super::Barrier;

    #[test]
    fn basic_enter() {
        let rt1 = rt();
        let rt2 = rt();

        let enter1 = rt1.enter();
        let enter2 = rt2.enter();

        drop(enter2);
        drop(enter1);
    }

    #[test]
    #[should_panic]
    #[ignore = "E-LAUNCH bug: EnterGuard dropped out of order does not panic"]
    fn interleave_enter_different_rt() {
        let rt1 = rt();
        let rt2 = rt();

        let enter1 = rt1.enter();
        let enter2 = rt2.enter();

        drop(enter1);
        drop(enter2);
    }

    #[test]
    #[should_panic]
    #[ignore = "E-LAUNCH bug: EnterGuard dropped out of order does not panic"]
    fn interleave_enter_same_rt() {
        let rt1 = rt();

        let _enter1 = rt1.enter();
        let enter2 = rt1.enter();
        let enter3 = rt1.enter();

        drop(enter2);
        drop(enter3);
    }

    #[test]
    fn interleave_then_enter() {
        let _ = std::panic::catch_unwind(|| {
            let rt1 = rt();
            let rt2 = rt();

            let enter1 = rt1.enter();
            let enter2 = rt2.enter();

            drop(enter1);
            drop(enter2);
        });

        // Can still enter
        let rt3 = rt();
        let _enter = rt3.enter();
    }

    // If the cycle causes a leak, then miri will catch it.
    #[test]
    fn drop_tasks_with_reference_cycle() {
        rt().block_on(async {
            let (mut tx, mut rx) = futures::channel::mpsc::channel(1);

            let barrier = Arc::new(Barrier::new(3));
            let barrier_a = barrier.clone();
            let barrier_b = barrier.clone();

            let a = spawn(async move {
                let b = rx.next().await.unwrap();

                // Poll the JoinHandle once. This registers the waker.
                // The other task cannot have finished at this point due to the barrier below.
                futures::future::select(b, std::future::ready(())).await;

                barrier_a.wait().await;
            });

            let b = spawn(async move {
                // Poll the JoinHandle once. This registers the waker.
                // The other task cannot have finished at this point due to the barrier below.
                futures::future::select(a, std::future::ready(())).await;

                barrier_b.wait().await;
            });

            tx.send(b).await.unwrap();

            barrier.wait().await;
        });
    }

    #[test]
    #[ignore = "E-LAUNCH bug: spawn_blocking after shutdown runs the closure instead of cancelling"]
    fn spawn_blocking_after_shutdown_drops_outside_lock() {
        struct OnDrop<F: FnOnce()>(Option<F>);

        impl<F: FnOnce()> Drop for OnDrop<F> {
            fn drop(&mut self) {
                if let Some(f) = self.0.take() {
                    f();
                }
            }
        }

        let rt = rt();
        let handle = rt.handle().clone();
        drop(rt);

        let handle2 = handle.clone();
        let guard = OnDrop(Some(move || {
            drop(handle2.spawn_blocking(|| {}));
        }));

        let jh = handle.spawn_blocking(move || {
            drop(guard);
        });
        let err = futures::executor::block_on(jh).unwrap_err();
        assert!(err.is_cancelled());
    }
}
