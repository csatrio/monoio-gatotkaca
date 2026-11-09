//! Tests run on every flavor of the tokio-shaped runtime (`multi_thread::compat`):
//! current-thread, and multi-thread with 4 and with 1 worker.
//!
//! Adapted from tokio 1.54.1 tests/rt_common.rs (MIT). Primitives replaced throughout:
//! `tokio::sync::oneshot` → `futures::channel::oneshot`, `tokio::sync::mpsc::unbounded_channel`
//! → `futures::channel::mpsc::unbounded`, `tokio::sync::Barrier` → a small async barrier below,
//! `tokio::join!` → `futures::join!`, `tokio::time` → `monoio::time`, `assert_ok!` → `unwrap`.
//!
//! Changed:
//! - nested_rt: also checks the panic message ("Cannot start a runtime from within a runtime").
//! - io_driver_called_when_under_load: 100 always-ready tasks next to work that needs the
//!   ring's drivers; the TCP accept/connect/read is replaced by a timer (the ring's timer
//!   driver) and a wake from a plain thread (the ring's remote-wake queue): a monoio socket op
//!   future is `!Send`, so it cannot run in a task of `compat::spawn`.
//! - sleep_from_blocking: the `Sleep` is created in `block_on` and moved to the blocking thread,
//!   which polls it under `futures::executor::block_on` (no runtime there). Creating a monoio
//!   timer needs a monoio ring on the thread; the compat context entered on a blocking thread
//!   covers `Handle::current`/`spawn`/`spawn_blocking`, not timers (module docs, "Context").
//! - wake_while_rt_is_dropping: `tokio::sync::Barrier` → the async barrier below.
//!
//! Skipped:
//! - block_on_socket, socket_from_blocking, client_server_block_on, io_notify_while_shutting_down,
//!   local_set_block_on_socket, local_set_client_server_block_on: tokio::net (TCP/UDP) in tasks of
//!   `spawn` or on a blocking thread without a runtime; monoio's socket op futures are `!Send`
//!   and need a ring on the polling thread, and the readiness-mode replacement is not trivial.
//!   The `LocalSet::block_on(&rt, ..)` shape also does not exist (monoio's `LocalSet` takes a
//!   monoio `Runtime`).
//! - yield_defers_until_park, coop_yield_defers_until_park: TCP, plus tokio's rule that a
//!   yielded task waits for the next driver poll (deferred yield) and the coop budget
//!   (`consume_budget` with 128 units); monoio's `yield_now` requeues at the back of the ready
//!   queue and the budget work (E8) has not landed.
//! - coop, coop_unconstrained: coop budget on `tokio::sync::mpsc` (E8 not landed; no
//!   budget-aware channel).
//! - coop_consume_budget: `tokio_unstable` and coop budget.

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

            fn rt() -> Arc<Runtime> {
                Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .into()
            }
        }

        mod threaded_scheduler_4_threads {
            $($t)*

            fn rt() -> Arc<Runtime> {
                Builder::new_multi_thread()
                    .worker_threads(4)
                    .enable_all()
                    .build()
                    .unwrap()
                    .into()
            }
        }

        mod threaded_scheduler_1_thread {
            $($t)*

            fn rt() -> Arc<Runtime> {
                Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap()
                    .into()
            }
        }
    }
}

#[test]
fn send_sync_bound() {
    use monoio::multi_thread::compat::Runtime;
    fn is_send<T: Send + Sync>() {}

    is_send::<Runtime>();
}

rt_test! {
    use monoio::multi_thread::compat::{spawn, spawn_blocking, Builder, Runtime};
    use monoio::{task, time};
    use futures::channel::oneshot;
    use futures::StreamExt;

    use std::future::{poll_fn, Future};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn block_on_sync() {
        let rt = rt();

        let mut win = false;
        rt.block_on(async {
            win = true;
        });

        assert!(win);
    }

    #[test]
    fn block_on_async() {
        let rt = rt();

        let out = rt.block_on(async {
            let (tx, rx) = oneshot::channel();

            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                tx.send("ZOMG").unwrap();
            });

            rx.await.unwrap()
        });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn spawn_one_bg() {
        let rt = rt();

        let out = rt.block_on(async {
            let (tx, rx) = oneshot::channel();

            spawn(async move {
                tx.send("ZOMG").unwrap();
            });

            rx.await.unwrap()
        });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn spawn_one_join() {
        let rt = rt();

        let out = rt.block_on(async {
            let (tx, rx) = oneshot::channel();

            let handle = spawn(async move {
                tx.send("ZOMG").unwrap();
                "DONE"
            });

            let msg = rx.await.unwrap();

            let out = handle.await.unwrap();
            assert_eq!(out, "DONE");

            msg
        });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn spawn_two() {
        let rt = rt();

        let out = rt.block_on(async {
            let (tx1, rx1) = oneshot::channel();
            let (tx2, rx2) = oneshot::channel();

            spawn(async move {
                tx1.send("ZOMG").unwrap();
            });

            spawn(async move {
                let msg = rx1.await.unwrap();
                tx2.send(msg).unwrap();
            });

            rx2.await.unwrap()
        });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn spawn_many_from_block_on() {
        use futures::channel::mpsc;

        const ITER: usize = 200;

        let rt = rt();

        let out = rt.block_on(async {
            let (done_tx, mut done_rx) = mpsc::unbounded();

            let mut txs = (0..ITER)
                .map(|i| {
                    let (tx, rx) = oneshot::channel();
                    let done_tx = done_tx.clone();

                    spawn(async move {
                        let msg = rx.await.unwrap();
                        assert_eq!(i, msg);
                        done_tx.unbounded_send(msg).unwrap();
                    });

                    tx
                })
                .collect::<Vec<_>>();

            drop(done_tx);

            thread::spawn(move || {
                for (i, tx) in txs.drain(..).enumerate() {
                    tx.send(i).unwrap();
                }
            });

            let mut out = vec![];
            while let Some(i) = done_rx.next().await {
                out.push(i);
            }

            out.sort_unstable();
            out
        });

        assert_eq!(ITER, out.len());

        for (i, v) in out.iter().enumerate() {
            assert_eq!(i, *v);
        }
    }

    #[test]
    fn spawn_many_from_task() {
        use futures::channel::mpsc;

        const ITER: usize = 500;

        let rt = rt();

        let out = rt.block_on(async {
            spawn(async move {
                let (done_tx, mut done_rx) = mpsc::unbounded();

                let mut txs = (0..ITER)
                    .map(|i| {
                        let (tx, rx) = oneshot::channel();
                        let done_tx = done_tx.clone();

                        spawn(async move {
                            let msg = rx.await.unwrap();
                            assert_eq!(i, msg);
                            done_tx.unbounded_send(msg).unwrap();
                        });

                        tx
                    })
                    .collect::<Vec<_>>();

                drop(done_tx);

                thread::spawn(move || {
                    for (i, tx) in txs.drain(..).enumerate() {
                        tx.send(i).unwrap();
                    }
                });

                let mut out = vec![];
                while let Some(i) = done_rx.next().await {
                    out.push(i);
                }

                out.sort_unstable();
                out
            }).await.unwrap()
        });

        assert_eq!(ITER, out.len());

        for (i, v) in out.iter().enumerate() {
            assert_eq!(i, *v);
        }
    }

    #[test]
    fn spawn_one_from_block_on_called_on_handle() {
        let rt = rt();
        let (tx, rx) = oneshot::channel();

        #[allow(clippy::async_yields_async)]
        let handle = rt.handle().block_on(async {
            spawn(async move {
                tx.send("ZOMG").unwrap();
                "DONE"
            })
        });

        let out = rt.block_on(async {
            let msg = rx.await.unwrap();

            let out = handle.await.unwrap();
            assert_eq!(out, "DONE");

            msg
        });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn spawn_await_chain() {
        let rt = rt();

        let out = rt.block_on(async {
            spawn(async {
                spawn(async {
                    "hello"
                }).await.unwrap()
            }).await.unwrap()
        });

        assert_eq!(out, "hello");
    }

    #[test]
    fn outstanding_tasks_dropped() {
        let rt = rt();

        let cnt = Arc::new(());

        rt.block_on(async {
            let cnt = cnt.clone();

            spawn(poll_fn(move |_| {
                assert_eq!(2, Arc::strong_count(&cnt));
                Poll::<()>::Pending
            }));
        });

        assert_eq!(2, Arc::strong_count(&cnt));

        drop(rt);

        assert_eq!(1, Arc::strong_count(&cnt));
    }

    #[test]
    #[should_panic(expected = "Cannot start a runtime from within a runtime")]
    fn nested_rt() {
        let rt1 = rt();
        let rt2 = rt();

        rt1.block_on(async { rt2.block_on(async { "hello" }) });
    }

    #[test]
    fn create_rt_in_block_on() {
        let rt1 = rt();
        let rt2 = rt1.block_on(async { rt() });
        let out = rt2.block_on(async { "ZOMG" });

        assert_eq!(out, "ZOMG");
    }

    #[test]
    fn complete_block_on_under_load() {
        let rt = rt();

        rt.block_on(async {
            let (tx, rx) = oneshot::channel();

            // Spin hard
            spawn(async {
                loop {
                    yield_once().await;
                }
            });

            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                tx.send(()).unwrap();
            });

            rx.await.unwrap();
        });
    }

    #[test]
    fn complete_task_under_load() {
        let rt = rt();

        rt.block_on(async {
            let (tx1, rx1) = oneshot::channel();
            let (tx2, rx2) = oneshot::channel();

            // Spin hard
            spawn(async {
                loop {
                    yield_once().await;
                }
            });

            thread::spawn(move || {
                thread::sleep(Duration::from_millis(50));
                tx1.send(()).unwrap();
            });

            spawn(async move {
                rx1.await.unwrap();
                tx2.send(()).unwrap();
            });

            rx2.await.unwrap();
        });
    }

    #[test]
    fn spawn_from_other_thread_idle() {
        let rt = rt();
        let handle = rt.clone();

        let (tx, rx) = oneshot::channel();

        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));

            handle.spawn(async move {
                tx.send(()).unwrap();
            });
        });

        rt.block_on(async move {
            rx.await.unwrap();
        });
    }

    #[test]
    fn spawn_from_other_thread_under_load() {
        let rt = rt();
        let handle = rt.clone();

        let (tx, rx) = oneshot::channel();

        thread::spawn(move || {
            handle.spawn(async move {
                tx.send(()).unwrap();
            });
        });

        rt.block_on(async move {
            // Spin hard
            spawn(async {
                loop {
                    yield_once().await;
                }
            });

            rx.await.unwrap();
        });
    }

    #[test]
    fn sleep_at_root() {
        let rt = rt();

        let now = Instant::now();
        let dur = Duration::from_millis(50);

        rt.block_on(async move {
            time::sleep(dur).await;
        });

        assert!(now.elapsed() >= dur);
    }

    #[test]
    fn sleep_in_spawn() {
        let rt = rt();

        let now = Instant::now();
        let dur = Duration::from_millis(50);

        rt.block_on(async move {
            let (tx, rx) = oneshot::channel();

            spawn(async move {
                time::sleep(dur).await;
                tx.send(()).unwrap();
            });

            rx.await.unwrap();
        });

        assert!(now.elapsed() >= dur);
    }

    #[test]
    fn spawn_from_blocking() {
        let rt = rt();

        let out = rt.block_on(async move {
            let inner = spawn_blocking(|| {
                spawn(async move { "hello" })
            }).await.unwrap();

            inner.await.unwrap()
        });

        assert_eq!(out, "hello")
    }

    #[test]
    fn spawn_blocking_from_blocking() {
        let rt = rt();

        let out = rt.block_on(async move {
            let inner = spawn_blocking(|| {
                spawn_blocking(|| "hello")
            }).await.unwrap();

            inner.await.unwrap()
        });

        assert_eq!(out, "hello")
    }

    /// Changed: the timer is created in `block_on` (see the file header).
    #[test]
    fn sleep_from_blocking() {
        let rt = rt();

        rt.block_on(async move {
            let now = std::time::Instant::now();
            let dur = Duration::from_millis(1);
            let sleep = time::sleep(dur);
            spawn_blocking(move || {
                // use the futures' block_on fn to make sure we aren't setting
                // any runtime context
                futures::executor::block_on(sleep);

                assert!(now.elapsed() >= dur);
            }).await.unwrap();
        });
    }

    #[test]
    fn always_active_parker() {
        // This test it to show that we will always have
        // an active parker even if we call block_on concurrently

        let rt = rt();
        let rt2 = rt.clone();

        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();

        let jh1 = thread::spawn(move || {
                rt.block_on(async move {
                    rx2.await.unwrap();
                    time::sleep(Duration::from_millis(5)).await;
                    tx1.send(()).unwrap();
                });
        });

        let jh2 = thread::spawn(move || {
            rt2.block_on(async move {
                tx2.send(()).unwrap();
                time::sleep(Duration::from_millis(5)).await;
                rx1.await.unwrap();
                time::sleep(Duration::from_millis(5)).await;
            });
        });

        jh1.join().unwrap();
        jh2.join().unwrap();
    }

    /// Changed: TCP replaced by a timer and a wake from a plain thread (see the file header).
    #[test]
    fn io_driver_called_when_under_load() {
        let rt = rt();

        // Create a lot of constant load. The scheduler will always be busy.
        for _ in 0..100 {
            rt.spawn(async {
                loop {
                    // Don't use `yield_now()` to avoid special defer
                    // logic.
                    std::future::poll_fn::<(), _>(|cx| {
                        cx.waker().wake_by_ref();
                        std::task::Poll::Pending
                    }).await;
                }
            });
        }

        // Do some driver work
        rt.block_on(async {
            let srv = spawn(async move {
                time::sleep(Duration::from_millis(10)).await;
            });

            let (tx, rx) = oneshot::channel();
            thread::spawn(move || {
                thread::sleep(Duration::from_millis(10));
                tx.send(()).unwrap();
            });
            let cli = spawn(async move {
                rx.await.unwrap();
            });

            srv.await.unwrap();
            cli.await.unwrap();
        });
    }

    #[test]
    fn panic_in_task() {
        let rt = rt();
        let (tx, rx) = oneshot::channel();

        struct Boom(Option<oneshot::Sender<()>>);

        impl Future for Boom {
            type Output = ();

            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                panic!();
            }
        }

        impl Drop for Boom {
            fn drop(&mut self) {
                assert!(std::thread::panicking());
                self.0.take().unwrap().send(()).unwrap();
            }
        }

        rt.spawn(Boom(Some(tx)));
        rt.block_on(rx).unwrap();
    }

    #[test]
    #[should_panic]
    fn panic_in_block_on() {
        let rt = rt();
        rt.block_on(async { panic!() });
    }

    async fn yield_once() {
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                Poll::Ready(())
            } else {
                yielded = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        })
        .await
    }

    #[test]
    fn enter_and_spawn() {
        let rt = rt();
        let handle = {
            let _enter = rt.enter();
            spawn(async {})
        };

        rt.block_on(handle).unwrap();
    }

    #[test]
    fn eagerly_drops_futures_on_shutdown() {
        use std::sync::mpsc;

        struct Never {
            drop_tx: mpsc::Sender<()>,
        }

        impl Future for Never {
            type Output = ();

            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
                Poll::Pending
            }
        }

        impl Drop for Never {
            fn drop(&mut self) {
                self.drop_tx.send(()).unwrap();
            }
        }

        let rt = rt();

        let (drop_tx, drop_rx) = mpsc::channel();
        let (run_tx, run_rx) = oneshot::channel();

        rt.block_on(async move {
            spawn(async move {
                run_tx.send(()).unwrap();

                Never { drop_tx }.await
            });

            run_rx.await.unwrap();
        });

        drop(rt);

        drop_rx.recv().unwrap();
    }

    #[test]
    fn wake_while_rt_is_dropping() {
        use super::Barrier;

        struct OnDrop<F: FnMut()>(F);

        impl<F: FnMut()> Drop for OnDrop<F> {
            fn drop(&mut self) {
                (self.0)()
            }
        }

        let (tx1, rx1) = oneshot::channel();
        let (tx2, rx2) = oneshot::channel();

        let barrier = Arc::new(Barrier::new(3));
        let barrier1 = barrier.clone();
        let barrier2 = barrier.clone();

        let rt = rt();

        rt.spawn(async move {
            let mut tx2 = Some(tx2);
            let _d = OnDrop(move || {
                let _ = tx2.take().unwrap().send(());
            });

            // Ensure a waker gets stored in oneshot 1.
            let _ = futures::join!(rx1, barrier1.wait());
        });

        rt.spawn(async move {
            let mut tx1 = Some(tx1);
            let _d = OnDrop(move || {
                let _ = tx1.take().unwrap().send(());
            });

            // Ensure a waker gets stored in oneshot 2.
            let _ = futures::join!(rx2, barrier2.wait());
        });

        // Wait until every oneshot channel has been polled.
        rt.block_on(barrier.wait());

        // Drop the rt. Regardless of which task is dropped first, its destructor will wake the
        // other task.
        drop(rt);
    }

    #[test]
    fn shutdown_timeout() {
        let (tx, rx) = oneshot::channel();
        let runtime = rt();

        runtime.block_on(async move {
            task::compat::spawn_blocking(move || {
                tx.send(()).unwrap();
                thread::sleep(Duration::from_secs(10_000));
            });

            rx.await.unwrap();
        });

        Arc::try_unwrap(runtime).unwrap().shutdown_timeout(Duration::from_millis(100));
    }

    #[test]
    fn shutdown_timeout_0() {
        let runtime = rt();

        runtime.block_on(async move {
            task::compat::spawn_blocking(move || {
                thread::sleep(Duration::from_secs(10_000));
            });
        });

        let now = Instant::now();
        Arc::try_unwrap(runtime).unwrap().shutdown_timeout(Duration::from_nanos(0));
        assert!(now.elapsed().as_secs() < 1);
    }

    #[test]
    fn shutdown_timeout_max() {
        let runtime = rt();

        Arc::try_unwrap(runtime).unwrap().shutdown_timeout(Duration::MAX);
    }

    #[test]
    fn shutdown_wakeup_time() {
        let runtime = rt();

        runtime.block_on(async move {
            time::sleep(std::time::Duration::from_millis(100)).await;
        });

        Arc::try_unwrap(runtime).unwrap().shutdown_timeout(Duration::from_secs(10_000));
    }

    #[test]
    fn runtime_in_thread_local() {
        use std::cell::RefCell;
        use std::thread;

        thread_local!(
            static R: RefCell<Option<Runtime>> = const { RefCell::new(None) };
        );

        thread::spawn(|| {
            R.with(|cell| {
                let rt = rt();
                let rt = Arc::try_unwrap(rt).unwrap();
                *cell.borrow_mut() = Some(rt);
            });

            let _rt = rt();
        }).join().unwrap();
    }

    // Tests that the "next task" scheduler optimization is not able to starve
    // other tasks.
    #[test]
    fn ping_pong_saturation() {
        use std::sync::atomic::{Ordering, AtomicBool};
        use futures::channel::mpsc;

        const NUM: usize = 100;

        let rt = rt();

        let running = Arc::new(AtomicBool::new(true));

        rt.block_on(async {
            let (spawned_tx, mut spawned_rx) = mpsc::unbounded();

            let mut tasks = vec![];
            // Spawn a bunch of tasks that ping-pong between each other to
            // saturate the runtime.
            for _ in 0..NUM {
                let (tx1, mut rx1) = mpsc::unbounded();
                let (tx2, mut rx2) = mpsc::unbounded();
                let spawned_tx = spawned_tx.clone();
                let running = running.clone();
                tasks.push(task::compat::spawn(async move {
                    spawned_tx.unbounded_send(()).unwrap();


                    while running.load(Ordering::Relaxed) {
                        tx1.unbounded_send(()).unwrap();
                        rx2.next().await.unwrap();
                    }

                    // Close the channel and wait for the other task to exit.
                    drop(tx1);
                    assert!(rx2.next().await.is_none());
                }));

                tasks.push(task::compat::spawn(async move {
                    while rx1.next().await.is_some() {
                        tx2.unbounded_send(()).unwrap();
                    }
                }));
            }

            for _ in 0..NUM {
                spawned_rx.next().await.unwrap();
            }

            // spawn another task and wait for it to complete
            let handle = task::compat::spawn(async {
                for _ in 0..5 {
                    // Yielding forces it back into the local queue.
                    task::yield_now().await;
                }
            });
            handle.await.unwrap();
            running.store(false, Ordering::Relaxed);
            for t in tasks {
                t.await.unwrap();
            }
        });
    }

    #[test]
    fn shutdown_concurrent_spawn() {
        const NUM_TASKS: usize = 10_000;
        for _ in 0..5 {
            let (tx, rx) = std::sync::mpsc::channel();
            let rt = rt();

            let mut txs = vec![];

            for _ in 0..NUM_TASKS {
                let (tx, rx) = oneshot::channel();
                txs.push(tx);
                rt.spawn(async move {
                    rx.await.unwrap();
                });
            }

            // Prime the tasks
            rt.block_on(async { task::yield_now().await });

            let th = std::thread::spawn(move || {
                tx.send(()).unwrap();
                for tx in txs.drain(..) {
                    let _ = tx.send(());
                }
            });

            rx.recv().unwrap();
            drop(rt);

            th.join().unwrap();
        }
    }

    #[test]
    fn wake_by_ref_from_thread_local() {
        wake_from_thread_local(true);
    }

    #[test]
    fn wake_by_val_from_thread_local() {
        wake_from_thread_local(false);
    }

    fn wake_from_thread_local(by_ref: bool) {
        use std::cell::RefCell;
        use std::sync::mpsc::{channel, Sender};
        use std::task::Waker;

        struct TLData {
            by_ref: bool,
            waker: Option<Waker>,
            done: Sender<bool>,
        }

        impl Drop for TLData {
            fn drop(&mut self) {
                if self.by_ref {
                    self.waker.take().unwrap().wake_by_ref();
                } else {
                    self.waker.take().unwrap().wake();
                }
                let _ = self.done.send(true);
            }
        }

        std::thread_local! {
            static TL_DATA: RefCell<Option<TLData>> = const { RefCell::new(None) };
        };

        let (send, recv) = channel();

        std::thread::spawn(move || {
            let rt = rt();
            rt.block_on(rt.spawn(poll_fn(move |cx| {
                let waker = cx.waker().clone();
                let send = send.clone();
                TL_DATA.with(|tl| {
                    tl.replace(Some(TLData {
                        by_ref,
                        waker: Some(waker),
                        done: send,
                    }));
                });
                Poll::Ready(())
            })))
            .unwrap();
        })
        .join()
        .unwrap();

        assert!(recv.recv().unwrap());
    }
}
