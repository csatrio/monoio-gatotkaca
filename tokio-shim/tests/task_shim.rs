//! Shim-specific `tokio::task` / runtime checks: auto-trait guarantees, the blocking-call panic,
//! `JoinSet` placement on a multi-thread runtime, `LocalSet` as a future, `unconstrained`.
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "sync",
    feature = "time"
))]

use std::collections::HashSet;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;

use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinHandle, JoinSet, LocalKey, LocalSet};

const BLOCK_MSG: &str = "Cannot block the current thread from within a runtime. This happens because a \
                         function attempted to block the current thread while the thread is being used \
                         to drive asynchronous tasks.";

// ---- static auto-trait checks (compile-time) ----

fn assert_send_sync<T: Send + Sync>() {}
fn assert_send<T: Send>() {}

/// `<T as AmbiguousIfSend<_>>::some_item()` compiles only if `T` is not `Send`.
trait AmbiguousIfSend<A> {
    fn some_item() {}
}
impl<T: ?Sized> AmbiguousIfSend<()> for T {}
impl<T: ?Sized + Send> AmbiguousIfSend<u8> for T {}

/// The same for `Sync`.
trait AmbiguousIfSync<A> {
    fn some_item() {}
}
impl<T: ?Sized> AmbiguousIfSync<()> for T {}
impl<T: ?Sized + Sync> AmbiguousIfSync<u8> for T {}

tokio::task_local! {
    static KEY: u32;
}

#[test]
fn send_sync_assertions() {
    assert_send_sync::<JoinSet<u32>>();
    assert_send_sync::<JoinSet<Vec<String>>>();
    assert_send_sync::<JoinHandle<u32>>();
    assert_send_sync::<AbortHandle>();
    assert_send_sync::<Runtime>();
    assert_send_sync::<Handle>();
    assert_send_sync::<LocalKey<u32>>();
    assert_send::<tokio::task::JoinError>();
    assert_send::<tokio::task::futures::TaskLocalFuture<u32, std::future::Ready<()>>>();

    // `LocalSet` is `!Send` and `!Sync`, like tokio's: these lines do not compile if it is.
    <LocalSet as AmbiguousIfSend<_>>::some_item();
    <LocalSet as AmbiguousIfSync<_>>::some_item();

    // The `task_local!` macro is exported at the crate root.
    let _: &LocalKey<u32> = &KEY;
}

// ---- blocking calls inside a runtime ----

fn panic_message(r: Result<(), Box<dyn std::any::Any + Send>>) -> String {
    let err = r.expect_err("expected a panic");
    match err.downcast::<String>() {
        Ok(s) => *s,
        Err(err) => match err.downcast::<&'static str>() {
            Ok(s) => (*s).to_string(),
            Err(_) => panic!("panic payload is not a string"),
        },
    }
}

#[test]
fn blocking_recv_in_current_thread_block_on_panics() {
    let rt = Builder::new_current_thread().build().unwrap();
    let r = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let (_tx, mut rx) = mpsc::channel::<u8>(1);
            let _ = rx.blocking_recv();
        })
    }));
    assert_eq!(panic_message(r), BLOCK_MSG);
}

#[test]
fn blocking_recv_in_multi_thread_block_on_panics() {
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let r = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let (_tx, mut rx) = mpsc::channel::<u8>(1);
            let _ = rx.blocking_recv();
        })
    }));
    assert_eq!(panic_message(r), BLOCK_MSG);
}

#[test]
fn blocking_recv_in_worker_task_panics() {
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let err = rt
        .block_on(async {
            tokio::spawn(async {
                let (_tx, mut rx) = mpsc::channel::<u8>(1);
                let _ = rx.blocking_recv();
            })
            .await
        })
        .unwrap_err();
    assert!(err.is_panic());
    let payload = err.into_panic();
    let msg = payload
        .downcast_ref::<&'static str>()
        .map(|s| s.to_string())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap();
    assert_eq!(msg, BLOCK_MSG);
}

#[test]
fn blocking_lock_in_runtime_panics() {
    let rt = Builder::new_current_thread().build().unwrap();
    let r = catch_unwind(AssertUnwindSafe(|| {
        rt.block_on(async {
            let m = tokio::sync::Mutex::new(0u8);
            let _g = m.blocking_lock();
        })
    }));
    assert_eq!(panic_message(r), BLOCK_MSG);
}

#[test]
fn blocking_recv_outside_runtime_works() {
    let (tx, mut rx) = mpsc::channel::<u8>(1);
    let t = thread::spawn(move || tx.blocking_send(7).unwrap());
    assert_eq!(rx.blocking_recv(), Some(7));
    t.join().unwrap();
}

#[test]
fn blocking_recv_in_spawn_blocking_works() {
    for rt in [
        Builder::new_current_thread().build().unwrap(),
        Builder::new_multi_thread()
            .worker_threads(2)
            .build()
            .unwrap(),
    ] {
        let got = rt.block_on(async {
            let (tx, mut rx) = mpsc::channel::<u8>(1);
            let jh = tokio::task::spawn_blocking(move || rx.blocking_recv());
            tx.send(42).await.unwrap();
            jh.await.unwrap()
        });
        assert_eq!(got, Some(42));
    }
}

#[test]
fn blocking_recv_after_enter_guard_works() {
    // A thread that only entered the runtime context is not driving it.
    let rt = Builder::new_current_thread().build().unwrap();
    let _enter = rt.enter();
    let (tx, mut rx) = mpsc::channel::<u8>(1);
    tx.try_send(1).unwrap();
    assert_eq!(rx.blocking_recv(), Some(1));
}

// ---- JoinSet placement ----

#[test]
fn join_set_spawn_places_tasks_on_workers() {
    let rt = Builder::new_multi_thread()
        .worker_threads(3)
        .thread_name("shim-rt-worker")
        .build()
        .unwrap();
    let main = thread::current().id();
    rt.block_on(async {
        assert_eq!(thread::current().id(), main);
        let mut set = JoinSet::new();
        for _ in 0..24 {
            set.spawn(async {
                let t = thread::current();
                (t.id(), t.name().map(str::to_owned))
            });
        }
        let mut ids = HashSet::new();
        while let Some(res) = set.join_next().await {
            let (id, name) = res.unwrap();
            assert_ne!(id, main, "a JoinSet task ran on the block_on thread");
            assert!(
                name.as_deref()
                    .is_some_and(|n| n.starts_with("shim-rt-worker")),
                "unexpected thread name {name:?}"
            );
            ids.insert(id);
        }
        assert!(!ids.is_empty());
    });
}

#[test]
fn join_set_spawn_on_and_blocking_on() {
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let handle = rt.handle().clone();
    let main = thread::current().id();
    let mut set = JoinSet::new();
    set.spawn_on(async { thread::current().id() }, &handle);
    set.spawn_blocking_on(|| thread::current().id(), &handle);
    let ids = rt.block_on(set.join_all());
    assert_eq!(ids.len(), 2);
    assert!(ids.iter().all(|id| *id != main));
}

#[test]
fn join_set_spawn_blocking_runs_off_the_driving_thread() {
    let rt = Builder::new_current_thread().build().unwrap();
    let main = thread::current().id();
    rt.block_on(async {
        let mut set = JoinSet::new();
        for i in 0..4 {
            set.spawn_blocking(move || (i, thread::current().id()));
        }
        while let Some(res) = set.join_next_with_id().await {
            let (_task, (_i, id)) = res.unwrap();
            assert_ne!(id, main);
        }
    });
}

#[test]
fn join_set_finished_before_registration_is_not_lost() {
    // The task finishes before `join_next` ever polls: the output must still come out.
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    rt.block_on(async {
        let mut set = JoinSet::new();
        let handles: Vec<_> = (0..16).map(|i| set.spawn(async move { i })).collect();
        while handles.iter().any(|h| !h.is_finished()) {
            tokio::task::yield_now().await;
        }
        let mut got = Vec::new();
        while let Some(r) = set.join_next().await {
            got.push(r.unwrap());
        }
        got.sort();
        assert_eq!(got, (0..16).collect::<Vec<_>>());
        assert!(set.is_empty());
    });
}

// ---- LocalSet ----

#[test]
fn local_set_as_future_waits_for_all_tasks() {
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    let local = LocalSet::new();
    let done = std::rc::Rc::new(std::cell::Cell::new(0u32));
    for i in 0..4u64 {
        let done = done.clone();
        local.spawn_local(async move {
            tokio::time::sleep(std::time::Duration::from_millis(5 * i)).await;
            done.set(done.get() + 1);
        });
    }
    // Spawned before the set ran: waits for the set, then runs.
    rt.block_on(local);
    assert_eq!(done.get(), 4);
}

#[test]
fn local_set_future_is_ready_when_empty() {
    let rt = Builder::new_current_thread().build().unwrap();
    rt.block_on(LocalSet::new());
}

#[test]
fn local_set_block_on() {
    let rt = Builder::new_current_thread().build().unwrap();
    let local = LocalSet::new();
    let rc = std::rc::Rc::new(5);
    let rc2 = rc.clone();
    let h = local.spawn_local(async move { *rc2 + 1 });
    let out = local.block_on(&rt, async move { h.await.unwrap() });
    assert_eq!(out, 6);
}

#[test]
#[should_panic(expected = "`spawn_local` called from outside of a `task::LocalSet`")]
fn spawn_local_outside_runtime_panics_with_tokios_message() {
    tokio::task::spawn_local(async {});
}

// ---- coop ----

#[test]
fn unconstrained_returns_unconstrained() {
    let rt = Builder::new_current_thread().build().unwrap();
    let fut: tokio::task::Unconstrained<_> = tokio::task::unconstrained(async { 3 });
    let again: tokio::task::coop::Unconstrained<_> = tokio::task::coop::unconstrained(async { 4 });
    assert_eq!(rt.block_on(fut), 3);
    assert_eq!(rt.block_on(again), 4);
    rt.block_on(tokio::task::consume_budget());
}

// Nested `task::spawn_local` inside a `LocalSet` task joins the set.
mod nested_spawn_local {
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::Duration;
    use tokio::task::{self, LocalSet};
    use tokio::time::sleep;

    struct SetOnDrop(Rc<Cell<bool>>);
    impl Drop for SetOnDrop {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn awaiting_the_set_waits_for_nested_tasks() {
        let done = Rc::new(Cell::new(false));
        let local = LocalSet::new();
        local.spawn_local({
            let done = done.clone();
            async move {
                task::spawn_local(async move {
                    sleep(Duration::from_millis(50)).await;
                    done.set(true);
                });
            }
        });
        local.await;
        assert!(done.get());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_the_set_cancels_nested_tasks() {
        let dropped = Rc::new(Cell::new(false));
        let local = LocalSet::new();
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        local.spawn_local({
            let dropped = dropped.clone();
            async move {
                task::spawn_local(async move {
                    let _flag = SetOnDrop(dropped);
                    std::future::pending::<()>().await;
                });
                tx.send(()).unwrap();
            }
        });
        // Tasks of a started set also run when the set is not polled.
        local.run_until(async { rx.await.unwrap() }).await;
        task::yield_now().await;
        assert!(!dropped.get());
        drop(local);
        for _ in 0..4 {
            task::yield_now().await;
        }
        assert!(dropped.get());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn nested_spawn_from_a_task_while_the_set_is_not_polled() {
        let local = LocalSet::new();
        let done = Rc::new(Cell::new(0));
        local.run_until(async {}).await;
        local.spawn_local({
            let done = done.clone();
            async move {
                let d = done.clone();
                task::spawn_local(async move { d.set(d.get() + 1) });
                task::yield_now().await;
                done.set(done.get() + 10);
            }
        });
        local.await;
        assert_eq!(done.get(), 11);
    }

    #[test]
    fn previous_set_is_restored() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let outer = LocalSet::new();
        let inner = LocalSet::new();
        let hits = Rc::new(Cell::new(0));
        rt.block_on(outer.run_until(async {
            inner
                .run_until(async {
                    let h = hits.clone();
                    task::spawn_local(async move { h.set(h.get() + 1) });
                })
                .await;
            // Back in `outer`: a spawn now joins `outer`, not `inner`.
            let h = hits.clone();
            task::spawn_local(async move { h.set(h.get() + 10) });
        }));
        rt.block_on(async {
            drop(inner);
            outer.await;
        });
        assert_eq!(hits.get(), 11);
    }

    #[test]
    fn spawn_local_after_entering_a_local_runtime() {
        let rt = tokio::runtime::LocalRuntime::new().unwrap();
        let done = Rc::new(Cell::new(false));
        {
            let _g = rt.enter();
            let d = done.clone();
            task::spawn_local(async move { d.set(true) });
        }
        rt.block_on(task::yield_now());
        assert!(done.get());
    }
}
