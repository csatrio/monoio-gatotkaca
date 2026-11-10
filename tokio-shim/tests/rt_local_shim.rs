//! `runtime::LocalRuntime` (tokio 1.54.1, stable) and its user tokio-util `LocalPoolHandle`
//! (`spawn_pinned`), on the shim.
#![cfg(all(feature = "rt", feature = "macros", feature = "sync"))]

use std::rc::Rc;
use std::sync::mpsc;

use tokio::runtime::{Builder, LocalOptions, LocalRuntime, RuntimeFlavor};
use tokio::task;

#[test]
fn spawn_local_rc_inside_and_before_block_on() {
    let rt = LocalRuntime::new().unwrap();
    assert_eq!(rt.handle().runtime_flavor(), RuntimeFlavor::CurrentThread);
    // Spawned before `block_on`: runs once the runtime is driven.
    let rc = Rc::new(5);
    let early = rt.spawn_local({
        let rc = rc.clone();
        async move { *rc + 1 }
    });
    let out = rt.block_on(async move {
        let inner = task::spawn_local(async move { *rc * 2 });
        (early.await.unwrap(), inner.await.unwrap())
    });
    assert_eq!(out, (6, 10));
}

#[test]
fn send_spawn_from_other_thread_then_spawn_local() {
    // tokio-util spawn_pinned's pattern: a `Send` spawn through the handle from another thread,
    // which then `spawn_local`s a `!Send` future on the runtime thread.
    let rt = LocalRuntime::new().unwrap();
    let handle = rt.handle().clone();
    let (tx, rx) = mpsc::channel();
    let rt_thread = std::thread::current().id();
    let other = std::thread::spawn(move || {
        handle.spawn(async move {
            let jh = task::spawn_local(async move {
                let rc = Rc::new(std::thread::current().id());
                *rc
            });
            tx.send(jh.await.unwrap()).unwrap();
        })
    });
    let jh = other.join().unwrap();
    rt.block_on(async move { jh.await.unwrap() });
    assert_eq!(rx.recv().unwrap(), rt_thread);
}

#[test]
fn spawn_blocking_and_enter() {
    let rt = LocalRuntime::new().unwrap();
    let jh = rt.spawn_blocking(|| 7);
    assert_eq!(rt.block_on(jh).unwrap(), 7);
    let _g = rt.enter();
    assert!(tokio::runtime::Handle::try_current().is_ok());
}

#[test]
#[should_panic(expected = "multi_thread is not supported for LocalRuntime")]
fn build_local_on_multi_thread_panics() {
    let _ = Builder::new_multi_thread()
        .worker_threads(1)
        .build_local(LocalOptions::default());
}

#[test]
fn local_runtime_is_not_send() {
    // Inherent-vs-trait method probe: the inherent `is_send` (true) applies only when
    // `LocalRuntime: Send`; otherwise the trait's (false) is picked.
    trait NotSend {
        fn is_send(&self) -> bool {
            false
        }
    }
    impl<T> NotSend for T {}
    struct Probe<T>(std::marker::PhantomData<T>);
    #[allow(dead_code)] // unused exactly when `LocalRuntime: !Send`
    impl<T: Send> Probe<T> {
        fn is_send(&self) -> bool {
            true
        }
    }
    assert!(!Probe::<LocalRuntime>(std::marker::PhantomData).is_send());
}

#[test]
fn tokio_util_local_pool_handle() {
    let rt = Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    rt.block_on(async {
        let pool = tokio_util::task::LocalPoolHandle::new(2);
        let outs: Vec<_> = (0..8)
            .map(|i| {
                pool.spawn_pinned(move || async move {
                    let rc = Rc::new(i);
                    task::yield_now().await;
                    *rc * 3
                })
            })
            .collect();
        let mut sum = 0;
        for jh in outs {
            sum += jh.await.unwrap();
        }
        assert_eq!(sum, (0..8).map(|i| i * 3).sum::<i32>());
    });
}
