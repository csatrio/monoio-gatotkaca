//! Blocking calls (`blocking_recv`, `blocking_lock`, ...) and `block_in_place` on the shim: allowed
//! inside `block_in_place` (as in tokio), refused on a thread that drives a runtime.
#![cfg(all(feature = "rt-multi-thread", feature = "macros", feature = "sync"))]

use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::task;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_recv_inside_block_in_place() {
    let (tx, mut rx) = mpsc::channel(1);
    // The sender runs elsewhere: a worker or a blocking thread, never this one.
    std::thread::spawn(move || tx.blocking_send(7).unwrap());
    let v = task::block_in_place(|| rx.blocking_recv());
    assert_eq!(v, Some(7));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blocking_lock_and_oneshot_inside_block_in_place() {
    let m = Mutex::new(1);
    let (tx, rx) = oneshot::channel();
    tx.send(2).unwrap();
    let (a, b) = task::block_in_place(|| (*m.blocking_lock(), rx.blocking_recv().unwrap()));
    assert_eq!((a, b), (1, 2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_block_in_place_then_refused_again() {
    let (_tx, mut rx) = mpsc::channel::<()>(1);
    task::block_in_place(|| task::block_in_place(|| {}));
    // Outside block_in_place the thread drives the runtime again.
    let r = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rx.blocking_recv()));
    let msg = r.unwrap_err();
    let msg = msg
        .downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| msg.downcast_ref::<String>().cloned())
        .unwrap();
    assert!(
        msg.contains("Cannot block the current thread from within a runtime"),
        "{msg}"
    );
}

#[test]
fn blocking_recv_inside_block_in_place_on_worker_task() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let (tx, mut rx) = mpsc::channel(1);
    let out = rt.block_on(async move {
        let h = tokio::spawn(async move { task::block_in_place(|| rx.blocking_recv()) });
        tx.send(5).await.unwrap();
        h.await.unwrap()
    });
    assert_eq!(out, Some(5));
}
