//! Shim-own test (no upstream counterpart): the `#[tokio::main]` / `#[tokio::test]` flavor mapping
//! (tokio-macros 2.7.2, vendored) onto the shim's runtime builder.
#![cfg(all(
    feature = "rt-multi-thread",
    feature = "macros",
    feature = "sync",
    feature = "time",
    feature = "test-util"
))]

use std::collections::HashSet;
use std::rc::Rc;
use std::thread::ThreadId;
use tokio::runtime::{Handle, RuntimeFlavor};

#[tokio::test]
async fn test_default_is_current_thread() {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::CurrentThread
    );
    let test_thread = std::thread::current().id();
    let id = tokio::spawn(async { std::thread::current().id() })
        .await
        .unwrap();
    assert_eq!(id, test_thread);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn test_multi_thread_workers() {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::MultiThread
    );
    let test_thread = std::thread::current().id();
    let handles: Vec<_> = (0..48)
        .map(|_| {
            tokio::spawn(async {
                tokio::task::yield_now().await;
                std::thread::sleep(std::time::Duration::from_millis(2));
                std::thread::current().id()
            })
        })
        .collect();
    let mut ids: HashSet<ThreadId> = HashSet::new();
    for h in handles {
        ids.insert(h.await.unwrap());
    }
    assert!(!ids.contains(&test_thread), "task ran on the test thread");
    assert!(ids.len() >= 2, "only {} distinct worker threads", ids.len());
}

#[tokio::test(flavor = "local")]
async fn test_local_flavor_spawn_local() {
    let rc = Rc::new(5u32);
    let rc2 = rc.clone();
    let out = tokio::task::spawn_local(async move { *rc2 + 1 })
        .await
        .unwrap();
    assert_eq!(out, 6);
    assert_eq!(Rc::strong_count(&rc), 1);
}

#[tokio::main]
async fn main_default() -> u32 {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::MultiThread
    );
    let main_thread = std::thread::current().id();
    let id = tokio::spawn(async { std::thread::current().id() })
        .await
        .unwrap();
    assert_ne!(id, main_thread);
    7
}

#[tokio::main(flavor = "current_thread")]
async fn main_current_thread() -> &'static str {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::CurrentThread
    );
    let t = std::thread::current().id();
    assert_eq!(
        tokio::spawn(async { std::thread::current().id() })
            .await
            .unwrap(),
        t
    );
    "done"
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main_multi_explicit() -> RuntimeFlavor {
    Handle::current().runtime_flavor()
}

#[tokio::main(flavor = "local")]
async fn main_local() -> u32 {
    let rc = Rc::new(1u32);
    tokio::task::spawn_local(async move { *rc + 1 })
        .await
        .unwrap()
}

#[test]
fn main_macro_flavors() {
    assert_eq!(main_default(), 7);
    assert_eq!(main_current_thread(), "done");
    assert_eq!(main_multi_explicit(), RuntimeFlavor::MultiThread);
    assert_eq!(main_local(), 2);
}

#[tokio::test(crate = "tokio")]
async fn test_crate_attribute() {
    assert_eq!(
        Handle::current().runtime_flavor(),
        RuntimeFlavor::CurrentThread
    );
}

#[tokio::main(crate = "tokio", flavor = "current_thread")]
async fn main_crate_attr() -> u8 {
    3
}

#[test]
fn main_crate_attribute() {
    assert_eq!(main_crate_attr(), 3);
}

#[tokio::test(start_paused = false)]
async fn test_start_paused_false() {
    tokio::task::yield_now().await;
}

#[tokio::test(start_paused = true)]
async fn test_start_paused_true() {
    let start = tokio::time::Instant::now();
    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(3600));
}
