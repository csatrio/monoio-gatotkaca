//! `#[tokio::test]` (both flavors) and `tokio::spawn` on the shim runtime.
#![cfg(all(feature = "rt-multi-thread", feature = "macros"))]

#[tokio::test]
async fn current_thread_spawn() {
    assert_eq!(tokio::spawn(async { 1 + 1 }).await.unwrap(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_thread_spawn() {
    let hs: Vec<_> = (0..64).map(|i| tokio::spawn(async move { i })).collect();
    let mut sum = 0;
    for h in hs {
        sum += h.await.unwrap();
    }
    assert_eq!(sum, (0..64).sum::<i32>());
}
