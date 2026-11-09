//! Cost of `multi_thread::compat::spawn` (placement) against the local `monoio::spawn`.
//!
//! `cargo run --release -p adaptif-gatotkaca-monoio --features sync --example compat_bench [-- workers]`
//!
//! - `local spawn_join` / `local spawn_batch`: on a 1-worker runtime, from a task on the worker
//!   (placement keeps it there): `monoio::spawn` then `compat::spawn`, one at a time and 1024 at
//!   a time.
//! - `remote spawn_join`: from `block_on` (the caller's ring) onto the workers and back, one at
//!   a time (a round trip through a worker's control channel).
//! - `remote spawn_batch`: from `block_on`, 1024 at a time over `workers` workers (default 4).
//!
//! Prints ns per task (best of 5 runs).

use std::time::Instant;

use monoio::multi_thread::compat::{spawn, Builder};

fn best_of<F: FnMut() -> f64>(mut f: F) -> f64 {
    (0..5).map(|_| f()).fold(f64::MAX, f64::min)
}

const N: u64 = 1 << 18;

async fn join_one<const COMPAT: bool>() -> f64 {
    let start = Instant::now();
    for i in 0..N {
        let h = if COMPAT {
            spawn(async move { i })
        } else {
            monoio::spawn(async move { i })
        };
        let _ = std::hint::black_box(h.await);
    }
    start.elapsed().as_nanos() as f64 / N as f64
}

async fn batch<const COMPAT: bool>() -> f64 {
    let start = Instant::now();
    let mut handles = Vec::with_capacity(1024);
    for _ in 0..N / 1024 {
        for i in 0..1024u64 {
            handles.push(if COMPAT {
                spawn(async move { i })
            } else {
                monoio::spawn(async move { i })
            });
        }
        for h in handles.drain(..) {
            let _ = std::hint::black_box(h.await);
        }
    }
    start.elapsed().as_nanos() as f64 / N as f64
}

fn main() {
    let workers: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().expect("workers"))
        .unwrap_or(4);

    let one = Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .unwrap();
    let on_worker = |f: fn()
        -> std::pin::Pin<Box<dyn std::future::Future<Output = f64> + Send>>| {
        best_of(|| one.block_on(async { spawn(f()).await.unwrap() }))
    };
    let ns = on_worker(|| Box::pin(join_one::<false>()));
    println!("local  spawn_join  monoio::spawn {ns:8.1} ns/task");
    let ns = on_worker(|| Box::pin(join_one::<true>()));
    println!("local  spawn_join  compat::spawn {ns:8.1} ns/task");
    let ns = on_worker(|| Box::pin(batch::<false>()));
    println!("local  spawn_batch monoio::spawn {ns:8.1} ns/task");
    let ns = on_worker(|| Box::pin(batch::<true>()));
    println!("local  spawn_batch compat::spawn {ns:8.1} ns/task");
    drop(one);

    let rt = Builder::new_multi_thread()
        .worker_threads(workers)
        .build()
        .unwrap();
    let ns = best_of(|| rt.block_on(join_one::<true>()));
    println!("remote spawn_join  ({workers} workers) {ns:8.1} ns/task");
    let ns = best_of(|| rt.block_on(batch::<true>()));
    println!("remote spawn_batch ({workers} workers) {ns:8.1} ns/task");
}
