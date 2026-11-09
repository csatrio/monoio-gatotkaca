//! Task-path microbenchmark: the cost of spawning, polling and joining tasks on one runtime.
//!
//! `cargo run --release -p adaptif-gatotkaca-monoio --example task_bench [--features sync]`
//!
//! - `spawn_join`: spawn a task that returns at once and await its `JoinHandle`, one at a time.
//! - `spawn_batch`: spawn 1024 tasks, then await all their handles.
//! - `yield`: two tasks yielding to each other (one poll per yield, no spawn).
//!
//! Prints ns per operation (best of 5 runs).

use std::time::Instant;

use monoio::{IoUringDriver, RuntimeBuilder};

fn best_of<F: FnMut() -> f64>(mut f: F) -> f64 {
    (0..5).map(|_| f()).fold(f64::MAX, f64::min)
}

fn main() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
    const N: u64 = 1 << 20;

    let ns = best_of(|| {
        rt.block_on(async {
            let start = Instant::now();
            for i in 0..N {
                let h = monoio::spawn(async move { i });
                let _ = std::hint::black_box(h.await);
            }
            start.elapsed().as_nanos() as f64 / N as f64
        })
    });
    println!("spawn_join   {ns:8.1} ns/task");

    let ns = best_of(|| {
        rt.block_on(async {
            let start = Instant::now();
            let mut handles = Vec::with_capacity(1024);
            for _ in 0..N / 1024 {
                for i in 0..1024u64 {
                    handles.push(monoio::spawn(async move { i }));
                }
                for h in handles.drain(..) {
                    let _ = std::hint::black_box(h.await);
                }
            }
            start.elapsed().as_nanos() as f64 / N as f64
        })
    });
    println!("spawn_batch  {ns:8.1} ns/task");

    let ns = best_of(|| {
        rt.block_on(async {
            let start = Instant::now();
            let a = monoio::spawn(async {
                for _ in 0..N / 2 {
                    monoio::task::yield_now().await;
                }
            });
            let b = monoio::spawn(async {
                for _ in 0..N / 2 {
                    monoio::task::yield_now().await;
                }
            });
            let _ = a.await;
            let _ = b.await;
            start.elapsed().as_nanos() as f64 / N as f64
        })
    });
    println!("yield        {ns:8.1} ns/poll");
}
