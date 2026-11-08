//! `wake_latency`'s `rr` and `tr` modes with each version's default runtime (feature `sync`).
use std::{
    future::poll_fn,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::{Poll, Waker},
    thread,
    time::{Duration, Instant},
};

use monoio::utils::bind_to_cpu_set;

struct Args {
    cpu: usize,
    peer_cpus: Vec<usize>,
    iters: usize,
}

fn pin(cpu: usize) {
    let _ = bind_to_cpu_set([cpu]);
}

fn runtime() -> monoio::Runtime<monoio::IoUringDriver> {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new().build().unwrap()
}

/// A flag one side sets and the other waits on, with the waiter's waker.
#[derive(Default)]
struct Slot {
    set: AtomicBool,
    waker: Mutex<Option<Waker>>,
}

impl Slot {
    fn signal(&self) {
        self.set.store(true, Ordering::Release);
        if let Some(w) = self.waker.lock().unwrap().take() {
            w.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.swap(false, Ordering::Acquire) {
                return Poll::Ready(());
            }
            *self.waker.lock().unwrap() = Some(cx.waker().clone());
            if self.set.swap(false, Ordering::Acquire) {
                self.waker.lock().unwrap().take();
                return Poll::Ready(());
            }
            Poll::Pending
        })
        .await
    }
}

/// Round-trip times of `rr`, in nanoseconds.
fn rr_round(a: &Args) -> Vec<u64> {
    let ping = Arc::new(Slot::default());
    let pong = Arc::new(Slot::default());
    let iters = a.iters;
    let peer = {
        let (ping, pong) = (ping.clone(), pong.clone());
        let cpu = a.peer_cpus[0];
        thread::spawn(move || {
            pin(cpu);
            runtime().block_on(async move {
                for _ in 0..iters {
                    ping.wait().await;
                    pong.signal();
                }
            })
        })
    };
    let mut times = Vec::with_capacity(iters);
    runtime().block_on(async {
        for _ in 0..iters {
            let t = Instant::now();
            ping.signal();
            pong.wait().await;
            times.push(t.elapsed().as_nanos() as u64);
        }
    });
    peer.join().unwrap();
    times
}

/// Round-trip times of `tr`, in nanoseconds.
fn tr_round(a: &Args) -> Vec<u64> {
    let ping = Arc::new(Slot::default());
    let pong = Arc::new(AtomicBool::new(false));
    let iters = a.iters;
    let ready = Arc::new(AtomicBool::new(false));
    let driver = {
        let (ping, pong, ready) = (ping.clone(), pong.clone(), ready.clone());
        let cpu = a.cpu;
        thread::spawn(move || {
            pin(cpu);
            runtime().block_on(async move {
                ready.store(true, Ordering::Release);
                for _ in 0..iters {
                    ping.wait().await;
                    pong.store(true, Ordering::Release);
                }
            })
        })
    };
    while !ready.load(Ordering::Acquire) {
        std::hint::spin_loop();
    }
    let mut times = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t = Instant::now();
        ping.signal();
        while !pong.swap(false, Ordering::Acquire) {
            std::hint::spin_loop();
        }
        times.push(t.elapsed().as_nanos() as u64);
        // Give the runtime time to park again, so every wake finds it asleep.
        let idle = Instant::now();
        while idle.elapsed() < Duration::from_micros(20) {
            std::hint::spin_loop();
        }
    }
    driver.join().unwrap();
    times
}

fn report(name: &str, rounds: Vec<Vec<u64>>) {
    // The round with the lowest median.
    let mut best: Option<(u64, Vec<u64>)> = None;
    for mut t in rounds {
        t.sort_unstable();
        let med = t[t.len() / 2];
        if best.as_ref().is_none_or(|(m, _)| med < *m) {
            best = Some((med, t));
        }
    }
    let (_, t) = best.unwrap();
    let q = |p: f64| t[((t.len() as f64 * p) as usize).min(t.len() - 1)] as f64 / 1000.0;
    let mean = t.iter().sum::<u64>() as f64 / t.len() as f64 / 1000.0;
    println!(
        "RESULT {name} rtt_us mean={mean:.2} p50={:.2} p90={:.2} p99={:.2} p999={:.2}",
        q(0.5),
        q(0.9),
        q(0.99),
        q(0.999)
    );
}

fn main() {
    let a = Args { cpu: 2, peer_cpus: vec![3], iters: 20_000 };
    pin(a.cpu);
    report("rr", (0..3).map(|_| rr_round(&a)).collect());
    pin(a.peer_cpus[0]);
    report("tr", (0..3).map(|_| tr_round(&a)).collect());
}
