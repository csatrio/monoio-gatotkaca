//! Latency of a cross-thread wake into a runtime that is asleep (feature `sync`).
//!
//! - `rr`: one task on each of two runtimes (`--cpu` and the first of `--peer-cpus`) wakes the
//!   other and waits for the answer, `--iters` times. Every wake lands on a parked runtime and
//!   is sent from a ring thread. Reports the round trip (two wakes).
//! - `ec`: like `rr`, but the two runtimes ping-pong `u64`s over two `event_channel`s (each
//!   message wakes the parked peer: a `MSG_RING` doorbell from a ring thread).
//! - `pp`: the floor: two plain threads wake each other with `Thread::unpark` (a futex).
//! - `tr`: a plain thread (first of `--peer-cpus`) wakes a task on a parked runtime and spins
//!   until the task answers through an atomic. Reports the round trip (one wake, one store).
//!
//! - `et`: a plain thread sends a `u64` over an `event_channel` into a parked runtime and spins
//!   until the receiving task answers through an atomic, once per `--wake` mode: `auto`
//!   (`IORING_REGISTER_SEND_MSG_RING`, eventfd on `defer_taskrun` rings), `eventfd`, `futex`
//!   (`IORING_OP_FUTEX_WAIT`).
//!
//! `--ring defer` builds the runtimes with `defer_taskrun`.
//!
//! ```text
//! cargo run --release -p adaptif-gatotkaca-monoio --features sync --example wake_latency -- \
//!     --cpu 2 --peer-cpus 3 --iters 200000 --rounds 5
//! ```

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
    rounds: usize,
    which: Vec<String>,
    defer: bool,
    wake: Vec<String>,
}

fn parse() -> Args {
    let mut a = Args {
        cpu: 2,
        peer_cpus: vec![3],
        iters: 200_000,
        rounds: 5,
        which: vec![
            "pp".into(),
            "rr".into(),
            "ec".into(),
            "tr".into(),
            "et".into(),
        ],
        defer: false,
        wake: vec!["eventfd".into(), "auto".into(), "futex".into()],
    };
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let v = it.next().unwrap_or_else(|| panic!("{k} needs a value"));
        match k.as_str() {
            "--cpu" => a.cpu = v.parse().unwrap(),
            "--peer-cpus" => a.peer_cpus = v.split(',').map(|x| x.parse().unwrap()).collect(),
            "--iters" => a.iters = v.parse().unwrap(),
            "--rounds" => a.rounds = v.parse().unwrap(),
            "--only" => a.which = v.split(',').map(String::from).collect(),
            "--ring" => a.defer = v == "defer",
            "--wake" => a.wake = v.split(',').map(String::from).collect(),
            _ => panic!("unknown argument {k}"),
        }
    }
    a
}

fn pin(cpu: usize) {
    let _ = bind_to_cpu_set([cpu]);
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

/// `--ring defer` builds `defer_taskrun` rings (the recommended server setup).
static DEFER: AtomicBool = AtomicBool::new(false);

fn runtime() -> monoio::Runtime<monoio::IoUringDriver> {
    let b = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new();
    if DEFER.load(Ordering::Relaxed) {
        b.defer_taskrun().build().unwrap()
    } else {
        // A plain ring (`new()` alone picks `defer_taskrun` on kernels that have it).
        b.kernel_defaults(false).build().unwrap()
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

/// Round-trip times of `ec`, in nanoseconds. Each side creates the channel it receives on
/// (an `EventReceiver` stays on its thread) and hands the sender to the other.
fn ec_round(a: &Args) -> Vec<u64> {
    let (pong_tx, mut pong_rx) = monoio::uring::event_channel::<u64>().unwrap();
    let (give, take) = std::sync::mpsc::channel();
    let peer = {
        let cpu = a.peer_cpus[0];
        thread::spawn(move || {
            pin(cpu);
            let (ping_tx, mut ping_rx) = monoio::uring::event_channel::<u64>().unwrap();
            give.send(ping_tx).unwrap();
            runtime().block_on(async move {
                while let Some(v) = ping_rx.recv().await {
                    pong_tx.send(v).unwrap();
                }
            })
        })
    };
    let ping_tx = take.recv().unwrap();
    let mut times = Vec::with_capacity(a.iters);
    runtime().block_on(async {
        for i in 0..a.iters as u64 {
            let t = Instant::now();
            ping_tx.send(i).unwrap();
            assert_eq!(pong_rx.recv().await, Some(i));
            times.push(t.elapsed().as_nanos() as u64);
        }
    });
    drop(ping_tx);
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

/// Round-trip times of `et` with wake mode `mode`, in nanoseconds.
fn et_round(a: &Args, mode: monoio::uring::EventWakeMode) -> Vec<u64> {
    let pong = Arc::new(AtomicBool::new(false));
    let iters = a.iters;
    let (give, take) = std::sync::mpsc::channel();
    let driver = {
        let pong = pong.clone();
        let cpu = a.cpu;
        thread::spawn(move || {
            pin(cpu);
            let (tx, mut rx) = monoio::uring::EventChannelBuilder::new()
                .wake_mode(mode)
                .build::<u64>()
                .unwrap();
            give.send(tx).unwrap();
            runtime().block_on(async move {
                while rx.recv().await.is_some() {
                    pong.store(true, Ordering::Release);
                }
            })
        })
    };
    let tx = take.recv().unwrap();
    let mut times = Vec::with_capacity(iters);
    for i in 0..iters as u64 {
        let t = Instant::now();
        tx.send(i).unwrap();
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
    drop(tx);
    driver.join().unwrap();
    times
}

/// Round-trip times of `pp`: two plain threads waking each other with `Thread::unpark` (a
/// futex), the floor for any wake of a sleeping thread.
fn pp_round(a: &Args) -> Vec<u64> {
    let ping = Arc::new(AtomicBool::new(false));
    let pong = Arc::new(AtomicBool::new(false));
    let iters = a.iters;
    let me = thread::current();
    let peer = {
        let (ping, pong) = (ping.clone(), pong.clone());
        let cpu = a.peer_cpus[0];
        thread::spawn(move || {
            pin(cpu);
            for _ in 0..iters {
                while !ping.swap(false, Ordering::Acquire) {
                    thread::park();
                }
                pong.store(true, Ordering::Release);
                me.unpark();
            }
        })
    };
    let mut times = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t = Instant::now();
        ping.store(true, Ordering::Release);
        peer.thread().unpark();
        while !pong.swap(false, Ordering::Acquire) {
            thread::park();
        }
        times.push(t.elapsed().as_nanos() as u64);
    }
    peer.join().unwrap();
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
    let a = parse();
    DEFER.store(a.defer, Ordering::Relaxed);
    println!(
        "wake_latency: {} iterations, best median of {} rounds, cpu {}, peer {:?}",
        a.iters, a.rounds, a.cpu, a.peer_cpus
    );
    if a.which.iter().any(|w| w == "rr") {
        pin(a.cpu);
        let rounds = (0..a.rounds).map(|_| rr_round(&a)).collect();
        report("rr", rounds);
    }
    if a.which.iter().any(|w| w == "ec") {
        pin(a.cpu);
        let rounds = (0..a.rounds).map(|_| ec_round(&a)).collect();
        report("ec", rounds);
    }
    if a.which.iter().any(|w| w == "pp") {
        pin(a.cpu);
        let rounds = (0..a.rounds).map(|_| pp_round(&a)).collect();
        report("pp", rounds);
    }
    if a.which.iter().any(|w| w == "tr") {
        // This thread wakes; the runtime thread pins itself to `--cpu`.
        pin(a.peer_cpus[0]);
        let rounds = (0..a.rounds).map(|_| tr_round(&a)).collect();
        report("tr", rounds);
    }
    if a.which.iter().any(|w| w == "et") {
        use monoio::uring::EventWakeMode;
        pin(a.peer_cpus[0]);
        for w in &a.wake {
            let mode = match w.as_str() {
                "auto" => EventWakeMode::Auto,
                "eventfd" => EventWakeMode::Eventfd,
                "futex" => EventWakeMode::Futex,
                _ => panic!("unknown --wake {w}"),
            };
            let rounds = (0..a.rounds).map(|_| et_round(&a, mode)).collect();
            report(&format!("et-{w}"), rounds);
        }
    }
}
