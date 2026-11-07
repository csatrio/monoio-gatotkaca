//! Raw throughput of the old remote-waker queue (`LfQueue`) against `GkTreiberChannel` on a
//! `ChannelArena`, without a runtime: `P` pinned producer threads push 16-byte messages (the size
//! of a `Waker`), one pinned consumer drains them as the driver does. The driver's queue is
//! many-producer, so only mpsc channels (FIFO and `lifo`) are measured.
//!
//! ```text
//! cargo test --release -p adaptif-gatotkaca-monoio --test queue_bench -- --ignored --nocapture
//! ```
//! Env: `QB_CPU` (consumer, default 2), `QB_PRODUCER_CPUS` (default 3,4,5,6,7,8,9,10),
//! `QB_MESSAGES` (default 4,000,000), `QB_ROUNDS` (default 7).
//!
//! `LfQueue` is no longer used by the crate: its sources live in `tests/lf_queue_baseline` as
//! the baseline. `ChannelArena` is crate-private, so its source is compiled in directly.
#![cfg(feature = "utils")]

use std::{
    hint::spin_loop,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_utils::{GkThreadWaker, GkTreiberChannel, GkTreiberChannelConfig};

// `gk_arena` reaches the refcount helpers through `crate::utils::gk_rc`.
#[allow(dead_code)]
#[path = "../src/utils/gk_rc.rs"]
mod gk_rc;
mod utils {
    pub(crate) use super::gk_rc;
}
#[allow(dead_code)]
#[path = "../src/driver/gk_arena.rs"]
mod gk_arena;
#[allow(dead_code)]
#[path = "lf_queue_baseline/mod.rs"]
mod lf_queue;

use gk_arena::ChannelArena;
use lf_queue::{Consumer, LfQueue, LIMIT};

type Msg = [u64; 2];
/// One round: `(producers, messages per producer)` to elapsed time.
type Round<'a> = Box<dyn Fn(usize, u64) -> Duration + 'a>;

fn env_list(name: &str, default: &[usize]) -> Vec<usize> {
    std::env::var(name)
        .map(|v| v.split(',').map(|x| x.trim().parse().unwrap()).collect())
        .unwrap_or_else(|_| default.to_vec())
}

fn env_num(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .map(|v| v.parse().unwrap())
        .unwrap_or(default)
}

fn pin(cpu: usize) {
    let _ = monoio::utils::bind_to_cpu_set([cpu]);
}

/// Start `producers` threads running `body(i, per)` once `go` is set; returns their handles.
fn spawn_producers<S: Send + 'static>(
    senders: Vec<S>,
    cpus: &[usize],
    per: u64,
    go: &Arc<AtomicBool>,
    body: fn(&mut S, u64),
) -> Vec<thread::JoinHandle<()>> {
    senders
        .into_iter()
        .enumerate()
        .map(|(i, mut s)| {
            let go = go.clone();
            let cpu = cpus[i % cpus.len()];
            thread::spawn(move || {
                pin(cpu);
                while !go.load(Ordering::Acquire) {
                    spin_loop();
                }
                body(&mut s, per);
            })
        })
        .collect()
}

fn lf_round(producers: usize, per: u64, cpus: &[usize], fifo: bool) -> Duration {
    let queue = Arc::new(LfQueue::<Msg>::new(1024, LIMIT).unwrap());
    let go = Arc::new(AtomicBool::new(false));
    let handles = spawn_producers(vec![queue.clone(); producers], cpus, per, &go, |q, per| {
        for i in 0..per {
            let mut m = [i, i];
            while let Err(back) = q.push(m) {
                m = back;
                spin_loop();
            }
        }
    });
    let mut consumer = if fifo {
        Consumer::fifo()
    } else {
        Consumer::unordered()
    };
    let total = per * producers as u64;
    let start = Instant::now();
    go.store(true, Ordering::Release);
    let mut n = 0;
    while n < total {
        while let Some(m) = consumer.pop(&queue) {
            std::hint::black_box(m);
            n += 1;
        }
    }
    let elapsed = start.elapsed();
    for h in handles {
        h.join().unwrap();
    }
    consumer.clear(&queue);
    elapsed
}

fn gk_round(producers: usize, per: u64, cpus: &[usize], slab: usize, lifo: bool) -> Duration {
    let config = GkTreiberChannelConfig::DEFAULT
        .with_slab_nodes(slab)
        .with_grow_nodes(slab)
        .with_spin_polls(0)
        .with_lifo(lifo);
    let chan = GkTreiberChannel::<Msg, GkThreadWaker, ChannelArena>::with_memory(
        config,
        ChannelArena::new(64 << 10, usize::MAX),
    )
    .unwrap();
    let mut rx = chan.receiver().unwrap();
    let senders = (0..producers).map(|_| chan.sender().unwrap()).collect();
    let go = Arc::new(AtomicBool::new(false));
    let handles = spawn_producers(senders, cpus, per, &go, |s, per| {
        for i in 0..per {
            let mut m = [i, i];
            while let Err(e) = s.try_send(m) {
                m = match e {
                    adaptif_gatotkaca_utils::GkTrySendError::Full(m) => m,
                    adaptif_gatotkaca_utils::GkTrySendError::Closed(_) => return,
                };
                spin_loop();
            }
        }
    });
    let total = per * producers as u64;
    let start = Instant::now();
    go.store(true, Ordering::Release);
    let mut n = 0;
    while n < total {
        while let Some(m) = rx.try_recv() {
            std::hint::black_box(m);
            n += 1;
        }
    }
    let elapsed = start.elapsed();
    for h in handles {
        h.join().unwrap();
    }
    elapsed
}

#[test]
#[ignore = "benchmark: run with --release -- --ignored --nocapture"]
fn queue_bench() {
    let cpu = env_num("QB_CPU", 2) as usize;
    let cpus = env_list("QB_PRODUCER_CPUS", &[3, 4, 5, 6, 7, 8, 9, 10]);
    let messages = env_num("QB_MESSAGES", 4_000_000);
    let rounds = env_num("QB_ROUNDS", 7);
    let counts = env_list("QB_PRODUCERS", &[1, 2, 4, 8]);
    pin(cpu);
    println!(
        "queue_bench: {messages} x 16-byte messages, median and best of {rounds} rounds (M msg/s), \
         consumer cpu {cpu}, producers {cpus:?}"
    );
    let gk = |slab, lifo| -> Round<'_> {
        let cpus = &cpus;
        Box::new(move |p, per| gk_round(p, per, cpus, slab, lifo))
    };
    let variants: [(&str, Round<'_>); 6] = [
        (
            "lf_queue unordered",
            Box::new(|p, per| lf_round(p, per, &cpus, false)),
        ),
        (
            "lf_queue fifo",
            Box::new(|p, per| lf_round(p, per, &cpus, true)),
        ),
        ("gk fifo slab 256", gk(256, false)),
        ("gk lifo slab 256", gk(256, true)),
        ("gk fifo slab 4096", gk(4096, false)),
        ("gk lifo slab 4096", gk(4096, true)),
    ];
    for &p in &counts {
        let per = messages / p as u64;
        let total = (per * p as u64) as f64;
        for (name, run) in &variants {
            let mut rates: Vec<f64> = (0..rounds)
                .map(|_| total / run(p, per).as_secs_f64() / 1e6)
                .collect();
            rates.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "RESULT producers={p} {name:<22} median {:7.2} best {:7.2}",
                rates[rates.len() / 2],
                rates[rates.len() - 1]
            );
        }
    }
}
