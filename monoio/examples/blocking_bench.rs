//! `spawn_blocking` pools compared: `DefaultThreadPool` on its two queues (`ring`: per-runtime
//! rings; `mpmc`: `GkTreiberMpmc`, per-runtime Treiber stacks reaped whole), both with tokio's
//! wake protocol, against the `threadpool` crate (the previous default).
//!
//! cargo run --release -p adaptif-gatotkaca-monoio --features sync --example blocking_bench -- \
//!     [--runtimes 1,4,8] [--threads 8] [--jobs 20000] [--pools ring,mpmc,threadpool] \
//!     [--rescue-us 50]   (`mpmc`: `rescue_after`)
//!
//! Per pool and runtime count (each runtime on its own thread, all sharing one pool of
//! `--threads` threads):
//! - `submit`: runtime-side cost of one `spawn_blocking` (N empty jobs queued, not awaited yet),
//!   then `jobs/s` until all N are done (pool throughput with every runtime submitting at once).
//! - `rtt hot`: spawn and await one empty job at a time, back to back (p50/p99).
//! - `rtt idle`: the same with 200 µs between jobs, so workers park (includes their wake-up).
//!
//! Then: `1ms jobs` (4 runtimes queue 50 × threads jobs of 1 ms between them at once; wall time,
//! ideal 50 ms), `blocked head` (one runtime queues a 20 ms job, then 200 empty ones; time until
//! the empty ones are done, ideal well below 20 ms), `fairness` (runtime 0 floods 50 × threads
//! jobs of 1 ms, runtime 1 measures its round trip meanwhile), and for the two `DefaultThreadPool`
//! queues `grown` (round trip after the pool grew to 256 threads that all woke the runtime once:
//! the cost of a waker queue with many registered senders).

use std::{
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

use monoio::{
    blocking::{BlockingQueue, BlockingTask, DefaultThreadPool, ThreadPool},
    spawn_blocking, IoUringDriver, RuntimeBuilder,
};

#[derive(Clone)]
struct Baseline(threadpool::ThreadPool);

impl ThreadPool for Baseline {
    fn schedule_task(&self, task: BlockingTask) {
        self.0.execute(move || task.run());
    }
}

#[derive(Clone)]
enum Pool {
    New(DefaultThreadPool),
    Baseline(Baseline),
}

impl Pool {
    fn make(kind: &str, threads: usize) -> Pool {
        match kind {
            "ring" | "mpmc" => Pool::New(
                DefaultThreadPool::builder()
                    .queue(queue(kind))
                    .rescue_after(rescue_after())
                    .core_threads(threads)
                    .max_threads(threads)
                    .build()
                    .unwrap(),
            ),
            "threadpool" => Pool::Baseline(Baseline(threadpool::ThreadPool::new(threads))),
            other => panic!("unknown pool {other}"),
        }
    }

    fn boxed(&self) -> Box<dyn ThreadPool + Send> {
        match self {
            Pool::New(p) => Box::new(p.clone()),
            Pool::Baseline(p) => Box::new(p.clone()),
        }
    }
}

static RESCUE_US: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(50);

fn rescue_after() -> Duration {
    Duration::from_micros(RESCUE_US.load(std::sync::atomic::Ordering::Relaxed))
}

fn queue(kind: &str) -> BlockingQueue {
    match kind {
        "mpmc" => BlockingQueue::Mpmc,
        _ => BlockingQueue::Ring,
    }
}

struct Args {
    runtimes: Vec<usize>,
    threads: usize,
    jobs: usize,
    pools: Vec<String>,
    rescue_us: u64,
}

fn args() -> Args {
    let mut a = Args {
        runtimes: vec![1, 4, 8],
        threads: 8,
        jobs: 20_000,
        pools: vec!["ring".into(), "mpmc".into(), "threadpool".into()],
        rescue_us: 50,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let v = it.next().unwrap_or_else(|| panic!("{flag} needs a value"));
        match flag.as_str() {
            "--runtimes" => a.runtimes = v.split(',').map(|x| x.parse().unwrap()).collect(),
            "--threads" => a.threads = v.parse().unwrap(),
            "--jobs" => a.jobs = v.parse().unwrap(),
            "--pools" => a.pools = v.split(',').map(String::from).collect(),
            "--rescue-us" => a.rescue_us = v.parse().unwrap(),
            other => panic!("unknown flag {other}"),
        }
    }
    a
}

/// Run `f(index)` on `n` runtimes (one thread each) attached to `pool`, started together.
fn on_runtimes<T: Send + 'static>(
    pool: &Pool,
    n: usize,
    f: impl Fn(usize) -> std::pin::Pin<Box<dyn std::future::Future<Output = T>>> + Send + Sync + 'static,
) -> Vec<T> {
    let f = Arc::new(f);
    let barrier = Arc::new(Barrier::new(n));
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let (pool, f, barrier) = (pool.boxed(), f.clone(), barrier.clone());
            thread::spawn(move || {
                let mut rt = RuntimeBuilder::<IoUringDriver>::new()
                    .attach_thread_pool(pool)
                    .enable_timer()
                    .build()
                    .unwrap();
                barrier.wait();
                rt.block_on(f(i))
            })
        })
        .collect();
    threads.into_iter().map(|t| t.join().unwrap()).collect()
}

fn pct(v: &mut [u64], p: f64) -> u64 {
    v.sort_unstable();
    v[((v.len() as f64 * p) as usize).min(v.len() - 1)]
}

fn us(ns: u64) -> String {
    format!("{:.1}", ns as f64 / 1000.0)
}

async fn rtt(n: usize, gap: Option<Duration>) -> Vec<u64> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        if let Some(g) = gap {
            monoio::time::sleep(g).await;
        }
        let t = Instant::now();
        spawn_blocking(|| ()).await.unwrap();
        out.push(t.elapsed().as_nanos() as u64);
    }
    out
}

fn main() {
    let a = args();
    RESCUE_US.store(a.rescue_us, std::sync::atomic::Ordering::Relaxed);
    println!(
        "threads per pool: {}, jobs per runtime: {}\n",
        a.threads, a.jobs
    );
    println!(
        "{:<11} {:>3} | {:>10} {:>11} | {:>9} {:>9} | {:>9} {:>9}",
        "pool", "rt", "submit ns", "jobs/s", "hot p50", "hot p99", "idle p50", "idle p99"
    );
    for kind in &a.pools {
        for &n in &a.runtimes {
            let pool = Pool::make(kind, a.threads);
            let jobs = a.jobs;

            // submit + throughput
            let begin = Instant::now();
            let submit: Vec<u64> = on_runtimes(&pool, n, move |_| {
                Box::pin(async move {
                    let t = Instant::now();
                    let joins: Vec<_> = (0..jobs).map(|_| spawn_blocking(|| ())).collect();
                    let per = t.elapsed().as_nanos() as u64 / jobs as u64;
                    for j in joins {
                        j.await.unwrap();
                    }
                    per
                })
            });
            let total = begin.elapsed();
            let submit_ns = submit.iter().sum::<u64>() / n as u64;
            let jobs_s = (jobs * n) as f64 / total.as_secs_f64();

            let mut hot: Vec<u64> =
                on_runtimes(&pool, n, move |_| Box::pin(rtt((jobs / 4).max(1000), None))).concat();
            let mut idle: Vec<u64> = on_runtimes(&pool, n, |_| {
                Box::pin(rtt(500, Some(Duration::from_micros(200))))
            })
            .concat();
            println!(
                "{:<11} {:>3} | {:>10} {:>11.0} | {:>9} {:>9} | {:>9} {:>9}",
                kind,
                n,
                submit_ns,
                jobs_s,
                us(pct(&mut hot, 0.5)),
                us(pct(&mut hot, 0.99)),
                us(pct(&mut idle, 0.5)),
                us(pct(&mut idle, 0.99)),
            );
        }
    }

    println!(
        "\n1ms jobs: 4 runtimes queue {} jobs of 1 ms at once (wall ms, ideal 50)",
        50 * a.threads
    );
    for kind in &a.pools {
        let pool = Pool::make(kind, a.threads);
        let per = 50 * a.threads / 4;
        let mut walls = Vec::new();
        for _ in 0..3 {
            let begin = Instant::now();
            on_runtimes(&pool, 4, move |_| {
                Box::pin(async move {
                    let joins: Vec<_> = (0..per)
                        .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(1))))
                        .collect();
                    for j in joins {
                        j.await.unwrap();
                    }
                })
            });
            walls.push(begin.elapsed().as_secs_f64() * 1000.0);
        }
        println!(
            "  {:<11} {}",
            kind,
            walls
                .iter()
                .map(|w| format!("{w:.1}"))
                .collect::<Vec<_>>()
                .join(" / ")
        );
    }

    println!("\nblocked head: a 20 ms job, then 200 empty ones (ms until the empty ones are done)");
    for kind in &a.pools {
        let pool = Pool::make(kind, a.threads);
        let res = on_runtimes(&pool, 1, |_| {
            Box::pin(async {
                let mut out = Vec::new();
                for _ in 0..5 {
                    let slow = spawn_blocking(|| thread::sleep(Duration::from_millis(20)));
                    let begin = Instant::now();
                    let quick: Vec<_> = (0..200).map(|_| spawn_blocking(|| ())).collect();
                    for j in quick {
                        j.await.unwrap();
                    }
                    out.push(begin.elapsed().as_secs_f64() * 1000.0);
                    slow.await.unwrap();
                }
                out
            })
        });
        println!(
            "  {:<11} {}",
            kind,
            res[0]
                .iter()
                .map(|w| format!("{w:.2}"))
                .collect::<Vec<_>>()
                .join(" / ")
        );
    }

    println!("\nfairness: runtime 0 floods 50 x threads jobs of 1 ms; runtime 1 round trip (µs)");
    for kind in &a.pools {
        let pool = Pool::make(kind, a.threads);
        let flood = 50 * a.threads;
        let res = on_runtimes(&pool, 2, move |i| {
            Box::pin(async move {
                if i == 0 {
                    let joins: Vec<_> = (0..flood)
                        .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(1))))
                        .collect();
                    for j in joins {
                        j.await.unwrap();
                    }
                    Vec::new()
                } else {
                    monoio::time::sleep(Duration::from_millis(5)).await;
                    rtt(100, Some(Duration::from_millis(1))).await
                }
            })
        });
        let mut v = res.concat();
        println!(
            "  {:<11} p50 {:>9}  p99 {:>9}",
            kind,
            us(pct(&mut v, 0.5)),
            us(pct(&mut v, 0.99))
        );
    }

    for kind in a.pools.iter().filter(|p| *p != "threadpool") {
        println!(
            "\ngrown ({kind}): elastic pool, round trip before and after growing to 256 threads"
        );
        let pool = DefaultThreadPool::builder()
            .queue(queue(kind))
            .rescue_after(rescue_after())
            .core_threads(1)
            .max_threads(256)
            .keep_alive(Some(Duration::from_secs(60)))
            .build()
            .unwrap();
        let pool = Pool::New(pool);
        let res = on_runtimes(&pool, 1, |_| {
            Box::pin(async {
                let mut before = rtt(5000, None).await;
                // Every task blocks, so the pool grows to its maximum and each thread wakes us.
                let joins: Vec<_> = (0..256)
                    .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(20))))
                    .collect();
                for j in joins {
                    j.await.unwrap();
                }
                let mut after = rtt(5000, None).await;
                let mut idle = rtt(500, Some(Duration::from_micros(200))).await;
                [
                    pct(&mut before, 0.5),
                    pct(&mut before, 0.99),
                    pct(&mut after, 0.5),
                    pct(&mut after, 0.99),
                    pct(&mut idle, 0.5),
                    pct(&mut idle, 0.99),
                ]
            })
        });
        let r = res[0];
        let threads = match &pool {
            Pool::New(p) => p.stats().threads,
            Pool::Baseline(_) => 0,
        };
        println!(
            "  before: hot p50 {} p99 {} | after ({threads} threads): hot p50 {} p99 {}, idle p50 {} p99 {}",
            us(r[0]),
            us(r[1]),
            us(r[2]),
            us(r[3]),
            us(r[4]),
            us(r[5])
        );
    }
}
