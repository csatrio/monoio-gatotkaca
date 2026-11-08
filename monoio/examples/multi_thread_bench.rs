//! SO_REUSEPORT echo over the multi-threaded runtime (`RuntimeBuilder::multi_thread`), and the
//! cost of its opt-in remote spawn.
//!
//! cargo run --release -p adaptif-gatotkaca-monoio --features sync --example multi_thread_bench -- \
//!     [--workers 1,2,4,6] [--client-threads 4] [--conns 64] [--size 64] [--secs 3] \
//!     [--pin] [--steer] [--remote]
//!
//! - `echo` (one round per `--workers` entry): a server runtime of W workers binds one
//!   SO_REUSEPORT socket per worker with `listen("127.0.0.1:0")`, and each worker accepts and
//!   echoes on its own ring. A client runtime of `--client-threads` workers (started with
//!   `launch`) opens `--conns` connections between them; each does closed-loop ping-pong of
//!   `--size` bytes for `--secs` seconds. Prints messages/s (round trips, all connections),
//!   round-trip p50/p99 and how the kernel spread the connections over the server workers.
//!   Both runtimes end with `Handle::shutdown()`.
//! - `--pin`: server workers on the first W CPUs of the affinity mask, client workers on the
//!   CPUs after them (unpinned when there are not enough). `--steer` (needs `--pin`): the server
//!   sets SO_INCOMING_CPU on each worker's socket (`steer_by_cpu`).
//! - `--remote`: `Handle::spawn_on` round trip (`remote_spawn(true)`): worker 0 spawns an empty
//!   task onto worker 1 and awaits it, back to back (p50/p99), next to `spawn_on` itself and a
//!   plain `monoio::spawn` + await.

use std::{
    cell::Cell,
    pin::pin,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};

use monoio::{
    buf::IoBuf,
    io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRentExt},
    multi_thread::{self, Handle},
    net::{ListenerOpts, TcpStream},
    uring::libc,
    IoUringDriver, RuntimeBuilder,
};

struct Opts {
    workers: Vec<usize>,
    client_threads: usize,
    conns: usize,
    size: usize,
    secs: f64,
    pin: bool,
    steer: bool,
    remote: bool,
}

fn parse() -> Opts {
    let mut o = Opts {
        workers: vec![1, 2, 4, 6],
        client_threads: 4,
        conns: 64,
        size: 64,
        secs: 3.0,
        pin: false,
        steer: false,
        remote: false,
    };
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut val = || {
            args.next()
                .unwrap_or_else(|| panic!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--workers" => {
                o.workers = val()
                    .split(',')
                    .map(|w| w.trim().parse().expect("--workers 1,2,4"))
                    .collect()
            }
            "--client-threads" => o.client_threads = val().parse().unwrap(),
            "--conns" => o.conns = val().parse().unwrap(),
            "--size" => o.size = val().parse().unwrap(),
            "--secs" => o.secs = val().parse().unwrap(),
            "--pin" => o.pin = true,
            "--steer" => o.steer = true,
            "--remote" => o.remote = true,
            other => panic!("unknown flag {other}"),
        }
    }
    assert!(!o.steer || o.pin, "--steer needs --pin");
    assert!(o.client_threads >= 1 && o.conns >= 1 && o.size >= 1);
    o
}

/// The CPUs this process may run on, in order.
fn affinity() -> Vec<usize> {
    // SAFETY: plain syscall into a zeroed cpu_set_t we own.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } != 0 {
        return (0..thread::available_parallelism().map_or(1, |n| n.get())).collect();
    }
    (0..libc::CPU_SETSIZE as usize)
        .filter(|&c| unsafe { libc::CPU_ISSET(c, &set) })
        .collect()
}

fn pct(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)] as f64 / 1000.0
}

/// Echo every byte back until EOF or an error.
async fn echo(mut c: TcpStream, size: usize) {
    let _ = c.set_nodelay(true);
    let mut buf = vec![0u8; size.max(4096)];
    loop {
        let (r, b) = c.read(buf).await;
        let n = match r {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        let (r, s) = c.write_all(b.slice(..n)).await;
        buf = s.into_inner();
        if r.is_err() {
            return;
        }
    }
}

/// One client connection: ping-pong `size` bytes from `go` until `stop`.
async fn ping_pong(
    mut c: TcpStream,
    size: usize,
    go: Arc<AtomicBool>,
    stop: Rc<Cell<bool>>,
) -> Vec<u32> {
    let mut lat = Vec::with_capacity(1 << 16);
    let mut buf = vec![0x5au8; size];
    while !go.load(Ordering::Acquire) && !stop.get() {
        monoio::time::sleep(Duration::from_millis(1)).await;
    }
    while !stop.get() {
        let t = Instant::now();
        let (r, b) = c.write_all(buf).await;
        if r.is_err() {
            break;
        }
        let (r, b) = c.read_exact(b).await;
        buf = b;
        if r.is_err() {
            break;
        }
        lat.push(t.elapsed().as_nanos().min(u32::MAX as u128) as u32);
    }
    lat
}

fn echo_round(o: &Opts, w: usize, cpus: &[usize]) {
    let pinned = o.pin && cpus.len() >= w + o.client_threads;
    if o.pin && !pinned {
        println!(
            "  (not pinned: {} CPUs < {w} server + {} client workers)",
            cpus.len(),
            o.client_threads
        );
    }

    // Server: one SO_REUSEPORT socket per worker, accept until `stopping()`.
    let size = o.size;
    let mut sb = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(w)
        .thread_name("server")
        .listen("127.0.0.1:0", ListenerOpts::new())
        .shutdown_grace(Duration::from_secs(1));
    if pinned {
        sb = sb.pin_threads(cpus[..w].iter().copied());
        if o.steer {
            sb = sb.steer_by_cpu(true);
        }
    }
    let (addr_tx, addr_rx) = mpsc::channel();
    let server = sb
        .launch(move |info| {
            let addr_tx = addr_tx.clone();
            async move {
                let l = info.listener(0).expect("listener");
                if info.index == 0 {
                    addr_tx.send(l.local_addr().unwrap()).unwrap();
                }
                let mut accepted = 0usize;
                let mut stop = pin!(multi_thread::stopping());
                loop {
                    monoio::select! {
                        _ = &mut stop => break,
                        r = l.accept() => match r {
                            Ok((c, _)) => {
                                accepted += 1;
                                monoio::spawn(echo(c, size));
                            }
                            Err(e) => {
                                eprintln!("accept on server worker {}: {e}", info.index);
                                break;
                            }
                        }
                    }
                }
                accepted
            }
        })
        .expect("server runtime");
    let addr = addr_rx.recv().expect("server address");

    // Client: `--conns` connections over `--client-threads` workers.
    let ct = o.client_threads;
    let conns = o.conns;
    let go = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(AtomicUsize::new(0));
    let mut cb = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(ct)
        .thread_name("client")
        .shutdown_grace(Duration::from_secs(5));
    if pinned {
        cb = cb.pin_threads(cpus[w..w + ct].iter().copied());
    }
    let client = {
        let (go, ready) = (go.clone(), ready.clone());
        cb.launch(move |info| {
            let (go, ready) = (go.clone(), ready.clone());
            async move {
                let mine = conns / ct + usize::from(info.index < conns % ct);
                let stop = Rc::new(Cell::new(false));
                let mut tasks = Vec::with_capacity(mine);
                for _ in 0..mine {
                    let c = TcpStream::connect(addr).await.expect("connect");
                    let _ = c.set_nodelay(true);
                    tasks.push(monoio::spawn(ping_pong(c, size, go.clone(), stop.clone())));
                    ready.fetch_add(1, Ordering::Release);
                }
                multi_thread::stopping().await;
                stop.set(true);
                let mut lat = Vec::new();
                for t in tasks {
                    lat.extend(t.await);
                }
                lat
            }
        })
        .expect("client runtime")
    };
    while ready.load(Ordering::Acquire) < conns {
        if client.is_finished() {
            break;
        }
        thread::sleep(Duration::from_millis(1));
    }
    let begin = Instant::now();
    go.store(true, Ordering::Release);
    thread::sleep(Duration::from_secs_f64(o.secs));
    client.handle().shutdown();
    let elapsed = begin.elapsed();
    let mut lat: Vec<u32> = Vec::new();
    for (i, r) in client.join().into_iter().enumerate() {
        match r {
            Ok(v) => lat.extend(v),
            Err(e) => eprintln!("client worker {i}: {e}"),
        }
    }
    server.handle().shutdown();
    let per: Vec<String> = server
        .join()
        .into_iter()
        .map(|r| r.map_or_else(|e| format!("{e}"), |n| n.to_string()))
        .collect();

    lat.sort_unstable();
    println!(
        "  server workers {w}: {:>9.0} msg/s  rtt p50 {:>7.1} µs  p99 {:>7.1} µs  connections per worker [{}]",
        lat.len() as f64 / elapsed.as_secs_f64(),
        pct(&lat, 0.50),
        pct(&lat, 0.99),
        per.join(", ")
    );
}

fn remote_round() {
    const N: usize = 20_000;
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .remote_spawn(true)
        .build()
        .expect("runtime");
    let r = rt.block_on(|info| async move {
        if info.index != 0 {
            return None;
        }
        let h = Handle::current();
        let mut rtt = Vec::with_capacity(N);
        let mut call = Vec::with_capacity(N);
        for _ in 0..N {
            let t = Instant::now();
            let j = h.spawn_on(1, || async {});
            call.push(t.elapsed().as_nanos() as u32);
            j.await.unwrap();
            rtt.push(t.elapsed().as_nanos() as u32);
        }
        let mut local = Vec::with_capacity(N);
        for _ in 0..N {
            let t = Instant::now();
            monoio::spawn(async {}).await;
            local.push(t.elapsed().as_nanos() as u32);
        }
        Some((rtt, call, local))
    });
    let (mut rtt, mut call, mut local) = r
        .into_iter()
        .next()
        .and_then(|r| r.ok().flatten())
        .expect("worker 0 result");
    for (name, v) in [
        ("worker 0 -> 1 spawn_on + await", &mut rtt),
        ("spawn_on call alone", &mut call),
        ("monoio::spawn + await (same ring)", &mut local),
    ] {
        v.sort_unstable();
        println!(
            "  {name:<34} p50 {:>7.2} µs  p99 {:>7.2} µs",
            pct(v, 0.50),
            pct(v, 0.99)
        );
    }
}

fn main() {
    let o = parse();
    let cpus = affinity();
    println!(
        "echo: {} conns over {} client workers, {} B frames, {} s per round{}{}",
        o.conns,
        o.client_threads,
        o.size,
        o.secs,
        if o.pin { ", pinned" } else { ", unpinned" },
        if o.steer {
            ", SO_INCOMING_CPU steering"
        } else {
            ""
        }
    );
    if o.steer {
        println!(
            "  note: over loopback a connection's packets are processed on the client's CPU, so \
             steering sends each connection to the server worker pinned there (or hashes it when \
             none is): the split follows the client CPUs, not the load"
        );
    }
    for &w in &o.workers {
        echo_round(&o, w.max(1), &cpus);
    }
    if o.remote {
        println!("\nremote spawn round trip (back to back, {} runs)", 20_000);
        remote_round();
    }
}
