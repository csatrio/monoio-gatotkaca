//! Closed-loop client, built once (from HEAD) and used against every server version. Each of
//! `--conns` connections sends a frame (4-byte LE total length + payload, sizes cycled per
//! connection from `--sizes`) and waits for the 70-byte reply. Connections are spread over
//! one runtime per `--client-cpus` entry. Prints frames/s and reply p50/p99/p999 over the
//! window (`--warmup` s after all connections are up, then `--duration` s).
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Barrier,
    },
    time::{Duration, Instant},
};

use monoio::{
    io::{AsyncReadRentExt, AsyncWriteRentExt},
    net::TcpStream,
    IoUringDriver, RuntimeBuilder,
};

fn arg(name: &str, default: &str) -> String {
    let mut it = std::env::args();
    while let Some(a) = it.next() {
        if a == name {
            return it.next().unwrap();
        }
    }
    default.to_string()
}

fn size(s: &str) -> usize {
    match s.strip_suffix('k') {
        Some(n) => n.parse::<usize>().unwrap() * 1024,
        None => s.parse().unwrap(),
    }
}

fn main() {
    let cpus: Vec<usize> = arg("--client-cpus", "3,4").split(',').map(|c| c.parse().unwrap()).collect();
    let conns: usize = arg("--conns", "8").parse().unwrap();
    let sizes: Vec<usize> = arg("--sizes", "4k,16k,64k").split(',').map(size).collect();
    let port: u16 = arg("--port", "7000").parse().unwrap();
    let warmup: f64 = arg("--warmup", "1").parse().unwrap();
    let duration: f64 = arg("--duration", "4").parse().unwrap();
    let measuring = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let up = Arc::new(Barrier::new(cpus.len() + 1));
    let next = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for (t, cpu) in cpus.iter().copied().enumerate() {
        let (measuring, stop, up, sizes, next) =
            (measuring.clone(), stop.clone(), up.clone(), sizes.clone(), next.clone());
        let mine: Vec<usize> = (0..conns).filter(|c| c % cpus.len() == t).collect();
        handles.push(std::thread::spawn(move || {
            let _ = monoio::utils::bind_to_cpu_set([cpu]);
            let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
            rt.block_on(async move {
                let mut streams = Vec::new();
                for c in &mine {
                    let s = TcpStream::connect(format!("127.0.0.1:{port}")).await.unwrap_or_else(|e| panic!("connect {c}: {e:?}"));
                    s.set_nodelay(true).unwrap();
                    streams.push((s, sizes[c % sizes.len()]));
                }
                let _ = next.fetch_add(mine.len(), Ordering::Relaxed);
                up.wait();
                let tasks: Vec<_> = streams
                    .into_iter()
                    .map(|(mut s, sz)| {
                        let (measuring, stop) = (measuring.clone(), stop.clone());
                        monoio::spawn(async move {
                            let mut frame = vec![7u8; sz];
                            frame[..4].copy_from_slice(&(sz as u32).to_le_bytes());
                            let mut reply = vec![0u8; 70];
                            let mut lat: Vec<u32> = Vec::with_capacity(1 << 16);
                            while !stop.load(Ordering::Relaxed) {
                                let t = Instant::now();
                                let (r, f) = s.write_all(frame).await;
                                frame = f;
                                r.unwrap();
                                let (r, rep) = s.read_exact(reply).await;
                                reply = rep;
                                r.unwrap();
                                if measuring.load(Ordering::Relaxed) {
                                    lat.push(t.elapsed().as_nanos() as u32);
                                }
                            }
                            lat
                        })
                    })
                    .collect();
                let mut all = Vec::new();
                for t in tasks {
                    all.extend(t.await.unwrap());
                }
                all
            })
        }));
    }
    let setup = Instant::now();
    up.wait();
    let setup_s = setup.elapsed().as_secs_f64();
    std::thread::sleep(Duration::from_secs_f64(warmup));
    measuring.store(true, Ordering::Relaxed);
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs_f64(duration));
    measuring.store(false, Ordering::Relaxed);
    let window = start.elapsed().as_secs_f64();
    stop.store(true, Ordering::Relaxed);
    let mut lat: Vec<u32> = handles.into_iter().flat_map(|h| h.join().unwrap()).collect();
    lat.sort_unstable();
    let q = |p: f64| lat[((lat.len() as f64 * p) as usize).min(lat.len() - 1)] as f64 / 1000.0;
    println!(
        "CLIENT conns={conns} setup_s={setup_s:.2} frames_per_s={:.0} p50_us={:.1} p99_us={:.1} p999_us={:.1}",
        lat.len() as f64 / window,
        q(0.5),
        q(0.99),
        q(0.999)
    );
}
