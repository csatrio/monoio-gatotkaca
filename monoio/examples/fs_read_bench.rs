//! File read throughput on warm (page-cached) data, one runtime thread.
//!
//! `cargo run --release -p adaptif-gatotkaca-monoio --example fs_read_bench -- [dir] [MiB]
//! [chunk KiB] [passes] [both|borrowed|owned]`
//!
//! Creates a `MiB` file in `dir` (default: the current directory), reads it once to warm the
//! page cache, then reads it `passes` times with each mode and prints MiB/s and µs per chunk:
//! - `borrowed`: `File::poll_read` into a caller buffer (tokio's `AsyncRead` shape);
//! - `owned`: `File::read_bytes_at` (one new `Bytes` per chunk).

use std::{
    future::poll_fn,
    io::Write,
    mem::MaybeUninit,
    time::{Duration, Instant},
};

use monoio::fs::File;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).cloned().unwrap_or_else(|| ".".into());
    let mib: usize = args.get(2).and_then(|s| s.parse().ok()).unwrap_or(256);
    let chunk_kib: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(64);
    let passes: usize = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(8);
    let mode = args.get(5).cloned().unwrap_or_else(|| "both".into());
    let size = mib << 20;
    let chunk = chunk_kib << 10;

    let path = std::path::Path::new(&dir).join("fs_read_bench.dat");
    {
        let mut f = std::fs::File::create(&path).unwrap();
        let block: Vec<u8> = (0..1 << 20).map(|i| (i % 251) as u8).collect();
        for _ in 0..mib {
            f.write_all(&block).unwrap();
        }
        f.sync_all().unwrap();
    }

    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .build()
        .unwrap();
    rt.block_on(async {
        // Warm the page cache.
        let _ = borrowed(&path, chunk).await;
        if mode != "owned" {
            report("borrowed", size, chunk, passes, || borrowed(&path, chunk)).await;
        }
        if mode != "borrowed" {
            report("owned", size, chunk, passes, || owned(&path, chunk, size)).await;
        }
    });
    std::fs::remove_file(&path).unwrap();
}

async fn report<F, Fut>(name: &str, size: usize, chunk: usize, passes: usize, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Duration>,
{
    let mut total = Duration::ZERO;
    for _ in 0..passes {
        total += f().await;
    }
    let secs = total.as_secs_f64();
    let bytes = (size * passes) as f64;
    let chunks = (size / chunk * passes) as f64;
    println!(
        "{name:>8}: {:>8.0} MiB/s  {:>6.2} us/chunk  ({passes} passes of {} MiB, {} KiB chunks)",
        bytes / secs / (1 << 20) as f64,
        secs * 1e6 / chunks,
        size >> 20,
        chunk >> 10,
    );
}

async fn borrowed(path: &std::path::Path, chunk: usize) -> Duration {
    let mut file = File::open(path).await.unwrap();
    let mut buf = vec![MaybeUninit::<u8>::uninit(); chunk];
    let start = Instant::now();
    loop {
        let n = poll_fn(|cx| file.poll_read(cx, &mut buf)).await.unwrap();
        if n == 0 {
            break;
        }
    }
    start.elapsed()
}

async fn owned(path: &std::path::Path, chunk: usize, size: usize) -> Duration {
    let file = File::open(path).await.unwrap();
    let start = Instant::now();
    let mut pos = 0;
    while pos < size {
        let b = file.read_bytes_at(chunk, pos as u64).await.unwrap();
        assert!(!b.is_empty());
        pos += b.len();
    }
    start.elapsed()
}
