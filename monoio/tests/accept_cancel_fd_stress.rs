//! No fd leak under accept-cancel stress: `accept` raced against a very short timer or a
//! yield while a client thread connects at random times; accepted streams are dropped or
//! taken out with `try_into_raw_fd` and closed by hand. Once the runtime is idle, the
//! process has as many fds as before the loop.
//!
//! One test in its own binary: it counts the entries of `/proc/self/fd`, so nothing else in the
//! process may open fds meanwhile.
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::Poll,
    time::Duration,
};

use monoio::net::TcpListener;

const ITERATIONS: usize = 2000;

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

/// Pending once (waking itself), then ready: cancels a racing op right after it was pushed,
/// often before the ring was entered.
async fn yield_once() {
    let mut first = true;
    std::future::poll_fn(|cx| {
        if first {
            first = false;
            cx.waker().wake_by_ref();
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        // xorshift64
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
        | 1
}

fn stress(variant: &str) {
    let mut b = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new();
    if variant == "defer" {
        b = b.defer_taskrun();
    }
    let mut rt = b.enable_timer().build().expect("runtime");
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        // Warm up whatever the runtime opens lazily (one accept, one timer).
        let warm = std::thread::spawn(move || drop(std::net::TcpStream::connect(addr).unwrap()));
        drop(listener.accept().await.unwrap());
        warm.join().unwrap();
        monoio::time::sleep(Duration::from_millis(20)).await;
        let baseline = open_fds();

        let stop = Arc::new(AtomicBool::new(false));
        let client = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut rng = Rng(seed());
                let mut n = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_micros(rng.next() % 1500));
                    if let Ok(c) =
                        std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(100))
                    {
                        n += 1;
                        drop(c);
                    }
                }
                n
            })
        };

        let mut rng = Rng(seed().rotate_left(17));
        let (mut accepted, mut taken) = (0usize, 0usize);
        for i in 0..ITERATIONS {
            let res = if i & 1 == 0 {
                monoio::select! {
                    r = listener.accept() => Some(r),
                    _ = monoio::time::sleep(Duration::from_micros(rng.next() % 1000)) => None,
                }
            } else {
                monoio::select! {
                    r = listener.accept() => Some(r),
                    _ = yield_once() => None,
                }
            };
            if let Some(r) = res {
                let (stream, _) = r.unwrap();
                accepted += 1;
                if rng.next() & 1 == 0 {
                    drop(stream);
                } else {
                    // A fresh accepted stream has no op in flight.
                    let fd = stream.try_into_raw_fd().expect("only handle");
                    // SAFETY: handed over by `try_into_raw_fd`: ours alone to close.
                    assert_eq!(unsafe { libc::close(fd) }, 0, "fd closed twice");
                    taken += 1;
                }
            }
        }

        stop.store(true, Ordering::Relaxed);
        let connects = client.join().unwrap();
        // Idle: the cancel completions are reaped and what they accepted is closed.
        monoio::time::sleep(Duration::from_millis(200)).await;
        let now = open_fds();
        eprintln!(
            "{variant}: {connects} connects, {accepted} accepted ({taken} via try_into_raw_fd), \
             fds {baseline} -> {now}"
        );
        assert!(accepted > 0 && taken > 0, "the race never accepted");
        assert_eq!(now, baseline, "fd leak ({variant})");
        drop(listener);
    });
}

#[test]
fn accept_cancel_no_fd_leak() {
    stress("plain");
    stress("defer");
}
