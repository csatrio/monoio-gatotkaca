//! `tokio::gk::fixed` (STIER-FIXED, static-file tier T1): registered-buffer file reads
//! (`read_fixed_at`, `FixedBytes`) lent to a tokio `TcpStream` with `ZcLender::lend_fixed`, checked
//! against the invariants of the module docs of `gk/fixed.rs` and the section "Registered
//! buffers" of `gk/zc.rs`:
//!
//! - I2, buffer lifetime: a registered buffer goes back to its pool (`stats().in_use` drops) only
//!   when every holder is gone: `FixedBytes`/`Bytes` clones and every `SEND_ZC` of a range of it
//!   until its notification CQE, also when the write future and the stream were dropped first
//!   (the lend registry entry holds it only weakly, #1497);
//! - I3, owned only: only a slice fully inside a lent buffer goes out with `SEND_ZC` (the
//!   counters of the thread's ring, `zc_stats`, are the proof); a partly overlapping one goes
//!   through `writev`; the peer gets exactly the bytes written, in write order;
//! - I5, fallback: with every buffer of the pool held, a read is an ordinary one (`is_fixed`
//!   false) with the same bytes; also for a read longer than a buffer.
//!
//! Each test runs on its own current-thread runtime, so on its own thread's pool (the default
//! one, 32 x 64 KiB: `configure` is process-global and is never called here). The peer is a
//! blocking std socket on a thread. Every wait is bounded.
#![warn(rust_2018_idioms)]
#![cfg(all(
    target_os = "linux",
    feature = "fs",
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "rt",
    feature = "time",
    feature = "gk-metrics"
))]

use std::future::{poll_fn, Future};
use std::io::Read;
use std::net::{SocketAddr, TcpStream as StdTcpStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use socket2::{Domain, Socket, Type};
use tokio::fs::File;
use tokio::gk::fixed::{read_fixed_at, stats, FixedBytes, FixedPoolStats};
use tokio::gk::zc::{zc_stats, TcpStreamZcExt, ZcStats, FIXED_ZC_MIN_LEN};
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

const KIB: usize = 1024;
const MIB: usize = 1024 * 1024;

// `FixedBytes` crosses threads (hyper's body chunks): `Send + Sync + Clone`.
const _: fn() = || {
    fn send_sync_clone<T: Send + Sync + Clone + Unpin + 'static>() {}
    send_sync_clone::<FixedBytes>();
};

fn assert_send<T: Send>(_: &T) {}

/// Runs `f` on a fresh current-thread runtime, bounded by 30 s.
fn run<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(30), f)
                .await
                .expect("test timed out")
        })
}

fn zc() -> ZcStats {
    zc_stats().expect("zc_stats inside the runtime")
}

/// This thread's pool (made by the first `read_fixed_at` on it).
fn pool() -> FixedPoolStats {
    stats().expect("no pool on this thread (no read_fixed_at yet, or it could not be made)")
}

fn in_use() -> usize {
    pool().in_use
}

fn pattern(len: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.wrapping_mul(2_654_435_761) | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as u8
        })
        .collect()
}

/// A file in the temp dir with `data`, removed on drop.
struct TempPath(PathBuf);

impl TempPath {
    fn new(tag: &str, data: &[u8]) -> TempPath {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "gk_fixed-{}-{tag}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::write(&path, data).unwrap();
        TempPath(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// A temp file with `data`, opened for reading (call inside the runtime).
async fn file_with(tag: &str, data: &[u8]) -> (TempPath, File) {
    let t = TempPath::new(tag, data);
    let f = File::open(t.path()).await.unwrap();
    (t, f)
}

/// `read_fixed_at`, bounded by 10 s.
async fn read(file: &File, len: usize, pos: u64) -> FixedBytes {
    tokio::time::timeout(Duration::from_secs(10), read_fixed_at(file, len, pos))
        .await
        .expect("read_fixed_at timed out")
        .unwrap()
}

/// A registered read of `len` bytes at `pos` of `file`, whose contents are `data`.
async fn read_fixed(file: &File, data: &[u8], len: usize, pos: usize) -> FixedBytes {
    let fb = read(file, len, pos as u64).await;
    assert!(fb.is_fixed(), "read at {pos} did not use the pool: {fb:?}");
    assert!(fb.buf_index().is_some());
    assert!(fb[..] == data[pos..pos + fb.len()], "bytes at {pos} differ");
    fb
}

/// A connected loopback pair: the sender (non-blocking, for `TcpStream::from_std`) with
/// `SO_SNDBUF = sndbuf` if given, and the peer (blocking, 10 s read timeout). `slow_peer` gives
/// the listener a 4 KiB `SO_RCVBUF` before `listen`, so the window stays tiny from the handshake
/// on and bytes the peer does not read stay in the sender's write queue (and their notification
/// does not come). Pool buffers are page aligned, so the slow peer does not hit the
/// persist-timer case described at `tracked` in tests/gk_zc.rs (#1464).
fn std_pair(sndbuf: Option<usize>, slow_peer: bool) -> (StdTcpStream, StdTcpStream) {
    let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    if slow_peer {
        listener.set_recv_buffer_size(4096).unwrap();
    }
    listener
        .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
        .unwrap();
    listener.listen(1).unwrap();
    let addr = listener.local_addr().unwrap().as_socket().unwrap();
    let listener: std::net::TcpListener = listener.into();

    let client = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    if let Some(n) = sndbuf {
        client.set_send_buffer_size(n).unwrap();
    }
    client.connect(&addr.into()).unwrap();
    let client: StdTcpStream = client.into();
    client.set_nonblocking(true).unwrap();
    let (peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    (client, peer)
}

/// A tokio sender and a blocking peer (call inside the runtime).
fn pair() -> (TcpStream, StdTcpStream) {
    let (client, peer) = std_pair(None, false);
    (TcpStream::from_std(client).unwrap(), peer)
}

/// A tokio sender with an 8 MiB send buffer and a slow peer that does not read yet.
fn slow_pair() -> (TcpStream, StdTcpStream) {
    let (client, peer) = std_pair(Some(8 * MIB), true);
    (TcpStream::from_std(client).unwrap(), peer)
}

/// Reads the peer to EOF on a thread after `delay`; the bytes and whether EOF was seen (rather
/// than the read timeout or an error) come on the channel.
fn read_to_eof_on_thread(
    mut peer: StdTcpStream,
    delay: Duration,
) -> mpsc::Receiver<(Vec<u8>, bool)> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        let mut out = Vec::new();
        let mut buf = vec![0; 256 * KIB];
        let eof = loop {
            match peer.read(&mut buf) {
                Ok(0) => break true,
                Ok(k) => out.extend_from_slice(&buf[..k]),
                Err(_) => break false,
            }
        };
        let _ = tx.send((out, eof));
    });
    rx
}

/// Waits for the channel without blocking the runtime thread (the runtime drives the sends).
async fn recv<T>(rx: &mpsc::Receiver<T>, limit: Duration) -> T {
    let start = Instant::now();
    loop {
        match rx.try_recv() {
            Ok(v) => return v,
            Err(mpsc::TryRecvError::Disconnected) => panic!("peer thread failed"),
            Err(mpsc::TryRecvError::Empty) => {}
        }
        assert!(start.elapsed() < limit, "peer gave no result in {limit:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Shuts the sender down and returns everything the peer read up to EOF.
async fn finish(mut s: TcpStream, rx: mpsc::Receiver<(Vec<u8>, bool)>) -> Vec<u8> {
    tokio::time::timeout(Duration::from_secs(10), s.shutdown())
        .await
        .expect("shutdown timed out")
        .unwrap();
    let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
    assert!(eof, "the peer saw no EOF ({} bytes read)", got.len());
    drop(s);
    got
}

/// Ticks the runtime (5 ms sleeps) until `cond` holds or `limit` passed; whether it held.
async fn wait_until(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    loop {
        if cond() {
            return true;
        }
        if start.elapsed() >= limit {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Polls once (with the task's real waker) and returns what the poll gave.
async fn poll_once<T>(mut f: impl FnMut(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    poll_fn(|cx| Poll::Ready(f(cx))).await
}

/// For `for_`, ticks the runtime and checks that `in_use` stays `want` and no notification
/// comes (the peer does not read).
async fn held_for(for_: Duration, want: usize, base: ZcStats, what: &str) {
    let start = Instant::now();
    while start.elapsed() < for_ {
        let p = pool();
        assert_eq!(
            p.in_use,
            want,
            "{what}: the buffer went back to the pool while the kernel holds it ({p:?}, zc {:?})",
            zc()
        );
        assert_eq!(
            zc().notifs,
            base.notifs,
            "{what}: notification while the peer does not read"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// `write_all` of `buf` to `s`, bounded by 10 s.
async fn write_all(s: &mut TcpStream, buf: &[u8]) {
    tokio::time::timeout(Duration::from_secs(10), s.write_all(buf))
        .await
        .expect("write_all timed out")
        .unwrap();
}

/// 1. A 1_000_003 B file read in `buf_size` chunks with `read_fixed_at`, each chunk lent with
///    `lend_fixed` and written with the stream's `write_all`: every chunk is registered, every
///    write goes out with `SEND_ZC` (at least one send per chunk), the peer gets exactly the file,
///    and once the notifications came every buffer is back in the pool.
#[test]
fn integrity_file_through_lend() {
    run(async {
        const LEN: usize = 1_000_003;
        let data = pattern(LEN, 1);
        let (_t, file) = file_with("integrity", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let base = zc();

        let first = read_fixed(&file, &data, 64 * KIB, 0).await;
        let buf_size = pool().buf_size;
        assert_eq!(buf_size, 64 * KIB, "the default pool: {:?}", pool());
        assert_eq!(first.len(), buf_size);
        let mut chunk = Some(first);
        let mut pos = 0;
        let mut chunks = 0u64;
        while pos < LEN {
            let fb = match chunk.take() {
                Some(fb) => fb,
                None => read_fixed(&file, &data, buf_size, pos).await,
            };
            assert_eq!(fb.len(), buf_size.min(LEN - pos), "chunk at {pos}");
            assert!(fb.len() >= FIXED_ZC_MIN_LEN);
            assert!(
                lender.lend_fixed(&fb),
                "lend_fixed refused the chunk at {pos}"
            );
            let sends = zc().sends;
            write_all(&mut s, &fb).await;
            assert!(
                zc().sends > sends,
                "the chunk at {pos} went plain ({:?})",
                zc()
            );
            pos += fb.len();
            chunks += 1;
        }
        assert_eq!(chunks, LEN.div_ceil(buf_size) as u64);
        let sends = zc().sends - base.sends;
        assert!(sends >= chunks, "{sends} sends for {chunks} chunks");

        let got = finish(s, rx).await;
        assert!(
            got == data,
            "peer data differs ({} bytes, want {LEN})",
            got.len()
        );
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs - base.notifs == sends && in_use() == 0
        })
        .await;
        assert!(
            ok,
            "{sends} sends: zc base {base:?} now {:?}, pool {:?}",
            zc(),
            pool()
        );
    });
}

/// 2. I5: with all `capacity` buffers held, the next read is an ordinary one with the same bytes
///    (`is_fixed` false); once one buffer is dropped, the next read is registered again.
#[test]
fn exhausted_pool_falls_back() {
    run(async {
        let data = pattern(64 * KIB, 2);
        let (_t, file) = file_with("exhausted", &data).await;
        let len = 4 * KIB;
        let mut held = vec![read_fixed(&file, &data, len, 0).await];
        let cap = pool().capacity;
        assert!(cap >= 2, "{:?}", pool());
        for i in 1..cap {
            let pos = (i * len) % data.len();
            held.push(read_fixed(&file, &data, len, pos).await);
        }
        assert_eq!(pool().in_use, cap, "{:?}", pool());

        let plain = read(&file, len, 1000).await;
        assert!(
            !plain.is_fixed(),
            "a read with every buffer held: {plain:?}"
        );
        assert_eq!(plain.buf_index(), None);
        assert!(plain[..] == data[1000..1000 + len], "fallback bytes differ");
        assert_eq!(pool().in_use, cap);

        drop(held.pop());
        assert_eq!(pool().in_use, cap - 1, "a dropped buffer did not go back");
        let again = read_fixed(&file, &data, len, 2000).await;
        assert_eq!(pool().in_use, cap);
        drop(again);
        drop(held);
        drop(plain);
        assert_eq!(pool().in_use, 0, "{:?}", pool());
    });
}

/// 3. I2: a lent chunk whose `write_all` was polled once (its `SEND_ZC` in flight), then the
///    write future, the stream, the lender and every `FixedBytes` dropped: the buffer stays out
///    of the pool while the peer does not read (sampled for 300 ms, no notification); once the
///    peer read the bytes (and EOF), the notification puts it back.
#[test]
fn buffer_held_until_notification_after_drop() {
    run(async {
        let data = pattern(64 * KIB, 3);
        let (_t, file) = file_with("held", &data).await;
        let (mut s, peer) = slow_pair();
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        assert_eq!(fb.len(), data.len());
        let lender = s.zc_lender();
        assert!(lender.lend_fixed(&fb));
        let clone = fb.slice(100..);
        let base = zc();

        {
            let mut fut = Box::pin(s.write_all(&fb));
            let p = poll_once(|cx| fut.as_mut().poll(cx)).await;
            assert!(p.is_pending(), "write_all of a lent chunk: {p:?}");
            assert_eq!(zc().sends, base.sends + 1);
            // Dropped with the send in flight.
        }
        drop(s);
        drop(lender);
        drop(fb);
        drop(clone);
        held_for(Duration::from_millis(300), 1, base, "after the drops").await;

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "no EOF after the drop ({} bytes read)", got.len());
        assert!(!got.is_empty(), "the send in flight sent nothing");
        assert!(got[..] == data[..got.len()], "peer data differs");
        let ok = wait_until(Duration::from_secs(5), || {
            in_use() == 0 && zc().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "after the peer read: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
        assert_eq!(zc().sends, base.sends + 1);
    });
}

/// 4. I2, the registry is no holder: a lent chunk withdrawn with `unlend(fb.bytes())` goes back
///    when its `FixedBytes` is dropped; one lent, never written and not withdrawn goes back as
///    soon as its `FixedBytes` is dropped too, with the stream (and the lender) still alive: the
///    registry keeps only a weak handle (#1497).
#[test]
fn unlend_without_write_returns_the_buffer() {
    run(async {
        let data = pattern(64 * KIB, 4);
        let (_t, file) = file_with("unlend", &data).await;
        let (s, _peer) = pair();
        let lender = s.zc_lender();

        let fb = read_fixed(&file, &data, 32 * KIB, 0).await;
        assert!(lender.lend_fixed(&fb));
        assert_eq!(in_use(), 1);
        assert!(lender.unlend(fb.bytes()), "unlend of an unused lend");
        assert!(!lender.unlend(fb.bytes()), "withdrawn twice");
        drop(fb);
        assert_eq!(in_use(), 0, "the withdrawn lend kept the buffer");

        let fb = read_fixed(&file, &data, 32 * KIB, 1000).await;
        assert!(lender.lend_fixed(&fb));
        assert_eq!(in_use(), 1);
        drop(fb);
        assert_eq!(
            in_use(),
            0,
            "a lent, never written chunk kept its buffer while the stream lives: {:?}",
            pool()
        );
        assert!(lender.is_alive(), "the stream is still alive");
        drop(s);
        assert!(!lender.is_alive());
        assert_eq!(in_use(), 0);
    });
}

/// 5. The h2 DATA-frame case: one 48 KiB chunk lent once and written as three 16 KiB slices out
///    of order ([16K..32K], [0..16K], [32K..48K]): three `SEND_ZC`s, the wire order is the write
///    order, bytes exact. The entry leaves the registry once all three were sent (a fourth write
///    of a slice goes plain), and the buffer goes back only when the caller dropped its
///    `FixedBytes` too (it stays out after every notification came while the caller holds it).
#[test]
fn three_slices_out_of_order() {
    run(async {
        let data = pattern(48 * KIB, 5);
        let (_t, file) = file_with("three", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        assert_eq!(fb.len(), 48 * KIB);
        assert!(s.zc_lender().lend_fixed(&fb));
        let base = zc();

        let k = 16 * KIB;
        let order = [(k, 2 * k), (0, k), (2 * k, 3 * k)];
        let mut want = Vec::new();
        for (i, &(a, b)) in order.iter().enumerate() {
            write_all(&mut s, &fb[a..b]).await;
            want.extend_from_slice(&data[a..b]);
            assert_eq!(
                zc().sends,
                base.sends + i as u64 + 1,
                "slice {a}..{b} (write {i}) did not go out with one SEND_ZC"
            );
            assert_eq!(in_use(), 1);
        }
        // Every byte of the entry was sent zero-copy: it left the registry.
        write_all(&mut s, &fb[0..k]).await;
        want.extend_from_slice(&data[0..k]);
        assert_eq!(
            zc().sends,
            base.sends + 3,
            "the entry is still lent after all its bytes were sent"
        );

        let got = finish(s, rx).await;
        assert!(got == want, "peer data differs ({} bytes)", got.len());
        let ok = wait_until(Duration::from_secs(5), || zc().notifs == base.notifs + 3).await;
        assert!(ok, "notifications: base {base:?} now {:?}", zc());
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            in_use(),
            1,
            "the buffer went back while the caller holds it"
        );
        drop(fb);
        let ok = wait_until(Duration::from_secs(5), || in_use() == 0).await;
        assert!(ok, "the buffer is not back: {:?}", pool());
    });
}

/// 6. I3: a sub-slice [1000..40_000) of a chunk is lent; writes of [0..20_000) (starts before
///    the lent range) and [30_000..48K) (ends after it) go through `writev` (no `SEND_ZC`); a
///    write fully inside it, [2000..30_000), goes out with `SEND_ZC`. Bytes exact, in order.
#[test]
fn partial_overlap_goes_plain() {
    run(async {
        let data = pattern(48 * KIB, 6);
        let (_t, file) = file_with("overlap", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        let lent = fb.slice(1000..40_000);
        assert!(s.zc_lender().lend_fixed(&lent));
        let base = zc();

        let mut want = Vec::new();
        for (a, b) in [(0, 20_000), (30_000, 48 * KIB)] {
            write_all(&mut s, &fb[a..b]).await;
            want.extend_from_slice(&data[a..b]);
            assert_eq!(
                zc().sends,
                base.sends,
                "[{a}..{b}) only partly overlaps the lent range and went zero-copy"
            );
        }
        write_all(&mut s, &fb[2000..30_000]).await;
        want.extend_from_slice(&data[2000..30_000]);
        assert_eq!(
            zc().sends,
            base.sends + 1,
            "a slice inside the lent range went plain"
        );

        let got = finish(s, rx).await;
        assert!(got == want, "peer data differs ({} bytes)", got.len());
        drop(lent);
        drop(fb);
        let ok = wait_until(Duration::from_secs(5), || {
            in_use() == 0 && zc().notifs == base.notifs + 1
        })
        .await;
        assert!(ok, "pool {:?}, zc base {base:?} now {:?}", pool(), zc());
    });
}

/// 7. I2 between slices: slice 1 of a lent chunk is written (its `SEND_ZC` done, the
///    notification pending: the peer does not read), then the stream and the `FixedBytes` are
///    dropped before slice 2: the buffer stays out of the pool (the send holds it) until the peer
///    read slice 1 and the notification came.
#[test]
fn drop_between_slices() {
    run(async {
        let data = pattern(64 * KIB, 7);
        let (_t, file) = file_with("between", &data).await;
        let (mut s, peer) = slow_pair();
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        assert!(s.zc_lender().lend_fixed(&fb));
        let base = zc();

        let half = 32 * KIB;
        write_all(&mut s, &fb[..half]).await;
        assert_eq!(zc().sends, base.sends + 1, "slice 1 did not go zero-copy");
        drop(s);
        drop(fb);
        held_for(Duration::from_millis(300), 1, base, "after slice 1").await;

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "no EOF after the drop ({} bytes read)", got.len());
        assert!(
            got[..] == data[..half],
            "peer data differs ({} bytes)",
            got.len()
        );
        let ok = wait_until(Duration::from_secs(5), || {
            in_use() == 0 && zc().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "after the peer read: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
    });
}

/// 8. Invariant 3: the read is submitted when `read_fixed_at` is called (its buffer is out of
///    the pool at once) and a dropped future does not cancel it; the buffer goes back when the
///    read ends: for a future never polled and for one polled once.
#[test]
fn dropped_read_future_returns_the_buffer() {
    run(async {
        let data = pattern(64 * KIB, 8);
        let (_t, file) = file_with("dropread", &data).await;
        // Makes the pool.
        drop(read_fixed(&file, &data, 4 * KIB, 0).await);
        assert_eq!(in_use(), 0);

        let fut = read_fixed_at(&file, 16 * KIB, 0);
        assert_send(&fut);
        assert_eq!(in_use(), 1, "the read took no buffer when called");
        drop(fut);
        let ok = wait_until(Duration::from_secs(5), || in_use() == 0).await;
        assert!(ok, "a never polled read kept its buffer: {:?}", pool());

        let mut fut = Box::pin(read_fixed_at(&file, 16 * KIB, 4096));
        assert_eq!(in_use(), 1);
        let p = poll_once(|cx| fut.as_mut().poll(cx)).await;
        drop(p);
        drop(fut);
        let ok = wait_until(Duration::from_secs(5), || in_use() == 0).await;
        assert!(ok, "a read polled once kept its buffer: {:?}", pool());

        // The pool still works.
        let fb = read_fixed(&file, &data, 16 * KIB, 100).await;
        assert_eq!(fb.len(), 16 * KIB);
    });
}

/// 9. Invariant 1: a `FixedBytes` (and a `Bytes` of another chunk) whose last clone is dropped on
///    another thread: the bytes read there are right, and `stats()` on the runtime thread (which
///    drains the mailbox) shows the buffers back in the pool.
#[test]
fn fixed_bytes_dropped_on_another_thread() {
    run(async {
        let data = pattern(64 * KIB, 9);
        let (_t, file) = file_with("foreign", &data).await;
        let a = read_fixed(&file, &data, 32 * KIB, 0).await;
        let b = read_fixed(&file, &data, 16 * KIB, 40_000).await;
        assert_eq!(in_use(), 2);
        let a2 = a.slice(10..);
        drop(a);
        let b = b.into_bytes();
        let (want_a, want_b) = (data[10..32 * KIB].to_vec(), data[40_000..56_384].to_vec());
        std::thread::spawn(move || {
            assert!(a2[..] == want_a[..], "bytes differ off the home thread");
            assert!(b[..] == want_b[..], "bytes differ off the home thread");
            drop(a2);
            drop(b);
        })
        .join()
        .unwrap();
        // Each `stats()` drains the mailbox; the count is checked over a few calls (see 9a for
        // the first call alone).
        let ok = wait_until(Duration::from_secs(1), || in_use() == 0).await;
        assert!(ok, "stats did not take back the strays: {:?}", pool());
    });
}

/// 9a. `stats()` takes back the strays first (its docs): its first call after a foreign drop
///     already counts the buffer as back in the pool.
#[test]
fn stats_counts_strays_as_back_at_once() {
    run(async {
        let data = pattern(64 * KIB, 12);
        let (_t, file) = file_with("strays", &data).await;
        let fb = read_fixed(&file, &data, 32 * KIB, 0).await;
        assert_eq!(in_use(), 1);
        std::thread::spawn(move || drop(fb)).join().unwrap();
        let first = in_use();
        let second = in_use();
        assert_eq!(
            (first, second),
            (0, 0),
            "in_use of the first and the second stats() after a foreign drop"
        );
    });
}

/// 10. Reads at and past the end give an empty `FixedBytes` (and take no buffer); a read across
///     the end is short and exact; a zero-length read is empty; a read longer than a buffer is an
///     ordinary one with the same bytes (I5).
#[test]
fn eof_and_short_reads() {
    run(async {
        let data = pattern(10_000, 10);
        let (_t, file) = file_with("eof", &data).await;
        let fb = read_fixed(&file, &data, 4096, 0).await;
        assert_eq!(fb.len(), 4096);
        drop(fb);

        for pos in [10_000u64, 20_000] {
            let fb = read(&file, 4096, pos).await;
            assert!(fb.is_empty(), "read at {pos}: {fb:?}");
            assert_eq!(in_use(), 0, "an empty read kept its buffer");
        }
        let fb = read(&file, 4096, 8000).await;
        assert_eq!(fb.len(), 2000, "a read across the end");
        assert!(fb[..] == data[8000..], "short read bytes differ");
        drop(fb);
        let fb = read(&file, 0, 0).await;
        assert!(fb.is_empty());

        let big = pattern(200 * KIB, 11);
        let (_t2, file2) = file_with("eof-big", &big).await;
        let len = pool().buf_size + 1;
        let fb = read(&file2, len, 7).await;
        assert!(!fb.is_fixed(), "a read longer than a buffer: {fb:?}");
        assert_eq!(fb.len(), len);
        assert!(fb[..] == big[7..7 + len], "long read bytes differ");
        drop(fb);
        assert_eq!(in_use(), 0, "{:?}", pool());
    });
}

/// 11. #1497, an HTTP/2 stream reset mid-chunk: a lent 64 KiB chunk of which only the first
///     16 KiB were written (one `SEND_ZC`), then its `FixedBytes` dropped (h2 drops the rest of
///     the DATA), the stream alive and idle: with a reading peer the buffer goes back to the pool
///     once the notification came, while the stream still lives. The peer gets exactly 16 KiB.
#[test]
fn reset_mid_chunk_returns_the_buffer() {
    run(async {
        let data = pattern(64 * KIB, 13);
        let (_t, file) = file_with("reset", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        assert_eq!(fb.len(), 64 * KIB);
        let lender = s.zc_lender();
        assert!(lender.lend_fixed(&fb));
        let base = zc();

        let part = 16 * KIB;
        write_all(&mut s, &fb[..part]).await;
        assert_eq!(zc().sends, base.sends + 1, "the first 16 KiB went plain");
        drop(fb);
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs == base.notifs + 1 && in_use() == 0
        })
        .await;
        assert!(
            ok,
            "reset mid-chunk, stream alive: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
        assert!(lender.is_alive(), "the stream is still alive");

        let got = finish(s, rx).await;
        assert!(
            got[..] == data[..part],
            "peer data differs ({} bytes)",
            got.len()
        );
        assert_eq!(zc().sends, base.sends + 1);
    });
}

/// 12. #1497 with a slow peer: as 11, but the peer does not read yet. After the reset (the
///     `FixedBytes` dropped) the buffer stays out of the pool while the notification of the
///     16 KiB send is pending (sampled for 300 ms); once the peer reads, the notification puts it
///     back with the stream still alive and idle. The peer gets exactly 16 KiB.
#[test]
fn reset_mid_chunk_slow_peer_held_until_notification() {
    run(async {
        let data = pattern(64 * KIB, 14);
        let (_t, file) = file_with("reset-slow", &data).await;
        let (mut s, peer) = slow_pair();
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        let lender = s.zc_lender();
        assert!(lender.lend_fixed(&fb));
        let base = zc();

        let part = 16 * KIB;
        write_all(&mut s, &fb[..part]).await;
        assert_eq!(zc().sends, base.sends + 1, "the first 16 KiB went plain");
        drop(fb);
        held_for(
            Duration::from_millis(300),
            1,
            base,
            "reset mid-chunk, send pending",
        )
        .await;

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs == base.notifs + 1 && in_use() == 0
        })
        .await;
        assert!(
            ok,
            "after the peer read, stream alive: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
        assert!(lender.is_alive(), "the stream is still alive");

        let got = finish(s, rx).await;
        assert!(
            got[..] == data[..part],
            "peer data differs ({} bytes)",
            got.len()
        );
    });
}

/// 13. #1497, a 1-byte tail copied: a 65,536-byte chunk (a whole pool buffer) lent and written as
///     DATA-frame slices against the default 65,535-byte h2 window: [0..65_535) in slices of
///     16,384 bytes (the last 16,383), each a `SEND_ZC`; the last byte goes out as a copy (an
///     iovec outside the lent buffer, as h2-zc copies a tail shorter than 256 B). The chunk is
///     then dropped with the stream alive: the buffer goes back once the notifications came,
///     although its entry never saw its last byte. Bytes exact.
#[test]
fn copied_tail_returns_the_buffer() {
    run(async {
        const LEN: usize = 65_536;
        let data = pattern(LEN, 15);
        let (_t, file) = file_with("tail", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let fb = read_fixed(&file, &data, LEN, 0).await;
        assert_eq!(fb.len(), LEN);
        let lender = s.zc_lender();
        assert!(lender.lend_fixed(&fb));
        let base = zc();

        let frame = 16 * KIB;
        let window = LEN - 1;
        let mut a = 0;
        let mut frames = 0u64;
        while a < window {
            let b = (a + frame).min(window);
            write_all(&mut s, &fb[a..b]).await;
            frames += 1;
            assert_eq!(
                zc().sends,
                base.sends + frames,
                "the slice [{a}..{b}) did not go out with one SEND_ZC"
            );
            a = b;
        }
        assert_eq!(frames, 4);
        let tail = [fb[window]];
        write_all(&mut s, &tail).await;
        assert_eq!(
            zc().sends,
            base.sends + frames,
            "the copied tail went zero-copy"
        );
        drop(fb);
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs == base.notifs + frames && in_use() == 0
        })
        .await;
        assert!(
            ok,
            "tail copied, stream alive: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
        assert!(lender.is_alive(), "the stream is still alive");

        let got = finish(s, rx).await;
        assert!(
            got == data,
            "peer data differs ({} bytes, want {LEN})",
            got.len()
        );
    });
}

/// 14. #1497, the pool does not run dry: on 4 live streams (reading peers), 8 rounds per stream
///     of a 64 KiB chunk read, lent, its first 16 KiB written and the chunk dropped (a reset):
///     32 chunks, the whole default pool, none evicted from its stream's registry (8 per
///     stream). With all 4 streams alive and idle every buffer goes back once the notifications
///     came, and the next read is registered again. Bytes exact on every stream.
#[test]
fn resets_on_live_streams_do_not_drain_the_pool() {
    run(async {
        const STREAMS: usize = 4;
        const ROUNDS: usize = 8;
        let data = pattern(64 * KIB, 16);
        let (_t, file) = file_with("drain", &data).await;
        let mut streams = Vec::new();
        for _ in 0..STREAMS {
            let (s, peer) = pair();
            let rx = read_to_eof_on_thread(peer, Duration::ZERO);
            let lender = s.zc_lender();
            streams.push((s, rx, lender));
        }
        let base = zc();
        let part = 16 * KIB;

        let mut sends = 0u64;
        for round in 0..ROUNDS {
            for (i, (s, _, lender)) in streams.iter_mut().enumerate() {
                let fb = read_fixed(&file, &data, data.len(), 0).await;
                assert!(lender.lend_fixed(&fb), "stream {i}, round {round}");
                write_all(s, &fb[..part]).await;
                sends += 1;
                assert_eq!(
                    zc().sends,
                    base.sends + sends,
                    "stream {i}, round {round}: the first 16 KiB went plain"
                );
                drop(fb);
            }
        }
        assert_eq!(sends, (STREAMS * ROUNDS) as u64);
        let cap = pool().capacity;
        assert_eq!(cap, STREAMS * ROUNDS, "the default pool: {:?}", pool());

        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs == base.notifs + sends && in_use() == 0
        })
        .await;
        let next = read(&file, 4 * KIB, 0).await;
        assert!(
            next.is_fixed(),
            "after {sends} resets on live streams the pool ran dry: {next:?}, pool {:?}",
            pool()
        );
        assert!(
            ok,
            "streams alive and idle: pool {:?}, zc base {base:?} now {:?}",
            pool(),
            zc()
        );
        drop(next);
        for (i, (s, rx, lender)) in streams.into_iter().enumerate() {
            assert!(lender.is_alive(), "stream {i} is still alive");
            let got = finish(s, rx).await;
            assert_eq!(got.len(), ROUNDS * part, "stream {i}");
            for (r, c) in got.chunks(part).enumerate() {
                assert!(
                    c == &data[..part],
                    "stream {i}, round {r}: peer data differs"
                );
            }
        }
    });
}

/// 15. #1497, short runs count: a lent 4096-byte chunk; [96..4096) goes out with one `SEND_ZC`,
///     then [0..96) (shorter than `FIXED_ZC_MIN_LEN`, not at the end) through `writev` from the
///     lent memory, which counts against the entry: all its bytes were sent, so it left the
///     registry and a further write of [0..1024) of it goes plain. Bytes exact, in order.
#[test]
fn short_writev_runs_count_against_the_entry() {
    run(async {
        let data = pattern(4096, 17);
        let (_t, file) = file_with("short", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let fb = read_fixed(&file, &data, data.len(), 0).await;
        assert_eq!(fb.len(), 4096);
        assert!(s.zc_lender().lend_fixed(&fb));
        let base = zc();

        let short = 96;
        assert!(short < FIXED_ZC_MIN_LEN);
        let mut want = Vec::new();
        write_all(&mut s, &fb[short..]).await;
        want.extend_from_slice(&data[short..]);
        assert_eq!(zc().sends, base.sends + 1, "[{short}..4096) went plain");
        write_all(&mut s, &fb[..short]).await;
        want.extend_from_slice(&data[..short]);
        assert_eq!(zc().sends, base.sends + 1, "a short run went zero-copy");

        write_all(&mut s, &fb[..1024]).await;
        want.extend_from_slice(&data[..1024]);
        assert_eq!(
            zc().sends,
            base.sends + 1,
            "the entry is still lent after all its bytes were sent (the short run not counted)"
        );

        let got = finish(s, rx).await;
        assert!(got == want, "peer data differs ({} bytes)", got.len());
        drop(fb);
        let ok = wait_until(Duration::from_secs(5), || {
            in_use() == 0 && zc().notifs == base.notifs + 1
        })
        .await;
        assert!(ok, "pool {:?}, zc base {base:?} now {:?}", pool(), zc());
    });
}

/// 16. #1497 (review): a `write_all` of a lent chunk is dropped with its `SEND_ZC` recorded in
///     flight, the chunk is dropped and its buffer goes back to the pool (the notification
///     came; the registry holds no clone). The next read gets that buffer, so its chunk lies at
///     the same address. Lent and written, it is other bytes than the recorded send's: the write
///     fails instead of reporting the earlier send's count for it, nothing is resubmitted, and
///     the peer gets only bytes of the first chunk.
#[test]
fn reused_buffer_is_not_the_retried_write() {
    run(async {
        let data = pattern(64 * KIB, 18);
        let (_t, file) = file_with("reuse", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let half = 32 * KIB;
        let a = read_fixed(&file, &data, half, 0).await;
        let a_ptr = a.as_ptr() as usize;
        assert!(lender.lend_fixed(&a));
        let base = zc();

        {
            let mut fut = Box::pin(s.write_all(&a));
            let p = poll_once(|cx| fut.as_mut().poll(cx)).await;
            assert!(p.is_pending(), "write_all of a lent chunk: {p:?}");
            assert_eq!(zc().sends, base.sends + 1);
            // Dropped with the send recorded in the stream.
        }
        drop(a);
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs == base.notifs + 1 && in_use() == 0
        })
        .await;
        assert!(ok, "pool {:?}, zc base {base:?} now {:?}", pool(), zc());

        let b = read_fixed(&file, &data, half, half).await;
        assert_eq!(
            b.as_ptr() as usize,
            a_ptr,
            "precondition: the pool hands out the buffer given back last"
        );
        assert!(lender.lend_fixed(&b));
        let r = tokio::time::timeout(Duration::from_secs(10), s.write_all(&b))
            .await
            .expect("write_all timed out");
        assert!(
            r.is_err(),
            "the new chunk at the reused address was taken for the earlier send: {r:?}"
        );
        assert_eq!(zc().sends, base.sends + 1, "a send was resubmitted");
        // The earlier send's count was not charged to the new chunk's entry: it is still lent
        // and unused.
        assert!(
            lender.unlend(b.bytes()),
            "the new chunk's entry was charged with the earlier send"
        );
        drop(b);

        let got = finish(s, rx).await;
        assert!(
            !got.is_empty() && got.len() <= half && got[..] == data[..got.len()],
            "peer data is not a prefix of the first chunk ({} bytes)",
            got.len()
        );
    });
}

/// 17. STIER-ZC-FIXED-BOUND, more live fixed lends than `MAX_LENT` (8): h2 with many streams on
///     one connection lends a chunk per stream before it writes any of them. 12 chunks of a file
///     (64 KiB each, each in its own registered buffer) are all lent with `lend_fixed` while
///     every `FixedBytes` stays alive, then written in lend order (oldest first). A registry that
///     evicts its oldest entry once it holds `MAX_LENT` (also for live registered-buffer lends)
///     would send the first 4 chunks through `writev`; bounded by the pool instead, every chunk
///     goes out with `SEND_ZC` (`sends` grows per chunk), the peer gets exactly the bytes in
///     order, and once the chunks are dropped every notification came and every buffer is back.
#[test]
fn more_live_fixed_lends_than_max_lent_all_go_zero_copy() {
    run(async {
        const N: usize = 12;
        let chunk = 64 * KIB;
        let data = pattern(N * chunk, 19);
        let (_t, file) = file_with("many-lends", &data).await;
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();

        let mut held = vec![read_fixed(&file, &data, chunk, 0).await];
        assert!(pool().capacity >= N, "the pool is too small: {:?}", pool());
        assert_eq!(pool().buf_size, chunk, "the default pool: {:?}", pool());
        for i in 1..N {
            held.push(read_fixed(&file, &data, chunk, i * chunk).await);
        }
        assert_eq!(in_use(), N, "each chunk in its own buffer: {:?}", pool());
        for (i, fb) in held.iter().enumerate() {
            assert_eq!(fb.len(), chunk);
            assert!(lender.lend_fixed(fb), "lend_fixed refused chunk {i}");
        }
        let base = zc();

        for (i, fb) in held.iter().enumerate() {
            let sends = zc().sends;
            write_all(&mut s, fb).await;
            assert!(
                zc().sends > sends,
                "chunk {i} of {N} ({} newer live lends) went plain: zc {:?}",
                N - 1 - i,
                zc()
            );
        }
        let sends = zc().sends - base.sends;
        assert!(sends >= N as u64, "{sends} sends for {N} chunks");

        let got = finish(s, rx).await;
        assert!(
            got == data,
            "peer data differs ({} bytes, want {})",
            got.len(),
            data.len()
        );
        drop(held);
        let ok = wait_until(Duration::from_secs(5), || {
            zc().notifs - base.notifs == sends && in_use() == 0
        })
        .await;
        assert!(
            ok,
            "{sends} sends: zc base {base:?} now {:?}, pool {:?}",
            zc(),
            pool()
        );
    });
}
