//! `tokio::gk::zc` (Z1): zero-copy sends on a tokio `TcpStream`, through
//! `TcpStreamZcExt::write_bytes_zc` and through the lend side channel (`ZcLender` + the stream's
//! own `AsyncWrite`), checked against the invariants in the module docs of `gk/zc.rs`:
//!
//! - owned only: only a slice inside a lent buffer goes out with `SEND_ZC` (the counters of the
//!   thread's ring, `zc_stats`, are the proof); a header before it goes first through `writev`;
//! - buffer lifetime: the lent memory lives until the notification CQE, also after the stream
//!   and every caller clone are gone;
//! - the `AsyncWrite` contract: `Pending` while the send runs, the result reported once to the
//!   retried write (never resubmitted), an error for other bytes, `poll_flush`/`poll_shutdown`
//!   wait for the result (no FIN before the bytes), a dropped write future is completed by the
//!   next write;
//! - a bounded registry whose entries go once sent (or when withdrawn with `unlend` before any
//!   write used them), and lenders that outlive their stream.
//!
//! The peer is a blocking std socket on a thread; the stream and the counter checks run on one
//! current-thread runtime (the counters are the current thread's ring's). Every wait is bounded.
#![warn(rust_2018_idioms)]
#![cfg(all(
    target_os = "linux",
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "rt",
    feature = "time",
    feature = "gk-metrics"
))]

use std::future::{poll_fn, Future};
use std::io::{self, IoSlice, Read};
use std::net::{SocketAddr, TcpStream as StdTcpStream};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use socket2::{Domain, Socket, Type};
use tokio::gk::zc::{zc_stats, TcpStreamZcExt, ZcLender, ZcStats, MAX_LENT, ZC_MIN_LEN};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

const KIB: usize = 1024;
const MIB: usize = 1024 * 1024;

// The traits the shim's users rely on (hyper, tungstenite: `Send` streams and writers).
const _: fn() = || {
    fn send_sync_clone<T: Send + Sync + Clone>() {}
    fn send_sync_unpin<T: Send + Sync + Unpin>() {}
    send_sync_clone::<ZcLender>();
    send_sync_unpin::<TcpStream>();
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

fn stats() -> ZcStats {
    zc_stats().expect("zc_stats inside the runtime")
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

/// The owner of a `Bytes`'s memory: sets `dropped` when the memory is freed. The bytes start at
/// a page boundary (`off`).
struct Owner {
    data: Vec<u8>,
    off: usize,
    len: usize,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.data[self.off..self.off + self.len]
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A `Bytes` of `data`, page-aligned, and the flag its owner sets when dropped.
///
/// Page-aligned because of the slow peer (`std_pair`, 4 KiB receive buffer): with zero-copy
/// pages at an offset past 0x800, every 2 KiB segment spans two pages, its truesize no longer
/// fits that window, and the kernel sends it only on persist-timer probes, about 10 KB/s: the
/// notification of a 1 MiB send then takes minutes (#1464; it depended on where earlier tests
/// left the allocator, so the tests passed alone and failed in one process).
fn tracked(data: Vec<u8>) -> (Bytes, Arc<AtomicBool>) {
    const PAGE: usize = 4096;
    let dropped = Arc::new(AtomicBool::new(false));
    let len = data.len();
    let mut buf = vec![0; len + PAGE];
    let off = buf.as_ptr().align_offset(PAGE);
    buf[off..off + len].copy_from_slice(&data);
    let bytes = Bytes::from_owner(Owner {
        data: buf,
        off,
        len,
        dropped: dropped.clone(),
    });
    assert_eq!(bytes.as_ptr() as usize % PAGE, 0);
    (bytes, dropped)
}

/// A connected loopback pair: the sender (non-blocking, for `TcpStream::from_std`) with
/// `SO_SNDBUF = sndbuf` if given, and the peer (blocking, 10 s read timeout). `slow_peer` gives
/// the listener a 4 KiB `SO_RCVBUF` before `listen`, so the window stays tiny from the handshake
/// on and bytes the peer does not read stay in the sender's write queue (pinning zc pages).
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

/// `poll_write_vectored` of `bufs` on `s` until it is ready (bounded).
async fn write_vectored_ready(s: &mut TcpStream, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
    tokio::time::timeout(
        Duration::from_secs(10),
        poll_fn(|cx| Pin::new(&mut *s).poll_write_vectored(cx, bufs)),
    )
    .await
    .expect("poll_write_vectored did not complete")
}

/// A `write_all` over `write_vectored` (how hyper/tungstenite write a frame): the parts are
/// advanced in place, exhausted ones stay as empty slices in front. Returns the count of every
/// `write_vectored` call.
async fn write_all_vectored(s: &mut TcpStream, parts: &[&[u8]]) -> io::Result<Vec<usize>> {
    let mut parts = parts.to_vec();
    let mut counts = Vec::new();
    while parts.iter().any(|p| !p.is_empty()) {
        let slices: Vec<IoSlice<'_>> = parts.iter().map(|p| IoSlice::new(p)).collect();
        let mut n = s.write_vectored(&slices).await?;
        if n == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        counts.push(n);
        for p in parts.iter_mut() {
            let k = n.min(p.len());
            *p = &p[k..];
            n -= k;
        }
    }
    Ok(counts)
}

/// 1. `write_bytes_zc` of 64 KiB: one `SEND_ZC`, the peer gets the bytes, then one notification.
///    The future is `Send` (static: `ZcLender` is `Send + Sync + Clone`, `TcpStream` still
///    `Send + Sync + Unpin`, see the `const _` above).
#[test]
fn write_bytes_zc_sends_and_notifies() {
    run(async {
        let (s, peer) = pair();
        let data = pattern(64 * KIB, 1);
        let base = stats();
        let fut = s.write_bytes_zc(Bytes::from(data.clone()));
        assert_send(&fut);
        let n = fut.await.unwrap();
        assert_eq!(n, data.len(), "64 KiB fits the loopback send buffer");
        assert_eq!(stats().sends, base.sends + 1, "{:?}", stats());

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let got = finish(s, rx).await;
        assert!(got == data, "peer data differs ({} bytes)", got.len());
        let ok = wait_until(Duration::from_secs(5), || stats().notifs == base.notifs + 1).await;
        assert!(ok, "no notification: base {base:?} now {:?}", stats());
        assert_eq!(stats().sends, base.sends + 1);
    });
}

/// 2. A lent 64 KiB payload behind a separate small header in one `write_vectored` loop: the
///    first call writes exactly the header (plain path), the payload goes out with exactly one
///    `SEND_ZC`, and the peer receives header || payload.
#[test]
fn lent_payload_after_header() {
    run(async {
        for hlen in [2usize, 6, 14] {
            let (mut s, peer) = pair();
            let rx = read_to_eof_on_thread(peer, Duration::ZERO);
            let header = pattern(hlen, 100 + hlen as u32);
            let payload = Bytes::from(pattern(64 * KIB, 2));
            assert!(s.zc_lender().lend(&payload));
            let base = stats();

            let counts = write_all_vectored(&mut s, &[&header, &payload])
                .await
                .unwrap();
            assert_eq!(
                counts[0], hlen,
                "the first write must be the header alone (plain path before the lent slice): {counts:?}"
            );
            assert_eq!(stats().sends, base.sends + 1, "counts {counts:?}");

            let got = finish(s, rx).await;
            let mut want = header.clone();
            want.extend_from_slice(&payload);
            assert!(
                got == want,
                "hlen {hlen}: peer data differs ({} bytes)",
                got.len()
            );
        }
    });
}

/// 3. The plain path: (a) a payload never lent (no lender, then a lender holding another
///    buffer), (b) a lent attempt for less than 16 KiB (refused), (c) a copy of a lent buffer
///    (same bytes, other memory): no `SEND_ZC`, the peer gets everything in order.
#[test]
fn plain_path_without_a_lent_range() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let base = stats();
        let mut want = Vec::new();

        // (a) not lent, no lender
        let a = pattern(64 * KIB, 3);
        s.write_all(&a).await.unwrap();
        want.extend_from_slice(&a);
        // (a') not lent, while the lender holds another buffer
        let other = Bytes::from(pattern(64 * KIB, 4));
        let lender = s.zc_lender();
        assert!(lender.lend(&other));
        s.write_all(&a).await.unwrap();
        want.extend_from_slice(&a);
        assert_eq!(stats().sends, base.sends, "(a) went zero-copy");

        // (b) below ZC_MIN_LEN: not lent
        let small = Bytes::from(pattern(ZC_MIN_LEN - 1, 5));
        assert!(!lender.lend(&small));
        s.write_all(&small).await.unwrap();
        want.extend_from_slice(&small);
        assert_eq!(stats().sends, base.sends, "(b) went zero-copy");

        // (c) a copy of a lent buffer
        let lent = Bytes::from(pattern(64 * KIB, 6));
        assert!(lender.lend(&lent));
        let copy = lent.to_vec();
        s.write_all(&copy).await.unwrap();
        want.extend_from_slice(&copy);
        assert_eq!(stats().sends, base.sends, "(c) a copy went zero-copy");

        let got = finish(s, rx).await;
        assert!(got == want, "peer data differs ({} bytes)", got.len());
        assert_eq!(stats().sends, base.sends);
    });
}

/// 4. The in-flight contract by hand: the first poll of a lent slice submits (`sends + 1`) and is
///    `Pending`; polls with the same slices until `Ready(Ok(n))` never resubmit. A second lent
///    send that is `Pending`, polled with other bytes, ends in `Err` once it completed, without
///    another submission; its bytes did go out (after the first send's).
#[test]
fn in_flight_reported_once_and_other_bytes_error() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let a = Bytes::from(pattern(64 * KIB, 7));
        assert!(lender.lend(&a));
        let base = stats();

        let bufs = [IoSlice::new(&a)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "first poll of a zc send: {p:?}");
        assert_eq!(stats().sends, base.sends + 1);
        let n = write_vectored_ready(&mut s, &bufs).await.unwrap();
        assert!(n > 0 && n <= a.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1, "the send was resubmitted");

        let b = Bytes::from(pattern(64 * KIB, 8));
        assert!(lender.lend(&b));
        let b_bufs = [IoSlice::new(&b)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &b_bufs)).await;
        assert!(p.is_pending(), "first poll of the second zc send: {p:?}");
        assert_eq!(stats().sends, base.sends + 2);
        let c = b.to_vec();
        let r = write_vectored_ready(&mut s, &[IoSlice::new(&c)]).await;
        assert!(r.is_err(), "other bytes after Pending must fail: {r:?}");
        assert_eq!(
            stats().sends,
            base.sends + 2,
            "resubmitted or zc for the copy"
        );

        let got = finish(s, rx).await;
        assert!(got.len() > n, "the second send's bytes did not go out");
        assert!(got[..n] == a[..n], "first send's bytes differ");
        assert!(
            got[n..] == b[..got.len() - n],
            "the bytes after the first send are not a prefix of the second"
        );
    });
}

/// 5. A `write_all` future dropped while its zc send is in flight: a retrying writer offers the
///    same bytes again and gets the in-flight send's count (no resubmission), then writes the
///    rest; the peer receives the payload exactly once, in order.
#[test]
fn dropped_write_future_is_completed_by_the_retry() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let payload = Bytes::from(pattern(64 * KIB, 9));
        assert!(s.zc_lender().lend(&payload));
        let base = stats();

        {
            let mut fut = Box::pin(s.write_all(&payload));
            let p = poll_once(|cx| fut.as_mut().poll(cx)).await;
            assert!(p.is_pending(), "write_all of a lent buffer: {p:?}");
            assert_eq!(stats().sends, base.sends + 1);
            // dropped with the send in flight
        }

        let n = write_vectored_ready(&mut s, &[IoSlice::new(&payload)])
            .await
            .unwrap();
        assert!(n > 0 && n <= payload.len(), "n = {n}");
        assert_eq!(
            stats().sends,
            base.sends + 1,
            "the retry resubmitted the send instead of reporting it"
        );
        let before_rest = stats().sends;
        s.write_all(&payload[n..]).await.unwrap();
        // The rest (if any) may go zero-copy itself, one send per write at most.
        assert!(stats().sends - before_rest <= (payload.len() - n).div_ceil(ZC_MIN_LEN) as u64);

        let got = finish(s, rx).await;
        assert!(
            got[..] == payload[..],
            "peer data differs: {} bytes, want {}",
            got.len(),
            payload.len()
        );
    });
}

/// 6a. `shutdown` with a zc send in flight waits for its result before the FIN; the next write of
///     the same bytes reports `n` at once; the peer reads exactly those `n` bytes, then EOF.
#[test]
fn shutdown_waits_for_the_send() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let a = Bytes::from(pattern(256 * KIB, 10));
        assert!(s.zc_lender().lend(&a));
        let base = stats();

        let bufs = [IoSlice::new(&a)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "{p:?}");
        tokio::time::timeout(Duration::from_secs(10), s.shutdown())
            .await
            .expect("shutdown timed out")
            .unwrap();
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        let n = match p {
            Poll::Ready(Ok(n)) => n,
            other => panic!("after shutdown the result must be ready: {other:?}"),
        };
        assert!(n > 0 && n <= a.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1);

        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "no EOF after shutdown");
        assert_eq!(got.len(), n, "the peer must get exactly the reported bytes");
        assert!(got[..] == a[..n], "peer data differs");
    });
}

/// 6b. `flush` with a zc send in flight waits for its result and keeps it: the next write of the
///     same bytes is `Ready(Ok(n))` at its first poll; the rest follows, nothing lost.
#[test]
fn flush_waits_and_keeps_the_result() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let a = Bytes::from(pattern(256 * KIB, 11));
        assert!(s.zc_lender().lend(&a));
        let base = stats();

        let bufs = [IoSlice::new(&a)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "{p:?}");
        tokio::time::timeout(Duration::from_secs(10), s.flush())
            .await
            .expect("flush timed out")
            .unwrap();
        assert_eq!(stats().sends, base.sends + 1);
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        let n = match p {
            Poll::Ready(Ok(n)) => n,
            other => panic!("after flush the kept result must be ready: {other:?}"),
        };
        assert!(n > 0 && n <= a.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1, "resubmitted after flush");
        s.write_all(&a[n..]).await.unwrap();

        let got = finish(s, rx).await;
        assert!(got[..] == a[..], "peer data differs ({} bytes)", got.len());
    });
}

/// 7. Buffer lifetime: a lent buffer sent through `poll_write` to a peer that does not read stays
///    alive after the caller dropped its `Bytes` and the stream itself (no notification while the
///    bytes are queued); once the peer read, the notification comes and the owner is dropped.
#[test]
fn lent_buffer_lives_until_notification() {
    run(async {
        let (client, peer) = std_pair(Some(8 * MIB), true);
        let mut s = TcpStream::from_std(client).unwrap();
        let data = pattern(MIB, 12);
        let (bytes, dropped) = tracked(data.clone());
        assert!(s.zc_lender().lend(&bytes));
        let base = stats();

        let n = tokio::time::timeout(Duration::from_secs(10), s.write(&bytes))
            .await
            .expect("write timed out")
            .unwrap();
        assert!(n > 0 && n <= data.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1);

        drop(bytes);
        drop(s);
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(100) {
            assert!(
                !dropped.load(Ordering::SeqCst),
                "owner dropped while the kernel holds its pages (n = {n})"
            );
            assert_eq!(
                stats().notifs,
                base.notifs,
                "notification while the peer does not read"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let ok = wait_until(Duration::from_secs(5), || {
            dropped.load(Ordering::SeqCst) && stats().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "after the peer read: dropped={} base {base:?} now {:?}",
            dropped.load(Ordering::SeqCst),
            stats()
        );
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "the socket was not closed after the op ended");
        assert_eq!(got.len(), n);
        assert!(got[..] == data[..n], "peer data differs");
    });
}

/// 8. Partial sends: [header, 4 MiB lent] with a 64 KiB send buffer and a reading peer takes
///    several `SEND_ZC`s and arrives intact; afterwards the registry entry is gone, so writing
///    the last 20000 bytes of that payload again (same memory, >= 16 KiB) takes the plain path.
#[test]
fn partial_sends_and_entry_removed() {
    run(async {
        let (client, peer) = std_pair(Some(64 * KIB), false);
        let mut s = TcpStream::from_std(client).unwrap();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let header = pattern(10, 13);
        let payload = Bytes::from(pattern(4 * MIB, 14));
        assert!(s.zc_lender().lend(&payload));
        let base = stats();

        let counts = tokio::time::timeout(
            Duration::from_secs(20),
            write_all_vectored(&mut s, &[&header, &payload]),
        )
        .await
        .expect("4 MiB write timed out")
        .unwrap();
        let sends = stats().sends - base.sends;
        assert!(
            sends > 1,
            "4 MiB in one SEND_ZC: no partial send ({counts:?})"
        );
        assert_eq!(counts[0], header.len(), "{counts:?}");

        let tail = &payload[payload.len() - 20_000..];
        s.write_all(tail).await.unwrap();
        assert_eq!(
            stats().sends - base.sends,
            sends,
            "the entry of a fully sent payload is still lent"
        );

        let got = finish(s, rx).await;
        let mut want = header.clone();
        want.extend_from_slice(&payload);
        want.extend_from_slice(tail);
        assert!(got == want, "peer data differs ({} bytes)", got.len());
        let ok = wait_until(Duration::from_secs(5), || {
            stats().notifs - base.notifs == sends
        })
        .await;
        assert!(ok, "notifications: base {base:?} now {:?}", stats());
        eprintln!("partial_sends_and_entry_removed: {sends} sends, writes {counts:?}");
    });
}

/// 9. The registry keeps the newest `MAX_LENT` buffers: of `MAX_LENT + 3` lent ones, the first
///    (evicted) goes plain and the last zero-copy.
#[test]
fn registry_is_bounded() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let bufs: Vec<Bytes> = (0..MAX_LENT + 3)
            .map(|i| Bytes::from(pattern(ZC_MIN_LEN, 20 + i as u32)))
            .collect();
        for b in &bufs {
            assert!(lender.lend(b));
        }
        let base = stats();

        s.write_all(&bufs[0]).await.unwrap();
        assert_eq!(
            stats().sends,
            base.sends,
            "an evicted buffer went zero-copy"
        );
        let last = &bufs[MAX_LENT + 2];
        s.write_all(last).await.unwrap();
        assert_eq!(
            stats().sends,
            base.sends + 1,
            "the newest lent buffer went plain"
        );

        let got = finish(s, rx).await;
        let mut want = bufs[0].to_vec();
        want.extend_from_slice(last);
        assert!(got == want, "peer data differs ({} bytes)", got.len());
    });
}

/// 10. A lender whose stream became a std stream does nothing and reports it.
#[test]
fn lender_of_a_converted_stream() {
    run(async {
        let (s, _peer) = pair();
        let lender = s.zc_lender();
        let big = Bytes::from(pattern(64 * KIB, 30));
        assert!(lender.is_alive());
        assert!(lender.lend(&big));
        let std = s.into_std().unwrap();
        assert!(!lender.lend(&big), "lend succeeded after into_std");
        assert!(!lender.is_alive());
        // The registry's clone went with the stream.
        assert!(big.is_unique());
        drop(std);
    });
}

/// 10a. `unlend` before any write used the lend (the writer refused the message): the entry is
///      gone (the registry's clone released, a second `unlend` finds nothing), a write of those
///      bytes takes the plain path, and another lent buffer still goes zero-copy.
#[test]
fn unlend_before_use_removes_the_entry() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let a = Bytes::from(pattern(64 * KIB, 31));
        let b = Bytes::from(pattern(64 * KIB, 32));
        assert!(lender.lend(&a));
        assert!(lender.lend(&b));
        assert!(lender.unlend(&a));
        assert!(
            a.is_unique(),
            "the registry still holds the withdrawn buffer"
        );
        assert!(!lender.unlend(&a), "withdrawn twice");
        let base = stats();

        s.write_all(&a).await.unwrap();
        assert_eq!(
            stats().sends,
            base.sends,
            "a withdrawn buffer went zero-copy"
        );
        s.write_all(&b).await.unwrap();
        assert_eq!(
            stats().sends,
            base.sends + 1,
            "the other lent buffer went plain"
        );

        let got = finish(s, rx).await;
        let mut want = a.to_vec();
        want.extend_from_slice(&b);
        assert!(got == want, "peer data differs ({} bytes)", got.len());
    });
}

/// 10b. `unlend` while a zero-copy send of the lent buffer is in flight: it withdraws nothing,
///      and the buffer stays alive after the caller, the registry and the stream dropped it, until
///      the peer read and the notification came.
#[test]
fn unlend_during_in_flight_send_keeps_the_buffer() {
    run(async {
        let (client, peer) = std_pair(Some(8 * MIB), true);
        let mut s = TcpStream::from_std(client).unwrap();
        let lender = s.zc_lender();
        let data = pattern(MIB, 33);
        let (bytes, dropped) = tracked(data.clone());
        assert!(lender.lend(&bytes));
        let base = stats();

        let bufs = [IoSlice::new(&bytes)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "first poll of a zc send: {p:?}");
        assert_eq!(stats().sends, base.sends + 1);
        assert!(
            !lender.unlend(&bytes),
            "unlend withdrew a buffer with a send in flight"
        );
        let n = write_vectored_ready(&mut s, &bufs).await.unwrap();
        assert!(n > 0 && n <= data.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1, "the send was resubmitted");

        drop(bytes);
        drop(s);
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(100) {
            assert!(
                !dropped.load(Ordering::SeqCst),
                "owner dropped while the kernel holds its pages (n = {n})"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let ok = wait_until(Duration::from_secs(5), || {
            dropped.load(Ordering::SeqCst) && stats().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "after the peer read: dropped={} base {base:?} now {:?}",
            dropped.load(Ordering::SeqCst),
            stats()
        );
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "the socket was not closed after the op ended");
        assert_eq!(got.len(), n);
        assert!(got[..] == data[..n], "peer data differs");
    });
}

/// The `/proc/self/fd` link target of the socket behind `fd`: `socket:[<inode of fstat(fd)>]`.
fn socket_link(fd: std::os::fd::RawFd) -> String {
    use std::os::unix::fs::MetadataExt;
    let ino = std::fs::metadata(format!("/proc/self/fd/{fd}"))
        .unwrap()
        .ino();
    let link = format!("socket:[{ino}]");
    assert_eq!(
        std::fs::read_link(format!("/proc/self/fd/{fd}"))
            .unwrap()
            .to_string_lossy(),
        link
    );
    link
}

/// How many of this process's fds point at the socket `link`.
fn fds_of(link: &str) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| std::fs::read_link(e.path()).is_ok_and(|l| l.to_string_lossy() == link))
        .count()
}

/// 11. Dropping the stream cancels a zc send that waits for socket buffer space: with the send
///     queue full (peer with a 4 KiB window, not reading), a lent write stays `Pending`; once the
///     stream is dropped no fd (neither the stream's nor the ring's duplicate) points at the socket
///     within 3 s. The peer then reads what was queued (the filler, then at most a prefix of the
///     payload) and EOF, and the lent buffer's owner is dropped.
#[test]
fn drop_cancels_send_waiting_for_space() {
    run(async {
        use std::io::Write;
        use std::os::fd::AsRawFd;
        let (mut client, peer) = std_pair(Some(16 * KIB), true);
        let filler = pattern(64 * KIB, 40);
        let mut filled = Vec::new();
        // Fill until `WouldBlock`, twice (window probes may take a little more after a pause).
        for _ in 0..2 {
            loop {
                match client.write(&filler) {
                    Ok(n) => filled.extend_from_slice(&filler[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("filling: {e}"),
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let mut s = TcpStream::from_std(client).unwrap();
        let link = socket_link(s.as_raw_fd());
        assert_eq!(fds_of(&link), 1);

        let data = pattern(256 * KIB, 41);
        let (bytes, dropped) = tracked(data.clone());
        assert!(s.zc_lender().lend(&bytes));
        let base = stats();
        let bufs = [IoSlice::new(&bytes)];
        let start = Instant::now();
        while start.elapsed() < Duration::from_millis(200) {
            let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
            assert!(
                p.is_pending(),
                "a send into a full socket completed: {p:?} after {:?}",
                start.elapsed()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(stats().sends, base.sends + 1);
        assert_eq!(fds_of(&link), 2, "the stream's fd and the ring's duplicate");

        drop(bytes);
        drop(s);
        let closed = wait_until(Duration::from_secs(3), || fds_of(&link) == 0).await;
        assert!(
            closed,
            "the socket is still open 3 s after the stream was dropped ({} fds; owner dropped: {})",
            fds_of(&link),
            dropped.load(Ordering::SeqCst)
        );

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "no EOF after the drop ({} bytes read)", got.len());
        assert!(
            got.len() >= filled.len(),
            "{} < {}",
            got.len(),
            filled.len()
        );
        assert!(
            got[..filled.len()] == filled[..],
            "the queued filler differs"
        );
        let rest = &got[filled.len()..];
        assert!(
            rest == &data[..rest.len()],
            "after the filler: not a prefix of the payload"
        );
        let ok = wait_until(Duration::from_secs(5), || {
            dropped.load(Ordering::SeqCst) && stats().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "owner dropped: {}, base {base:?} now {:?}",
            dropped.load(Ordering::SeqCst),
            stats()
        );
        eprintln!(
            "drop_cancels_send_waiting_for_space: filler {}, payload bytes sent {}",
            filled.len(),
            rest.len()
        );
    });
}

/// 11b. (#1464) A zc send that has its result does not keep a dropped stream's socket open:
///      with a peer that does not read (4 KiB window), the send result comes (the bytes are
///      queued) but the notification does not. Once the stream is dropped, no fd points at the
///      socket within 3 s (before the fix the ring's duplicate fd stayed with the op until the
///      notification, which a peer that never reads never sends: no FIN, socket and buffer
///      kept for good), while the lent buffer stays alive. The peer then reads the bytes and
///      EOF, and the notification drops the buffer.
#[test]
fn dropped_stream_closes_while_the_notification_is_pending() {
    run(async {
        use std::os::fd::AsRawFd;
        let (client, peer) = std_pair(Some(8 * MIB), true);
        let mut s = TcpStream::from_std(client).unwrap();
        let link = socket_link(s.as_raw_fd());
        let data = pattern(MIB, 47);
        let (bytes, dropped) = tracked(data.clone());
        assert!(s.zc_lender().lend(&bytes));
        let base = stats();

        let n = tokio::time::timeout(Duration::from_secs(10), s.write(&bytes))
            .await
            .expect("write timed out")
            .unwrap();
        assert!(n > 0 && n <= data.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1);
        assert_eq!(fds_of(&link), 2, "the stream's fd and the ring's duplicate");

        drop(bytes);
        drop(s);
        let closed = wait_until(Duration::from_secs(3), || fds_of(&link) == 0).await;
        assert!(
            closed,
            "the socket is still open 3 s after the stream was dropped ({} fds; notifs {:?})",
            fds_of(&link),
            stats()
        );
        assert!(
            !dropped.load(Ordering::SeqCst),
            "owner dropped while the kernel holds its pages"
        );
        assert_eq!(
            stats().notifs,
            base.notifs,
            "notification while the peer does not read"
        );

        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
        assert!(eof, "no EOF after the drop ({} bytes read)", got.len());
        assert_eq!(got.len(), n);
        assert!(got[..] == data[..n], "peer data differs");
        let ok = wait_until(Duration::from_secs(5), || {
            dropped.load(Ordering::SeqCst) && stats().notifs == base.notifs + 1
        })
        .await;
        assert!(
            ok,
            "after the peer read: dropped={} base {base:?} now {:?}",
            dropped.load(Ordering::SeqCst),
            stats()
        );
    });
}

/// 12. An empty write while a zc send is in flight returns `Ok(0)` at once (`poll_write_vectored`
///     with no slices or only empty ones, `poll_write` of `&[]`) and leaves the send recorded: the
///     retry with the same bytes gets its count, with no second submission.
#[test]
fn empty_write_while_in_flight() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let a = Bytes::from(pattern(64 * KIB, 42));
        assert!(s.zc_lender().lend(&a));
        let base = stats();

        let bufs = [IoSlice::new(&a)];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "{p:?}");
        assert_eq!(stats().sends, base.sends + 1);

        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &[])).await;
        assert!(matches!(p, Poll::Ready(Ok(0))), "no slices: {p:?}");
        let empty = [IoSlice::new(&[]), IoSlice::new(&[])];
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &empty)).await;
        assert!(matches!(p, Poll::Ready(Ok(0))), "empty slices: {p:?}");
        let p = poll_once(|cx| Pin::new(&mut s).poll_write(cx, &[])).await;
        assert!(matches!(p, Poll::Ready(Ok(0))), "poll_write(&[]): {p:?}");

        let n = write_vectored_ready(&mut s, &bufs).await.unwrap();
        assert!(n > 0 && n <= a.len(), "n = {n}");
        assert_eq!(stats().sends, base.sends + 1, "resubmitted");
        s.write_all(&a[n..]).await.unwrap();

        let got = finish(s, rx).await;
        assert!(got[..] == a[..], "peer data differs ({} bytes)", got.len());
    });
}

/// 13. A zc send on a socket the peer reset (`SO_LINGER(0)`) fails; the write then goes through
///     the plain path and the caller gets its error (`ECONNRESET`/`EPIPE`): not `Ok`, no hang, at
///     most one submission. Later writes (lent or not) keep failing the same way, without panics.
///     A plain write before the reset makes the stream known writable, so the fallback `writev`
///     runs at once (see `failed_zc_send_then_plain_pending_is_not_resubmitted` for the other case).
#[test]
fn failed_zc_send_reports_the_plain_error() {
    run(async {
        let (mut s, peer) = pair();
        s.write_all(b"x").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        let peer = Socket::from(peer);
        peer.set_linger(Some(Duration::ZERO)).unwrap();
        drop(peer);
        // Let the RST arrive.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let a = Bytes::from(pattern(64 * KIB, 43));
        let lender = s.zc_lender();
        assert!(lender.lend(&a));
        let base = stats();
        let r = write_vectored_ready(&mut s, &[IoSlice::new(&a)]).await;
        let broken = |r: &io::Result<usize>| {
            matches!(r, Err(e) if matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ))
        };
        assert!(broken(&r), "write to a reset socket: {r:?}");
        assert!(stats().sends - base.sends <= 1, "{:?}", stats());

        // Again, lent and plain: the same kind of error.
        let b = Bytes::from(pattern(64 * KIB, 44));
        lender.lend(&b);
        let r = write_vectored_ready(&mut s, &[IoSlice::new(&b)]).await;
        assert!(broken(&r), "second lent write: {r:?}");
        let r = write_vectored_ready(&mut s, &[IoSlice::new(b"plain")]).await;
        assert!(broken(&r), "plain write: {r:?}");
        assert!(stats().sends - base.sends <= 2, "{:?}", stats());
        eprintln!(
            "failed_zc_send_reports_the_plain_error: sends +{}",
            stats().sends - base.sends
        );
    });
}

/// 13b. As 13, but the stream's write readiness is not known yet (a fresh `from_std` stream), so
///      the fallback `writev` after the failed zc send is `Pending`. The retry that follows must
///      stay on the plain path ("a send that fails sent nothing, so the retry goes through
///      `writev`"): one submission in total. The failed range leaves the registry before the
///      fallback `writev`, so the retry does not submit `SEND_ZC` again (bae2655).
#[test]
fn failed_zc_send_then_plain_pending_is_not_resubmitted() {
    run(async {
        let (mut s, peer) = pair();
        let peer = Socket::from(peer);
        peer.set_linger(Some(Duration::ZERO)).unwrap();
        drop(peer);
        tokio::time::sleep(Duration::from_millis(50)).await;

        let a = Bytes::from(pattern(64 * KIB, 45));
        assert!(s.zc_lender().lend(&a));
        let base = stats();
        let r = write_vectored_ready(&mut s, &[IoSlice::new(&a)]).await;
        assert!(r.is_err(), "write to a reset socket: {r:?}");
        assert_eq!(
            stats().sends,
            base.sends + 1,
            "the failed send was resubmitted"
        );
    });
}

/// A fresh current-thread runtime (no timeout around `block_on`, unlike [`run`]).
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// 14. (M1) The runtime that ran a lent zc send is dropped before the send's first CQE: the
///     engine reports a synthetic error without an OS code ("the runtime was dropped ..."), and
///     the kernel may already have queued some of the bytes. The stream lives on another
///     runtime; its retry of the same bytes must get that error and must not resend them through
///     `writev` (that would duplicate them on the wire): the peer receives only a prefix of the
///     payload, never a byte twice, and nothing is submitted again.
#[test]
fn unknown_send_result_is_not_resent() {
    let home = runtime();
    let (client, peer) = std_pair(Some(64 * KIB), true);
    let mut s = home.block_on(async { TcpStream::from_std(client).unwrap() });
    let (a, _) = tracked(pattern(MIB, 46));
    assert!(s.zc_lender().lend(&a));
    let bufs = [IoSlice::new(&a)];

    // The send goes out on runtime `other` and waits there for socket buffer space (the peer
    // does not read yet); then `other` is dropped with the send in flight.
    let other = runtime();
    other.block_on(async {
        let base = stats();
        let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
        assert!(p.is_pending(), "first poll of a zc send: {p:?}");
        assert_eq!(stats().sends, base.sends + 1);
    });
    // The peer reads from 300 ms on, so the drop's drain gets the notification.
    let rx = read_to_eof_on_thread(peer, Duration::from_millis(300));
    let start = Instant::now();
    drop(other);
    assert!(
        start.elapsed() < Duration::from_secs(10),
        "drop took {:?}",
        start.elapsed()
    );

    home.block_on(async {
        tokio::time::timeout(Duration::from_secs(30), async {
            let base = stats();
            let r = tokio::time::timeout(
                Duration::from_secs(5),
                poll_fn(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)),
            )
            .await
            .expect("the retry did not complete");
            let e = r.expect_err("the retry after an unknown send result must fail");
            assert!(
                e.raw_os_error().is_none(),
                "expected the engine's synthetic error: {e:?}"
            );
            assert_eq!(stats().sends, base.sends, "the send was resubmitted");
            drop(s);
            let (got, eof) = recv(&rx, Duration::from_secs(15)).await;
            assert!(eof, "no EOF ({} bytes read)", got.len());
            assert!(
                got.len() <= a.len(),
                "more bytes than the payload: {}",
                got.len()
            );
            assert!(
                got[..] == a[..got.len()],
                "the peer did not get a prefix of the payload"
            );
            eprintln!(
                "unknown_send_result_is_not_resent: {e}; the peer got {} bytes",
                got.len()
            );
        })
        .await
        .expect("test timed out")
    });
}

/// 15. (M5) A lent write polled on a thread other than the one whose runtime made the stream's
///     duplicate engine fd (at its first zc send): the send goes out with `SEND_ZC` on the
///     second thread's ring (exactly one submission there), and the peer gets both payloads in
///     order. The first runtime stays alive meanwhile (the stream's readiness is registered on
///     its ring).
#[test]
fn lent_write_on_another_thread() {
    let (tx, rx_stream) = mpsc::channel::<(TcpStream, mpsc::Receiver<(Vec<u8>, bool)>)>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let a = Bytes::from(pattern(64 * KIB, 47));
    let b = Bytes::from(pattern(64 * KIB, 48));
    let a1 = a.clone();
    let first = std::thread::spawn(move || {
        let rt = runtime();
        rt.block_on(async {
            let (mut s, peer) = pair();
            let rx = read_to_eof_on_thread(peer, Duration::ZERO);
            assert!(s.zc_lender().lend(&a1));
            let base = stats();
            let counts = write_all_vectored(&mut s, &[&a1]).await.unwrap();
            assert!(stats().sends > base.sends, "no zc send on the first thread");
            eprintln!("lent_write_on_another_thread: first thread wrote {counts:?}");
            tx.send((s, rx)).unwrap();
        });
        // Keep the first runtime until the second thread is done.
        done_rx.recv_timeout(Duration::from_secs(60)).unwrap();
        drop(rt);
    });
    let (mut s, rx) = rx_stream.recv_timeout(Duration::from_secs(30)).unwrap();
    let b2 = b.clone();
    let second = std::thread::spawn(move || {
        run(async move {
            assert!(s.zc_lender().lend(&b2));
            let base = stats();
            let bufs = [IoSlice::new(&b2)];
            let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
            assert!(p.is_pending(), "first poll of a zc send: {p:?}");
            assert_eq!(
                stats().sends,
                base.sends + 1,
                "not a SEND_ZC on this thread's ring"
            );
            write_all_vectored(&mut s, &[&b2]).await.unwrap();
            assert_eq!(stats().sends, base.sends + 1, "the send was resubmitted");
            finish(s, rx).await
        })
    });
    let got = second.join().unwrap();
    done_tx.send(()).unwrap();
    first.join().unwrap();
    let mut want = a.to_vec();
    want.extend_from_slice(&b);
    assert_eq!(got.len(), want.len());
    assert!(got == want, "the peer did not get a || b");
}

/// 16. (R13) The ring's duplicate fd per lending stream, counted: `K` WebSocket-like streams
///     (each peer read to EOF on a thread) send `FRAMES` frames each, round-robin, as
///     `write_all_vectored(&[4-byte header, 64 KiB lent payload])` (the header through `writev`,
///     the payload with `SEND_ZC`). Before any zc send a stream's socket has one fd; after its
///     first frame two (the stream's fd and the ring's duplicate, made on the first zc send);
///     after the last frame still two (one duplicate per stream, not per send), so with all `K`
///     open the sockets have `2 * K` fds. Shutting a stream down and dropping it (peer EOF)
///     closes both within 3 s, and at the end no fd of this process points at any of the `K`
///     sockets. Each peer receives its frames exactly, in order.
#[test]
fn lending_streams_hold_one_duplicate_fd_each() {
    const K: usize = 4;
    const FRAMES: usize = 3;
    run(async {
        use std::os::fd::AsRawFd;
        let mut streams = Vec::new();
        for _ in 0..K {
            let (s, peer) = pair();
            let rx = read_to_eof_on_thread(peer, Duration::ZERO);
            let link = socket_link(s.as_raw_fd());
            assert_eq!(fds_of(&link), 1, "a fresh stream has one fd");
            let lender = s.zc_lender();
            streams.push((s, rx, link, lender, Vec::<u8>::new()));
        }

        for f in 0..FRAMES {
            for (i, (s, _, link, lender, want)) in streams.iter_mut().enumerate() {
                let seed = (100 + i * FRAMES + f) as u32;
                let hdr = pattern(4, seed);
                let payload = Bytes::from(pattern(64 * KIB, seed + 1000));
                assert!(lender.lend(&payload));
                let before = stats();
                let counts = write_all_vectored(s, &[&hdr, &payload]).await.unwrap();
                assert_eq!(counts[0], hdr.len(), "stream {i} frame {f}: {counts:?}");
                let sends = stats().sends - before.sends;
                assert!(
                    sends >= 1 && sends <= (64 * KIB / ZC_MIN_LEN) as u64,
                    "stream {i} frame {f}: {sends} zc sends ({counts:?})"
                );
                want.extend_from_slice(&hdr);
                want.extend_from_slice(&payload);
                assert_eq!(
                    fds_of(link),
                    2,
                    "stream {i} after frame {f}: the stream's fd and one ring duplicate"
                );
            }
        }
        let open: usize = streams.iter().map(|(_, _, link, _, _)| fds_of(link)).sum();
        assert_eq!(open, 2 * K, "fds of the {K} lending streams' sockets");

        let links: Vec<String> = streams.iter().map(|(_, _, l, _, _)| l.clone()).collect();
        for (i, (s, rx, link, lender, want)) in streams.into_iter().enumerate() {
            let got = finish(s, rx).await;
            assert!(
                !lender.is_alive(),
                "stream {i}: lender alive after the drop"
            );
            let closed = wait_until(Duration::from_secs(3), || fds_of(&link) == 0).await;
            assert!(
                closed,
                "stream {i}: {} fds still point at the socket 3 s after the drop",
                fds_of(&link)
            );
            assert_eq!(got.len(), want.len(), "stream {i}: peer byte count");
            assert!(got == want, "stream {i}: peer data differs from the frames");
        }
        let left: usize = links.iter().map(|l| fds_of(l)).sum();
        assert_eq!(left, 0, "fds still pointing at the {K} sockets");
    });
}

/// Offers other bytes to a stream with a zc send in flight (`write` is one poll of
/// `poll_write`/`poll_write_vectored`): every poll must be `Pending` (the send runs) or `Err`,
/// never `Ok`; polls until `Err` (bounded). Returns the error and whether a `Pending` came first.
async fn offer_other_bytes(
    s: &mut TcpStream,
    mut write: impl FnMut(Pin<&mut TcpStream>, &mut Context<'_>) -> Poll<io::Result<usize>>,
) -> (io::Error, bool) {
    let start = Instant::now();
    let mut pending = false;
    loop {
        match poll_once(|cx| write(Pin::new(&mut *s), cx)).await {
            Poll::Ready(Ok(n)) => panic!("other bytes after Pending were accepted: Ok({n})"),
            Poll::Ready(Err(e)) => return (e, pending),
            Poll::Pending => pending = true,
        }
        assert!(
            start.elapsed() < Duration::from_secs(10),
            "the in-flight send has no result after 10 s"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Length of the common prefix of `a` and `b`.
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

/// 17. A writer that offers DIFFERENT bytes after `Pending` (invariant 3): with a 64 KiB lent
///     send in flight, (i) 1 KiB of other plain bytes `x` through `poll_write_vectored`,
///     (ii) another lent buffer `b` (other memory and content) through `poll_write_vectored`,
///     (iii) another lent buffer `c` through `poll_write`: each poll is `Pending` or `Err`, never
///     `Ok`, and ends in `Err`; no `SEND_ZC` for `x`, `b` or `c` (the counter grows only by the
///     three in-flight sends, and `b`/`c` were never looked up, so `unlend` still withdraws them).
///     After each error the writer goes on; at the end it writes a plain tail `t` and shuts down.
///     The peer receives `a1 || a2 || a3 || t`: each in-flight send's bytes once, in order, and no
///     byte of `x`, `b` or `c` (checked as a decomposition into prefixes of `a1`, `a2`, `a3` and
///     then exactly `t`; on loopback with a reading peer each 64 KiB send is whole).
#[test]
fn other_bytes_after_pending_error_and_are_not_written() {
    run(async {
        let (mut s, peer) = pair();
        let rx = read_to_eof_on_thread(peer, Duration::ZERO);
        let lender = s.zc_lender();
        let base = stats();
        let a: Vec<Bytes> = (0..3)
            .map(|i| Bytes::from(pattern(64 * KIB, 60 + i)))
            .collect();
        let x = pattern(KIB, 70);
        let b = Bytes::from(pattern(64 * KIB, 71));
        let c = Bytes::from(pattern(64 * KIB, 72));
        let t = pattern(3000, 73);

        for (k, ak) in a.iter().enumerate() {
            assert!(lender.lend(ak));
            let bufs = [IoSlice::new(ak)];
            let p = poll_once(|cx| Pin::new(&mut s).poll_write_vectored(cx, &bufs)).await;
            assert!(
                p.is_pending(),
                "scenario {k}: first poll of a zc send: {p:?}"
            );
            let sends = base.sends + k as u64 + 1;
            assert_eq!(stats().sends, sends, "scenario {k}");
            let (e, pending) = match k {
                // (i) other plain bytes
                0 => {
                    let xb = [IoSlice::new(&x)];
                    offer_other_bytes(&mut s, |s, cx| s.poll_write_vectored(cx, &xb)).await
                }
                // (ii) another lent buffer, vectored
                1 => {
                    assert!(lender.lend(&b));
                    let bb = [IoSlice::new(&b)];
                    offer_other_bytes(&mut s, |s, cx| s.poll_write_vectored(cx, &bb)).await
                }
                // (iii) another lent buffer, `poll_write`
                _ => {
                    assert!(lender.lend(&c));
                    offer_other_bytes(&mut s, |s, cx| s.poll_write(cx, &c)).await
                }
            };
            eprintln!(
                "other_bytes_after_pending: scenario {k}: Pending before the error: {pending}; {e}"
            );
            assert_eq!(
                stats().sends,
                sends,
                "scenario {k}: a SEND_ZC for the other bytes, or the send was resubmitted"
            );
        }
        // `b` and `c` were never looked up (no write used them): still withdrawable.
        assert!(
            lender.unlend(&b),
            "the other lent buffer b was used by a write"
        );
        assert!(
            lender.unlend(&c),
            "the other lent buffer c was used by a write"
        );

        s.write_all(&t).await.unwrap();
        assert_eq!(
            stats().sends,
            base.sends + 3,
            "the plain tail went zero-copy"
        );
        let got = finish(s, rx).await;

        let mut at = 0;
        let mut sent = Vec::new();
        for ak in &a {
            let n = common_prefix(&got[at..], ak);
            sent.push(n);
            at += n;
        }
        assert!(
            got[at..] == t[..],
            "after prefixes {sent:?} of a1, a2, a3 the peer data ({} bytes) is not exactly t",
            got.len()
        );
        let mut want = Vec::new();
        for ak in &a {
            want.extend_from_slice(ak);
        }
        want.extend_from_slice(&t);
        assert!(
            got == want,
            "peer data is not a1 || a2 || a3 || t (prefixes {sent:?}, {} bytes)",
            got.len()
        );
    });
}
