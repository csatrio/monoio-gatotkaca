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
//! - a bounded registry whose entries go once sent, and lenders that outlive their stream.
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

/// The owner of a `Bytes`'s memory: sets `dropped` when the memory is freed.
struct Owner {
    data: Vec<u8>,
    dropped: Arc<AtomicBool>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A `Bytes` of `data` and the flag its owner sets when dropped.
fn tracked(data: Vec<u8>) -> (Bytes, Arc<AtomicBool>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let bytes = Bytes::from_owner(Owner {
        data,
        dropped: dropped.clone(),
    });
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
