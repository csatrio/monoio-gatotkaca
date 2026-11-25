//! `TcpStream::write_bytes_zc` (E23): a `SEND_ZC` of an owned `Bytes` with a `Send` future.
//!
//! The invariant under test: the `Bytes` (and the memory it owns) lives until the kernel's
//! notification CQE (`IORING_CQE_F_NOTIF`), whatever happens to the future or the stream, and
//! is dropped then. To keep the notification back, the peer gets a tiny receive buffer and does
//! not read: the bytes the send queued stay in the sender's write queue (zero window), and those
//! skbs pin the pages until the peer read them and they were acked.
//!
//! Every wait is bounded: a test fails rather than hangs.
#![cfg(all(target_os = "linux", feature = "bytes", feature = "metrics"))]

use std::{
    future::Future,
    io::Read,
    net::{SocketAddr, TcpStream as StdTcpStream},
    os::fd::AsRawFd,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    time::{Duration, Instant},
};

use bytes::Bytes;
use futures::FutureExt;
use monoio::{
    buf::IoBufMut,
    io::AsyncReadRentExt,
    net::{tcp::WriteBytesZc, TcpListener, TcpStream, MAX_ZC_LEN},
    uring::{FixedBufPool, FrozenFixedBuf},
    IoUringDriver, RuntimeBuilder,
};
use socket2::{Domain, Socket, Type};

const MIB: usize = 1024 * 1024;

fn payload(n: usize) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8).collect()
}

/// The owner of a `Bytes`'s memory: the bytes lie at a chosen offset into a page of `buf`.
/// When dropped it records the process-wide notification count in `notifs_at_drop`, then sets
/// `dropped`.
///
/// The page offset decides how TCP cuts the payload into skbs, and so how fast a peer with a
/// tiny receive buffer drains it once it reads (see test 6a): a test must not depend on where
/// the allocator happens to put a 1 MiB block (glibc mmaps it at offset 0x10 until a larger
/// free raises its mmap threshold, then takes it from the heap at any offset, #1383).
struct Owner {
    buf: Vec<u8>,
    start: usize,
    len: usize,
    dropped: Arc<AtomicBool>,
    notifs_at_drop: Arc<AtomicU64>,
}

impl AsRef<[u8]> for Owner {
    fn as_ref(&self) -> &[u8] {
        &self.buf[self.start..self.start + self.len]
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.notifs_at_drop
            .store(monoio::zero_copy_usage().notifications, Ordering::SeqCst);
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A `Bytes` of `data` starting at `page_offset` into a page; its owner's `dropped` flag and
/// the notification count at its drop.
fn tracked_at(data: &[u8], page_offset: usize) -> (Bytes, Arc<AtomicBool>, Arc<AtomicU64>) {
    let mut buf = vec![0; data.len() + 4096];
    let start = (page_offset + 4096 - buf.as_ptr() as usize % 4096) % 4096;
    buf[start..start + data.len()].copy_from_slice(data);
    let dropped = Arc::new(AtomicBool::new(false));
    let notifs_at_drop = Arc::new(AtomicU64::new(0));
    let bytes = Bytes::from_owner(Owner {
        buf,
        start,
        len: data.len(),
        dropped: dropped.clone(),
        notifs_at_drop: notifs_at_drop.clone(),
    });
    assert_eq!(bytes.as_ptr() as usize % 4096, page_offset);
    (bytes, dropped, notifs_at_drop)
}

/// A `Bytes` of `data` and the flag its owner sets when dropped; at page offset 0x10, where
/// glibc puts an mmapped block (the layout these tests were written for).
fn tracked(data: Vec<u8>) -> (Bytes, Arc<AtomicBool>) {
    let (bytes, dropped, _) = tracked_at(&data, 0x10);
    (bytes, dropped)
}

fn set_int_opt(fd: i32, level: i32, opt: i32, val: i32) {
    // SAFETY: `fd` is an open socket and `val` a valid `c_int` for the call.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            level,
            opt,
            &val as *const i32 as *const libc::c_void,
            std::mem::size_of::<i32>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "setsockopt: {}", std::io::Error::last_os_error());
}

/// A connected loopback pair: the sender (a blocking std socket, to be handed to a runtime
/// with `TcpStream::from_std`) with `SO_SNDBUF = sndbuf`, and the peer (blocking std socket)
/// accepted from a listener with a tiny `SO_RCVBUF` (set before `listen`, so the window scale
/// and the window are small from the handshake on).
fn slow_pair(sndbuf: i32) -> (StdTcpStream, StdTcpStream) {
    pair(sndbuf, 4096)
}

/// As [`slow_pair`], with the peer's `SO_RCVBUF = rcvbuf`.
fn pair(sndbuf: i32, rcvbuf: usize) -> (StdTcpStream, StdTcpStream) {
    let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    listener.set_recv_buffer_size(rcvbuf).unwrap();
    listener
        .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
        .unwrap();
    listener.listen(1).unwrap();
    let addr = listener.local_addr().unwrap().as_socket().unwrap();
    let listener: std::net::TcpListener = listener.into();

    let client = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    set_int_opt(
        client.as_raw_fd(),
        libc::SOL_SOCKET,
        libc::SO_SNDBUF,
        sndbuf,
    );
    client.connect(&addr.into()).unwrap();
    let client: StdTcpStream = client.into();
    let (peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    (client, peer)
}

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (client, accepted) = monoio::join!(TcpStream::connect(addr), listener.accept());
    (client.unwrap(), accepted.unwrap().0)
}

async fn read_n(conn: &mut TcpStream, n: usize) -> Vec<u8> {
    let (res, buf) = conn.read_exact(Vec::with_capacity(n).slice_mut(0..n)).await;
    res.unwrap();
    buf.into_inner()
}

/// Read exactly `n` bytes from a blocking peer on a thread; the result comes on the channel.
fn read_exact_on_thread(mut peer: StdTcpStream, n: usize) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buf = vec![0; n];
        peer.read_exact(&mut buf).unwrap();
        let _ = tx.send(buf);
        // `peer` is dropped here, after the read: nothing unread is left to make it reset.
    });
    rx
}

/// Read a blocking peer to EOF on a thread, after `delay`; the bytes, and whether EOF was seen
/// (rather than the 10 s read timeout or an error), come on the channel.
fn read_to_eof_on_thread(
    mut peer: StdTcpStream,
    delay: Duration,
) -> mpsc::Receiver<(Vec<u8>, bool)> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        std::thread::sleep(delay);
        let mut out = Vec::new();
        let mut buf = vec![0; 256 * 1024];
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

/// Tick the runtime (10 ms sleeps) until `cond` holds or `limit` passed; whether it held.
async fn wait_until(limit: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    loop {
        if cond() {
            return true;
        }
        if start.elapsed() >= limit {
            return false;
        }
        monoio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Tick the runtime for `d` while checking `ok` at every tick; the first failure is returned.
async fn hold_for(d: Duration, mut ok: impl FnMut() -> Result<(), String>) -> Result<(), String> {
    let start = Instant::now();
    while start.elapsed() < d {
        ok()?;
        monoio::time::sleep(Duration::from_millis(10)).await;
    }
    ok()
}

/// Run `f` on its own thread and wait at most `limit` for it: a hang fails the test instead of
/// blocking it (the stuck thread is left behind). A panic in `f` is passed on.
fn bounded<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let _ = tx.send(f());
    });
    match rx.recv_timeout(limit) {
        Ok(v) => {
            let _ = handle.join();
            v
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(handle.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("test body did not finish in {limit:?}"),
    }
}

/// 1. One `write_bytes_zc` is one `SEND_ZC` (zc_sends + 1) and, once the peer read the bytes,
///    one notification (zc_notifs + 1); the peer receives the bytes sent.
#[monoio::test(timer_enabled = true)]
async fn uses_send_zc_and_gets_notification() {
    let (client, mut server) = tcp_pair().await;
    let data = payload(64 * 1024);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let n = client.write_bytes_zc(bytes).await.unwrap();
    assert_eq!(n, data.len(), "64 KiB fits the loopback send buffer");
    let s = monoio::driver_stats();
    assert_eq!(s.zc_sends, 1, "{s:?}");

    assert_eq!(read_n(&mut server, n).await, data);
    let ok = wait_until(Duration::from_secs(5), || {
        monoio::driver_stats().zc_notifs == 1 && dropped.load(Ordering::SeqCst)
    })
    .await;
    let s = monoio::driver_stats();
    assert!(
        ok,
        "no notification / buffer not released: dropped={} {s:?}",
        dropped.load(Ordering::SeqCst)
    );
    assert_eq!(s.zc_sends, 1, "{s:?}");
    assert_eq!(s.zc_notifs, 1, "{s:?}");
}

/// 2. The buffer is dropped at the notification CQE, not at the send result: while the peer
///    does not read, the queued bytes pin the pages, no notification comes and the owner lives
///    (also after the caller dropped its own `Bytes`); once the peer read the `n` bytes, the
///    notification comes and the owner is dropped.
#[monoio::test(timer_enabled = true)]
async fn buffer_released_only_after_notification() {
    let (client, peer) = slow_pair(8 * MIB as i32);
    let client = TcpStream::from_std(client).unwrap();
    let data = payload(MIB);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let n = client.write_bytes_zc(bytes.clone()).await.unwrap();
    assert!(n > 0 && n <= data.len(), "n = {n}");
    assert_eq!(monoio::driver_stats().zc_sends, 1);

    let check = || {
        let s = monoio::driver_stats();
        if dropped.load(Ordering::SeqCst) {
            return Err(format!("owner dropped before the notification: {s:?}"));
        }
        if s.zc_notifs != 0 {
            return Err(format!(
                "notification while the peer does not read (n = {n}): {s:?}"
            ));
        }
        Ok(())
    };
    hold_for(Duration::from_millis(100), check).await.unwrap();
    // The caller's `Bytes` goes: only the runtime holds the owner now.
    drop(bytes);
    hold_for(Duration::from_millis(50), check).await.unwrap();

    let rx = read_exact_on_thread(peer, n);
    let ok = wait_until(Duration::from_secs(5), || {
        dropped.load(Ordering::SeqCst) && monoio::driver_stats().zc_notifs == 1
    })
    .await;
    let s = monoio::driver_stats();
    assert!(
        ok,
        "after the peer read: dropped={} {s:?}",
        dropped.load(Ordering::SeqCst)
    );
    assert_eq!(s.zc_sends, 1, "{s:?}");
    let received = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(received, data[..n]);
    eprintln!(
        "buffer_released_only_after_notification: n = {n} of {}",
        data.len()
    );
}

/// 3. Dropping the `WriteBytesZc` right away and then the `TcpStream` frees neither the buffer
///    nor the socket early: the owner lives while the peer does not read, the socket stays open
///    (the peer sees EOF only after the notification), and the peer receives a prefix of the
///    payload; once it read everything, the owner is dropped.
#[monoio::test(timer_enabled = true)]
async fn dropped_future_and_stream_keep_buffer() {
    let (client, peer) = slow_pair(8 * MIB as i32);
    let client = TcpStream::from_std(client).unwrap();
    let data = payload(MIB);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let fut = client.write_bytes_zc(bytes);
    drop(fut);
    drop(client);

    hold_for(Duration::from_millis(100), || {
        let s = monoio::driver_stats();
        if dropped.load(Ordering::SeqCst) || s.zc_notifs != 0 {
            return Err(format!(
                "released while the peer does not read: dropped={} {s:?}",
                dropped.load(Ordering::SeqCst)
            ));
        }
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(monoio::driver_stats().zc_sends, 1);

    let rx = read_to_eof_on_thread(peer, Duration::ZERO);
    let ok = wait_until(Duration::from_secs(5), || {
        dropped.load(Ordering::SeqCst) && monoio::driver_stats().zc_notifs == 1
    })
    .await;
    assert!(ok, "after the peer read: {:?}", monoio::driver_stats());
    // The runtime keeps ticking while the peer reads to EOF: the socket's close (when the op
    // data let go of the last fd reference) may go through the ring.
    let mut got = None;
    let done = wait_until(Duration::from_secs(10), || {
        got = got.take().or_else(|| rx.try_recv().ok());
        got.is_some()
    })
    .await;
    assert!(
        done,
        "the peer saw no EOF within 10 s: the socket was not closed"
    );
    let (received, eof) = got.unwrap();
    assert!(eof, "the socket was not closed after the notification");
    assert!(!received.is_empty());
    assert_eq!(
        received,
        data[..received.len()],
        "not a prefix of the payload"
    );
}

/// 4. Short sends: `write_bytes_zc(buf.slice(off..))` until the whole 4 MiB went, with a small
///    send buffer so it takes several calls, while a peer task reads. Each call is one
///    `SEND_ZC` and gets its notification; the peer receives the payload.
#[monoio::test(timer_enabled = true)]
async fn partial_sends_loop() {
    const LEN: usize = 4 * MIB;
    let (client, mut server) = tcp_pair().await;
    set_int_opt(
        client.as_raw_fd(),
        libc::SOL_SOCKET,
        libc::SO_SNDBUF,
        64 * 1024,
    );
    let data = payload(LEN);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let reader = monoio::spawn(async move { read_n(&mut server, LEN).await });
    let send = async {
        let (mut off, mut calls) = (0, 0u64);
        while off < LEN {
            let n = client.write_bytes_zc(bytes.slice(off..)).await.unwrap();
            assert!(n > 0, "zero-length send at {off}");
            calls += 1;
            off += n;
            assert_eq!(monoio::driver_stats().zc_sends, calls);
        }
        assert_eq!(off, LEN);
        calls
    };
    let calls = monoio::time::timeout(Duration::from_secs(20), send)
        .await
        .expect("sending 4 MiB timed out");
    assert!(calls > 1, "4 MiB went in one call: no short send exercised");
    let received = monoio::time::timeout(Duration::from_secs(20), reader)
        .await
        .expect("reading 4 MiB timed out")
        .expect("reader task failed");
    assert!(received == data, "received bytes differ from the payload");

    drop(bytes);
    let ok = wait_until(Duration::from_secs(5), || {
        dropped.load(Ordering::SeqCst) && monoio::driver_stats().zc_notifs == calls
    })
    .await;
    let s = monoio::driver_stats();
    assert!(
        ok,
        "calls={calls} dropped={} {s:?}",
        dropped.load(Ordering::SeqCst)
    );
    assert_eq!(s.zc_sends, calls, "{s:?}");
}

/// 5. The future is `Send + Sync + Unpin + 'static`.
#[test]
fn write_bytes_zc_future_traits() {
    fn assert_traits<T: Send + Sync + Unpin + 'static>() {}
    fn assert_future<T: Future<Output = std::io::Result<usize>>>() {}
    assert_traits::<WriteBytesZc>();
    assert_future::<WriteBytesZc>();
}

/// Runtime-drop setup shared by the two tests below: on a fresh runtime, send 1 MiB to a peer
/// that does not read (the sender has a 64 KiB send buffer, so the socket is full and a second
/// send cannot make progress), then start a second send and leave `block_on` with its future
/// unresolved. Returns that future and the bytes count of the first send.
fn send_then_leave(
    rt: &mut monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>>,
    client: StdTcpStream,
    bytes: Bytes,
    dropped: &Arc<AtomicBool>,
) -> (WriteBytesZc, usize) {
    rt.block_on(async {
        let client = TcpStream::from_std(client).unwrap();
        let n = client.write_bytes_zc(bytes.clone()).await.unwrap();
        assert!(n > 0 && n < bytes.len(), "n = {n}");
        monoio::time::sleep(Duration::from_millis(50)).await;
        assert!(!dropped.load(Ordering::SeqCst));
        assert_eq!(monoio::driver_stats().zc_notifs, 0);
        let pending = client.write_bytes_zc(bytes);
        // `client` is dropped here, with both sends in flight.
        (pending, n)
    })
}

fn timer_runtime() -> monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// 6a. The runtime is dropped while the sends are in flight; the peer starts reading 300 ms
///     into the drop. The shutdown drain keeps the owner until the notifications came, and
///     drops it after them (within the drain's deadline, `SHUTDOWN_CANCEL_WAIT` = 2 s); the
///     drop does not hang; the future left unresolved returns `Err` afterwards; the peer
///     receives a prefix-correct stream and EOF.
///
///     What the kernel guarantees, and so what this test may assume (#1383): the notification
///     of a `SEND_ZC` comes once every skb that references the payload's pages is freed, which
///     for TCP is once the bytes were acked; the socket closing does not release them early.
///     So the drain can only see it within its deadline if the late reader drains the sender's
///     queue fast. With the 4 KiB peer receive buffer of [`slow_pair`] it does not, whenever
///     the payload starts past the middle of a page: the 2 KiB segments then each straddle a
///     page boundary, pin two pages and are charged their page-aligned size (8 KiB of
///     truesize, the zero-copy rule) to the peer's 8 KiB receive buffer; the peer prunes and
///     drops them (`TcpExtRcvPruned`, `TCPRcvQDrop`) and TCP recovers by retransmit timeouts
///     with backoff: the notification came 4.1-4.3 s after the reader started, the drain had
///     given up at 2 s and leaked the op (test 6b's case). glibc places a 1 MiB block at page
///     offset 0x10 when it mmaps it and anywhere when it comes from the heap (0xce0 in
///     #1383), so the old test passed or failed with the allocator's mmap threshold. Hence
///     the peer here gets 32 KiB: enough that no segment is dropped at any page offset, and
///     still small enough that the queue cannot drain into it before the reader starts (at
///     256 KiB the notification came after 44 ms, before any read). And the test runs at both
///     page layouts: 0x10 (an mmapped block) and 0xce0 (#1383's heap block).
fn drop_drains_send(page_offset: usize) {
    bounded(Duration::from_secs(30), move || {
        let (client, peer) = pair(64 * 1024, 32 * 1024);
        let data = payload(MIB);
        let (bytes, dropped, notifs_at_drop) = tracked_at(&data, page_offset);
        let mut rt = timer_runtime();
        let (pending, n) = send_then_leave(&mut rt, client, bytes, &dropped);
        assert!(!dropped.load(Ordering::SeqCst));

        let rx = read_to_eof_on_thread(peer, Duration::from_millis(300));
        let notifs_before = monoio::zero_copy_usage().notifications;
        let start = Instant::now();
        drop(rt);
        let took = start.elapsed();
        assert!(
            dropped.load(Ordering::SeqCst),
            "owner not dropped by the runtime drop (took {took:?})"
        );
        assert!(took < Duration::from_secs(5), "runtime drop took {took:?}");
        // Both sends hold the owner: it went after both notifications, not before. (The count
        // is process-wide: tests running beside this one can only raise it.)
        let notifs = notifs_at_drop.load(Ordering::SeqCst) - notifs_before;
        assert!(notifs >= 2, "owner dropped after {notifs} notifications");
        // The reader started 300 ms in: the notifications could not come before it.
        assert!(
            took >= Duration::from_millis(250),
            "runtime drop took {took:?}"
        );

        let res = pending
            .now_or_never()
            .expect("future pending after runtime drop");
        assert!(res.is_err(), "expected Err after the runtime drop: {res:?}");

        let (received, eof) = rx.recv_timeout(Duration::from_secs(15)).unwrap();
        assert!(eof, "no EOF: the socket was not closed");
        assert!(received.len() >= n, "{} < {n}", received.len());
        assert_eq!(received[..n], data[..n]);
        // Whatever the second (cancelled or partial) send put on the wire is a prefix of it.
        assert_eq!(received[n..], data[..received.len() - n]);
        eprintln!("runtime drop with a late reader took {took:?}, n = {n}, pending: {res:?}");
    });
}

/// 6a at page offset 0x10, where glibc puts an mmapped 1 MiB block.
#[test]
fn runtime_drop_drains_send() {
    drop_drains_send(0x10);
}

/// 6a at page offset 0xce0, where glibc put #1383's heap block: each segment straddles pages.
#[test]
fn runtime_drop_drains_send_straddling() {
    drop_drains_send(0xce0);
}

/// 6b. As 6a, but the peer never reads: the notification cannot come, so the drain gives up at
///     its deadline (bounded, no crash) and leaks the op data instead of freeing memory the
///     kernel may still read: the owner is not dropped. The unresolved future returns `Err`.
#[test]
fn runtime_drop_without_reader_is_bounded() {
    bounded(Duration::from_secs(30), || {
        let (client, peer) = slow_pair(64 * 1024);
        let (bytes, dropped) = tracked(payload(MIB));
        let mut rt = timer_runtime();
        let (pending, _n) = send_then_leave(&mut rt, client, bytes, &dropped);

        let start = Instant::now();
        drop(rt);
        let took = start.elapsed();
        assert!(took < Duration::from_secs(10), "runtime drop took {took:?}");
        assert!(
            !dropped.load(Ordering::SeqCst),
            "owner dropped although the kernel still holds its pages"
        );
        let res = pending
            .now_or_never()
            .expect("future pending after runtime drop");
        assert!(res.is_err(), "expected Err after the runtime drop: {res:?}");
        eprintln!("runtime drop without a reader took {took:?}, pending: {res:?}");
        drop(peer);
    });
}

/// How many entries of this process's fd table point at the socket with inode `ino`.
fn fd_links_to(ino: u64) -> usize {
    let target = format!("socket:[{ino}]");
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
        .filter(|l| l.as_os_str() == target.as_str())
        .count()
}

fn socket_inode(fd: i32) -> u64 {
    // SAFETY: `libc::stat` is a plain C struct of integers (and padding): all-zero bytes are a
    // valid value of it.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor owned by the caller for the duration of the call, and
    // `&mut st` is a valid, exclusive pointer to a `libc::stat` that `fstat` may write.
    assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
    st.st_ino
}

/// 7. `WriteBytesZc::cancel` on a send that waits for socket buffer space. The sender's send
///    buffer (64 KiB) is filled with plain copying sends (they pin nothing), the peer (4 KiB
///    receive buffer) does not read; then a 1 MiB `write_bytes_zc` waits for space: still
///    pending after 200 ms. `cancel()` (from this thread, or from another std thread) makes it
///    resolve within 3 s to `ECANCELED`, or `Ok(n)` with `n < len`. Then the stream is
///    dropped: with nothing of the op left in the kernel, the socket's fd is closed within 3 s
///    (no `/proc/self/fd` link to its inode). After the peer drained, the owner is dropped and
///    the peer read the filler followed by a prefix of the payload, then EOF.
async fn cancel_pending_send(cross_thread: bool) {
    const FILL: u8 = 0xAA;
    let (client, peer) = slow_pair(64 * 1024);
    client.set_nonblocking(true).unwrap();
    let mut filled = 0;
    {
        use std::io::Write;
        let chunk = [FILL; 16 * 1024];
        let mut client = &client;
        // The first WouldBlock is not the end: under CPU load the loopback ACKs of data the
        // peer already buffered are processed late and free send space afterwards (the peer
        // never reads, so only those ACKs can). Fill until the socket stays full for 30
        // consecutive attempts 10 ms apart (>= 300 ms), so the precondition "no space frees
        // up" does not depend on how fast the kernel delivers ACKs.
        let mut full_in_a_row = 0;
        while full_in_a_row < 30 {
            match client.write(&chunk) {
                Ok(k) => {
                    filled += k;
                    full_in_a_row = 0;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    full_in_a_row += 1;
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(e) => panic!("filling the socket: {e}"),
            }
            assert!(filled < 64 * MIB, "the socket does not fill up");
        }
    }
    let ino = socket_inode(client.as_raw_fd());
    let client = TcpStream::from_std(client).unwrap();
    let data = payload(MIB);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let mut fut = client.write_bytes_zc(bytes);
    hold_for(Duration::from_millis(200), || {
        if (&mut fut).now_or_never().is_some() {
            return Err("the send completed on a full socket".into());
        }
        Ok(())
    })
    .await
    .unwrap();
    assert!(!dropped.load(Ordering::SeqCst));
    assert_eq!(monoio::driver_stats().zc_sends, 1);

    if cross_thread {
        std::thread::scope(|s| {
            s.spawn(|| fut.cancel());
        });
    } else {
        fut.cancel();
    }
    let res = monoio::time::timeout(Duration::from_secs(3), &mut fut)
        .await
        .expect("the cancelled send did not resolve within 3 s");
    let sent = match res {
        Err(ref e) => {
            assert_eq!(e.raw_os_error(), Some(libc::ECANCELED), "{e:?}");
            0
        }
        Ok(n) => {
            assert!(n < data.len(), "cancelled send reported all {n} bytes");
            n
        }
    };
    eprintln!("cancel (cross_thread = {cross_thread}): filled {filled}, result {res:?}");

    drop(client);
    // Bytes the cancelled send queued pin the op (and the fd) until the peer read them: drain
    // first in that case. With nothing queued, the socket must close without the peer.
    let rx = (sent > 0).then(|| read_to_eof_on_thread(peer.try_clone().unwrap(), Duration::ZERO));
    let closed = wait_until(Duration::from_secs(3), || fd_links_to(ino) == 0).await;
    assert!(
        closed,
        "socket fd still open 3 s after the stream drop (sent = {sent}): {:?}",
        monoio::driver_stats()
    );
    let rx = rx.unwrap_or_else(|| read_to_eof_on_thread(peer, Duration::ZERO));

    let ok = wait_until(Duration::from_secs(5), || dropped.load(Ordering::SeqCst)).await;
    assert!(ok, "owner not dropped: {:?}", monoio::driver_stats());
    let mut got = None;
    let done = wait_until(Duration::from_secs(10), || {
        got = got.take().or_else(|| rx.try_recv().ok());
        got.is_some()
    })
    .await;
    assert!(done, "the peer did not finish draining");
    let (received, eof) = got.unwrap();
    assert!(eof, "no EOF after the stream drop");
    assert_eq!(
        received.len(),
        filled + sent,
        "filled {filled}, sent {sent}"
    );
    assert!(received[..filled].iter().all(|&b| b == FILL));
    assert_eq!(received[filled..], data[..sent]);
    let s = monoio::driver_stats();
    assert_eq!((s.zc_sends, s.zc_notifs), (1, 1), "{s:?}");
}

#[monoio::test(timer_enabled = true)]
async fn cancel_pending_send_same_thread() {
    cancel_pending_send(false).await;
}

#[monoio::test(timer_enabled = true)]
async fn cancel_pending_send_from_other_thread() {
    cancel_pending_send(true).await;
}

/// 8. `cancel()` once the result is known is a no-op: the future still returns `Ok(len)`, and
///    a `cancel()` after the result was taken does nothing either. The buffer goes at the
///    notification as usual.
#[monoio::test(timer_enabled = true)]
async fn cancel_after_result_is_noop() {
    let (client, mut server) = tcp_pair().await;
    let data = payload(64 * 1024);
    let (bytes, dropped) = tracked(data.clone());
    monoio::reset_driver_stats();

    let mut fut = client.write_bytes_zc(bytes);
    let known = wait_until(Duration::from_secs(5), || {
        format!("{fut:?}").contains("Done")
    })
    .await;
    assert!(known, "no send result within 5 s: {fut:?}");
    fut.cancel();
    let res = monoio::time::timeout(Duration::from_secs(1), &mut fut)
        .await
        .expect("a known result was not returned");
    assert_eq!(res.unwrap(), data.len());
    fut.cancel();

    assert_eq!(read_n(&mut server, data.len()).await, data);
    let ok = wait_until(Duration::from_secs(5), || {
        dropped.load(Ordering::SeqCst) && monoio::driver_stats().zc_notifs == 1
    })
    .await;
    let s = monoio::driver_stats();
    assert!(ok, "dropped={} {s:?}", dropped.load(Ordering::SeqCst));
    assert_eq!(s.zc_sends, 1, "{s:?}");
}

/// The owner of a 4 GiB `Bytes` that commits no memory: an anonymous, read-only,
/// `MAP_NORESERVE` mapping (every page reads as the shared zero page). Sets `dropped` when
/// unmapped.
struct ZeroMap {
    ptr: *mut u8,
    len: usize,
    dropped: Arc<AtomicBool>,
}

impl ZeroMap {
    fn new(len: usize, dropped: Arc<AtomicBool>) -> Self {
        // SAFETY: an anonymous mapping at an address the kernel picks (NULL hint, no MAP_FIXED)
        // cannot overlap or alias any existing Rust allocation; fd -1 and offset 0 are what
        // MAP_ANONYMOUS requires. The result is checked against MAP_FAILED below.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_NORESERVE,
                -1,
                0,
            )
        };
        assert_ne!(
            ptr,
            libc::MAP_FAILED,
            "mmap: {}",
            std::io::Error::last_os_error()
        );
        Self {
            ptr: ptr.cast(),
            len,
            dropped,
        }
    }
}

// SAFETY: `ZeroMap` exclusively owns its mapping, which is never written (PROT_READ) and is only
// unmapped in `Drop` (which needs `&mut self`); the raw pointer is what makes the type `!Send`,
// and handing the mapping to another thread is as sound as handing over a `Box<[u8]>`.
unsafe impl Send for ZeroMap {}

impl AsRef<[u8]> for ZeroMap {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: `ptr..ptr + len` is one live, readable (PROT_READ) mapping created in `new`
        // and unmapped only in `drop`, so it outlives the returned borrow of `self`; nothing
        // writes to it (it is read-only), and `len` (4 GiB) is below `isize::MAX` on 64-bit.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for ZeroMap {
    fn drop(&mut self) {
        // SAFETY: `ptr`/`len` are exactly the mapping from `new`, unmapped only here, once; no
        // borrow from `as_ref` can outlive `self`, so nothing references the pages any more.
        let rc = unsafe { libc::munmap(self.ptr.cast(), self.len) };
        assert_eq!(rc, 0, "munmap: {}", std::io::Error::last_os_error());
        self.dropped.store(true, Ordering::SeqCst);
    }
}

/// A connected loopback pair with default buffers: the sender (blocking std socket, for
/// `TcpStream::from_std`) and the peer (blocking, 10 s read timeout).
fn plain_pair() -> (StdTcpStream, StdTcpStream) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    (client, peer)
}

/// Read a blocking peer to EOF on a thread, counting and discarding the bytes; the count,
/// whether the first `check` bytes were all zero, and whether EOF was seen (rather than the 10 s
/// read timeout or an error) come on the channel.
fn count_to_eof_on_thread(
    mut peer: StdTcpStream,
    check: usize,
) -> mpsc::Receiver<(usize, bool, bool)> {
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        let (mut total, mut zero) = (0, true);
        // 64 KiB: below glibc's mmap threshold. Freeing a larger (mmapped) block raises that
        // threshold for the whole process, so later 1 MiB payloads of tests running alongside
        // come from the heap instead of their own mapping, which `runtime_drop_drains_send`
        // does not tolerate (its notification never comes: run it alone with
        // `GLIBC_TUNABLES=glibc.malloc.mmap_threshold=33554432`).
        let mut buf = vec![0; 64 * 1024];
        let eof = loop {
            match peer.read(&mut buf) {
                Ok(0) => break true,
                Ok(k) => {
                    if total < check {
                        let end = k.min(check - total);
                        zero &= buf[..end].iter().all(|&b| b == 0);
                    }
                    total += k;
                }
                Err(_) => break false,
            }
        };
        let _ = tx.send((total, zero, eof));
    });
    rx
}

/// 9. A `Bytes` of exactly 4 GiB (`1 << 32`, backed by an uncommitted zero mapping) does not
///    resolve to `Ok(0)` (an SQE length truncated to `u32` is 0: nothing sent, "success"), nor
///    to `ENOMEM` (a length beyond `RLIMIT_MEMLOCK`). It sends the short count `MAX_ZC_LEN`
///    (4 MiB; with a send queue too small for 4 MiB, where `wmem_max` clamps `SO_SNDBUF`, only
///    `0 < n <= MAX_ZC_LEN`); the peer, reading as it comes, receives exactly that many zero bytes and then EOF
///    once the stream is dropped; the owner is dropped only at the notification, and within 5 s
///    of the peer having read everything.
#[test]
fn four_gib_bytes_sends_clamped_count() {
    const LEN: usize = 1 << 32;
    bounded(Duration::from_secs(120), || {
        timer_runtime().block_on(async {
            let (client, peer) = plain_pair();
            // Room for the whole 4 MiB in the send queue, so the count is the cap and not the
            // queue's space (`net.core.wmem_max` may clamp this; then only `n <= MAX_ZC_LEN`).
            let sock = socket2::SockRef::from(&client);
            sock.set_send_buffer_size(16 * MIB).unwrap();
            let sndbuf = sock.send_buffer_size().unwrap();
            let client = TcpStream::from_std(client).unwrap();
            let dropped = Arc::new(AtomicBool::new(false));
            let bytes = Bytes::from_owner(ZeroMap::new(LEN, dropped.clone()));
            assert_eq!(bytes.len(), LEN);
            monoio::reset_driver_stats();

            let rx = count_to_eof_on_thread(peer, MIB);
            let start = Instant::now();
            let res = monoio::time::timeout(Duration::from_secs(60), client.write_bytes_zc(bytes))
                .await
                .expect("the 4 GiB send did not resolve within 60 s");
            let took = start.elapsed();
            let s = monoio::driver_stats();
            let n = match res {
                Ok(n) => n,
                Err(ref e) => panic!("4 GiB send failed: {e:?}"),
            };
            if sndbuf >= 2 * MAX_ZC_LEN {
                assert_eq!(n, MAX_ZC_LEN, "SO_SNDBUF = {sndbuf}");
            } else {
                assert!(n > 0 && n <= MAX_ZC_LEN, "n = {n}, SO_SNDBUF = {sndbuf}");
                eprintln!("SO_SNDBUF = {sndbuf} (wmem_max): only n <= MAX_ZC_LEN checked");
            }
            assert_eq!(s.zc_sends, 1, "{s:?}");
            assert!(
                !dropped.load(Ordering::SeqCst) || s.zc_notifs == 1,
                "owner dropped before the notification: {s:?}"
            );
            drop(client);

            // The runtime keeps ticking while the peer drains: the notification and the
            // socket's close go through the ring. Every tick checks that the owner never goes
            // before the notification (which comes also for a send that failed with `ENOMEM`).
            let mut got = None;
            let mut early = None;
            let done = wait_until(Duration::from_secs(60), || {
                let s = monoio::driver_stats();
                if dropped.load(Ordering::SeqCst) && s.zc_notifs == 0 {
                    early.get_or_insert(format!("{s:?}"));
                }
                got = got.take().or_else(|| rx.try_recv().ok());
                got.is_some()
            })
            .await;
            assert!(done, "the peer did not reach EOF within 60 s (n = {n})");
            let (received, zero, eof) = got.unwrap();
            assert!(
                eof,
                "no EOF after the stream drop (received {received} of {n})"
            );
            assert_eq!(received, n, "the peer received a different count");
            assert!(zero, "the first MiB received is not all zero");

            let ok = wait_until(Duration::from_secs(5), || {
                let s = monoio::driver_stats();
                if dropped.load(Ordering::SeqCst) && s.zc_notifs == 0 {
                    early.get_or_insert(format!("{s:?}"));
                }
                dropped.load(Ordering::SeqCst) && s.zc_notifs == 1
            })
            .await;
            assert_eq!(early, None, "owner dropped before the notification");
            let s = monoio::driver_stats();
            assert!(
                ok,
                "owner not dropped within 5 s of the peer's EOF: dropped={} {s:?}",
                dropped.load(Ordering::SeqCst)
            );
            assert_eq!((s.zc_sends, s.zc_notifs), (1, 1), "{s:?}");
            eprintln!(
                "four_gib_bytes_sends_clamped_count: {res:?} (MAX_ZC_LEN = {MAX_ZC_LEN}), \
                 send took {took:?}, total {:?}",
                start.elapsed()
            );
        })
    });
}

/// 10. The socket closes promptly once the last op that holds it is gone, on a runtime that is
///     alive but idle (#1389). A `write_bytes_zc` A finishes with `n` bytes queued (64 KiB send
///     buffer, the peer's 4 KiB receive buffer, the peer does not read), a second one B waits
///     for space; the stream is dropped and B cancelled: by `cancel()` (it resolves to
///     `ECANCELED`) or by dropping its future (`drop_b`). Only A's queued bytes
///     still pin the op data, and with it the fd. The runtime then only ticks a 10 ms timer
///     while the peer reads to EOF: once the notifications came and the owner was dropped, the
///     fd is closed (no `/proc/self/fd` link to its inode) and the peer sees EOF, both within
///     1 s, not at the end of `block_on`. Run at both page layouts (see 6a): at 0xce0 each
///     segment straddles pages and the notification comes seconds after the reader started.
fn close_after_cancelled_send(page_offset: usize, drop_b: bool) {
    const BOUND: Duration = Duration::from_secs(1);
    bounded(Duration::from_secs(40), move || {
        timer_runtime().block_on(async move {
            let (client, peer) = slow_pair(64 * 1024);
            let ino = socket_inode(client.as_raw_fd());
            let client = TcpStream::from_std(client).unwrap();
            let data = payload(MIB);
            let (bytes, dropped, _) = tracked_at(&data, page_offset);

            let n = client.write_bytes_zc(bytes.clone()).await.unwrap();
            assert!(n > 0 && n < data.len(), "n = {n}");
            let mut b = client.write_bytes_zc(bytes);
            hold_for(Duration::from_millis(100), || {
                if (&mut b).now_or_never().is_some() {
                    return Err("the second send completed on a full socket".into());
                }
                Ok(())
            })
            .await
            .unwrap();
            drop(client);
            let res = if drop_b {
                // The future's drop cancels the send; its result is never seen.
                drop(b);
                None
            } else {
                b.cancel();
                let res = monoio::time::timeout(Duration::from_secs(3), &mut b)
                    .await
                    .expect("the cancelled send did not resolve within 3 s");
                drop(b);
                Some(res)
            };
            let sent = match res {
                Some(Err(ref e)) => {
                    assert_eq!(e.raw_os_error(), Some(libc::ECANCELED), "{e:?}");
                    0
                }
                Some(Ok(k)) => k,
                // Unknown: whatever B put on the wire is a prefix of the payload (checked below).
                None => usize::MAX,
            };
            assert!(!dropped.load(Ordering::SeqCst));
            assert_eq!(fd_links_to(ino), 1, "fd closed while A's bytes are queued");

            let (tx, rx) = mpsc::channel();
            let reader = read_to_eof_on_thread(peer, Duration::ZERO);
            std::thread::spawn(move || {
                let r = reader.recv();
                let _ = tx.send((r, Instant::now()));
            });
            let start = Instant::now();
            let ok = wait_until(Duration::from_secs(20), || dropped.load(Ordering::SeqCst)).await;
            let notified = Instant::now();
            assert!(ok, "owner not dropped 20 s after the reader started");
            let closed = wait_until(Duration::from_secs(5), || fd_links_to(ino) == 0).await;
            let closed_after = notified.elapsed();
            assert!(closed, "fd still open 5 s after the last notification");
            // The runtime stays alive (ticking) until the peer's result is in.
            let mut got = None;
            wait_until(Duration::from_secs(12), || {
                got = got.take().or_else(|| rx.try_recv().ok());
                got.is_some()
            })
            .await;
            let (peer_res, eof_at) = got.expect("no result from the peer");
            let (received, eof) = peer_res.unwrap();
            let eof_after = eof_at.saturating_duration_since(notified);
            eprintln!(
                "close_after_cancelled_send({page_offset:#x}): n = {n}, drop_b = {drop_b}, B: {res:?}, \
                 owner dropped {:?} after the reader started, fd closed {closed_after:?} and \
                 EOF {eof_after:?} after that",
                notified - start,
            );
            assert!(closed_after < BOUND, "fd closed {closed_after:?} after the notification");
            assert!(eof, "no EOF: the socket was not closed before the peer's read timeout");
            assert!(eof_after < BOUND, "EOF {eof_after:?} after the notification");
            assert!(received.len() >= n, "{} < {n}", received.len());
            if sent != usize::MAX {
                assert_eq!(received.len(), n + sent);
            }
            assert_eq!(received[..n], data[..n]);
            assert_eq!(received[n..], data[..received.len() - n]);
        })
    });
}

/// 10 at page offset 0x10, where glibc puts an mmapped 1 MiB block; B by `cancel()`.
#[test]
fn close_after_cancelled_send_mmapped() {
    close_after_cancelled_send(0x10, false);
}

/// 10 at page offset 0xce0 (#1383's heap block): each segment straddles pages, as in #1389;
/// B by `cancel()`.
#[test]
fn close_after_cancelled_send_straddling() {
    close_after_cancelled_send(0xce0, false);
}

/// 10 at page offset 0x10; B cancelled by dropping its future.
#[test]
fn close_after_dropped_send_mmapped() {
    close_after_cancelled_send(0x10, true);
}

/// 10 at page offset 0xce0; B cancelled by dropping its future.
#[test]
fn close_after_dropped_send_straddling() {
    close_after_cancelled_send(0xce0, true);
}

// ---------------------------------------------------------------------------------------------
// STIER-FIXED: `TcpStream::write_fixed_zc`, the same `Send` SEND_ZC of a registered buffer
// (`FrozenFixedBuf`, sent with its `buf_index`). The invariant: the buffer goes back to its pool
// (`stats().in_use` drops) only after the notification CQE, also when the future and every
// clone the caller held are gone right after the submission; the bytes arrive intact.

/// A pool of `count` buffers of `size` bytes on the current ring. The pages are pinned and count
/// against `RLIMIT_MEMLOCK`: `ENOMEM` means the limit is too small for these tests.
fn fixed_pool(count: u16, size: usize) -> FixedBufPool {
    FixedBufPool::new(count, size)
        .unwrap_or_else(|e| panic!("FixedBufPool::new({count}, {size}): {e}"))
}

/// A buffer of `pool` holding `data`, frozen.
fn frozen_with(pool: &FixedBufPool, data: &[u8]) -> FrozenFixedBuf {
    let mut buf = pool.get().expect("pool empty");
    buf.extend_from_slice(data);
    assert_eq!(buf.len(), data.len());
    buf.freeze()
}

/// The check run at every tick: the pool may have its buffer back (`in_use == 0`) only once the
/// notification came. Records the first violation in `early`.
fn check_not_early(pool: &FixedBufPool, early: &mut Option<String>) {
    let s = monoio::driver_stats();
    let in_use = pool.stats().in_use;
    if in_use == 0 && s.zc_notifs == 0 {
        early.get_or_insert(format!("in_use = 0 before the notification: {s:?}"));
    }
}

/// 11. `write_fixed_zc` of a slice of a registered buffer (bytes 1000..41000 of a 64 KiB buffer
///     filled with a pattern): one `SEND_ZC`, the peer reads exactly those 40 000 bytes, and the
///     buffer goes back to the pool (`in_use` 0) after the notification, once the test dropped
///     its own view too.
#[monoio::test(timer_enabled = true)]
async fn write_fixed_zc_sends_a_slice() {
    const SIZE: usize = 64 * 1024;
    const START: usize = 1000;
    const LEN: usize = 40_000;
    let pool = fixed_pool(4, SIZE);
    let (client, mut server) = tcp_pair().await;
    let data = payload(SIZE);
    let frozen = frozen_with(&pool, &data);
    assert_eq!(pool.stats().in_use, 1);
    assert!(pool.is_on_current_ring());
    monoio::reset_driver_stats();

    let slice = frozen.slice_ref(START..START + LEN);
    assert_eq!(slice.buf_index(), frozen.buf_index());
    assert_eq!(&slice[..], &data[START..START + LEN]);
    let n = monoio::time::timeout(Duration::from_secs(5), client.write_fixed_zc(slice))
        .await
        .expect("write_fixed_zc did not resolve within 5 s")
        .unwrap();
    assert_eq!(n, LEN, "40 000 bytes fit the loopback send buffer");
    let s = monoio::driver_stats();
    assert_eq!(s.zc_sends, 1, "{s:?}");
    // The test's view keeps the buffer out of the pool, whatever the kernel does.
    assert_eq!(pool.stats().in_use, 1);

    let received = monoio::time::timeout(Duration::from_secs(5), read_n(&mut server, LEN))
        .await
        .expect("the peer did not read 40 000 bytes within 5 s");
    assert!(
        received[..] == data[START..START + LEN],
        "the peer received other bytes than the slice"
    );

    let mut early = None;
    let notified = wait_until(Duration::from_secs(5), || {
        check_not_early(&pool, &mut early);
        monoio::driver_stats().zc_notifs == 1
    })
    .await;
    assert!(notified, "no notification: {:?}", monoio::driver_stats());
    // Only the test's view holds the buffer now.
    assert_eq!(frozen.ref_count(), 1, "{frozen:?}");
    assert_eq!(pool.stats().in_use, 1);
    drop(frozen);
    let ok = wait_until(Duration::from_secs(5), || {
        check_not_early(&pool, &mut early);
        pool.stats().in_use == 0
    })
    .await;
    assert_eq!(early, None);
    let s = monoio::driver_stats();
    assert!(ok, "buffer not back in the pool: {:?} {s:?}", pool.stats());
    assert_eq!((s.zc_sends, s.zc_notifs), (1, 1), "{s:?}");
}

/// 12. The runtime alone keeps the registered buffer: a 256 KiB `write_fixed_zc` to a peer that
///     does not read (the bytes stay queued and pin the buffer), then the future, the stream and
///     every view the test held are dropped right after the call. `in_use` stays 1 and no
///     notification comes while the peer does not read; once it reads to EOF, the notification
///     comes and only then the buffer is back (`in_use` 0); the peer receives the bytes intact
///     (all 256 KiB when the send buffer holds them, else a prefix) and EOF.
#[monoio::test(timer_enabled = true)]
async fn write_fixed_zc_holds_the_buffer_until_notification() {
    const SIZE: usize = 256 * 1024;
    let pool = fixed_pool(2, SIZE);
    let (client, peer) = slow_pair(8 * MIB as i32);
    let sndbuf = socket2::SockRef::from(&client).send_buffer_size().unwrap();
    let client = TcpStream::from_std(client).unwrap();
    let data = payload(SIZE);
    let frozen = frozen_with(&pool, &data);
    let extra = frozen.clone();
    assert_eq!(frozen.ref_count(), 2);
    monoio::reset_driver_stats();

    let fut = client.write_fixed_zc(frozen);
    drop(fut);
    drop(client);
    drop(extra);
    assert_eq!(pool.stats().in_use, 1, "the runtime holds the buffer");

    hold_for(Duration::from_millis(200), || {
        let s = monoio::driver_stats();
        let in_use = pool.stats().in_use;
        if in_use != 1 || s.zc_notifs != 0 {
            return Err(format!(
                "released while the peer does not read: in_use = {in_use} {s:?}"
            ));
        }
        Ok(())
    })
    .await
    .unwrap();
    assert_eq!(monoio::driver_stats().zc_sends, 1);

    let rx = read_to_eof_on_thread(peer, Duration::ZERO);
    let mut early = None;
    let ok = wait_until(Duration::from_secs(10), || {
        check_not_early(&pool, &mut early);
        pool.stats().in_use == 0
    })
    .await;
    assert_eq!(early, None);
    let s = monoio::driver_stats();
    assert!(
        ok,
        "buffer not back after the peer read: {:?} {s:?}",
        pool.stats()
    );
    assert_eq!((s.zc_sends, s.zc_notifs), (1, 1), "{s:?}");

    // The runtime keeps ticking while the peer reads to EOF (the socket's close may go through
    // the ring).
    let mut got = None;
    let done = wait_until(Duration::from_secs(10), || {
        got = got.take().or_else(|| rx.try_recv().ok());
        got.is_some()
    })
    .await;
    assert!(
        done,
        "the peer saw no EOF within 10 s: the socket was not closed"
    );
    let (received, eof) = got.unwrap();
    assert!(eof, "the socket was not closed after the notification");
    assert!(!received.is_empty());
    if sndbuf >= 2 * SIZE {
        assert_eq!(received.len(), SIZE, "SO_SNDBUF = {sndbuf}");
    }
    assert!(
        received[..] == data[..received.len()],
        "not a prefix of the buffer"
    );
    eprintln!(
        "write_fixed_zc_holds_the_buffer_until_notification: received {} of {SIZE}, SO_SNDBUF = {sndbuf}",
        received.len()
    );
}

/// 13. `FixedBufPool::is_on_current_ring`: true inside the runtime that made the pool; false
///     outside any runtime; false inside a second runtime built on the same thread while the
///     first one is still alive (kept alive on purpose: the answer must come from the ring
///     identity, not from the first runtime being gone); true again back in the first runtime.
#[test]
fn fixed_pool_is_on_current_ring() {
    bounded(Duration::from_secs(30), || {
        let mut first = timer_runtime();
        let pool = first.block_on(async {
            let pool = fixed_pool(2, 4096);
            assert!(pool.is_on_current_ring(), "inside the runtime that made it");
            pool
        });
        assert!(!pool.is_on_current_ring(), "outside any runtime");

        let mut second = timer_runtime();
        second.block_on(async {
            assert!(
                !pool.is_on_current_ring(),
                "inside a second runtime on the same thread"
            );
            // A pool made here is on this ring, and the first one still is not.
            let own = fixed_pool(1, 4096);
            assert!(own.is_on_current_ring());
            assert!(!pool.is_on_current_ring());
        });
        assert!(
            !pool.is_on_current_ring(),
            "outside any runtime, after the second"
        );

        first.block_on(async {
            assert!(
                pool.is_on_current_ring(),
                "back in the runtime that made it"
            );
        });
        drop(second);
        drop(pool);
        drop(first);
    });
}
