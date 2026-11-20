//! Readiness mode (M1): `poll_read_ready` / `poll_write_ready` / `clear_readiness` fed by a
//! multishot `IORING_OP_POLL_ADD`, and `try_recv_uninit`, on `TcpStream`, `UnixStream`, their
//! owned halves and `UdpSocket`; and the tokio-shaped `ready(Interest)` / `readable()` /
//! `writable()` (a waiter list) / `try_io` on top of the same cache.
//!
//! The pattern under test is tokio's: poll readiness, make the syscall on the caller's own
//! memory, clear readiness on `WouldBlock`. No ring op ever holds the caller's buffer.

use std::{
    cell::Cell,
    future::{poll_fn, Future},
    io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use monoio::{
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, Interest, Ready, Splitable},
    net::{
        tcp::{TcpOwnedReadHalf, TcpOwnedWriteHalf},
        udp::UdpSocket,
        unix::{UnixOwnedReadHalf, UnixOwnedWriteHalf},
        TcpListener, TcpStream, UnixStream,
    },
    time::{sleep, timeout},
    uring::libc,
};

// ---- helpers ----

/// The read side of the readiness API.
trait Rd {
    fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>>;
    fn clear_readiness(&self, ready: Ready);
    fn try_recv_uninit(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize>;
}

/// The write side of the readiness API.
trait Wr {
    fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>>;
    fn clear_readiness(&self, ready: Ready);
    fn try_send(&self, buf: &[u8]) -> io::Result<usize>;
}

macro_rules! impl_rd {
    ($($ty:ty),*) => {$(
        impl Rd for $ty {
            fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
                <$ty>::poll_read_ready(self, cx)
            }
            fn clear_readiness(&self, ready: Ready) {
                <$ty>::clear_readiness(self, ready)
            }
            fn try_recv_uninit(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
                <$ty>::try_recv_uninit(self, buf)
            }
        }
    )*};
}

macro_rules! impl_wr {
    ($($ty:ty),*) => {$(
        impl Wr for $ty {
            fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
                <$ty>::poll_write_ready(self, cx)
            }
            fn clear_readiness(&self, ready: Ready) {
                <$ty>::clear_readiness(self, ready)
            }
            fn try_send(&self, buf: &[u8]) -> io::Result<usize> {
                <$ty>::try_send(self, buf)
            }
        }
    )*};
}

impl_rd!(TcpStream, UnixStream, TcpOwnedReadHalf, UnixOwnedReadHalf);
impl_wr!(TcpStream, UnixStream, TcpOwnedWriteHalf, UnixOwnedWriteHalf);

async fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (client, accepted) = monoio::join!(TcpStream::connect(addr), listener.accept());
    (client.unwrap(), accepted.unwrap().0)
}

fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    Pin::new(fut).poll(&mut Context::from_waker(Waker::noop()))
}

fn would_block<T>(res: &io::Result<T>) -> bool {
    matches!(res, Err(e) if e.kind() == io::ErrorKind::WouldBlock)
}

/// One readiness-mode receive into the spare capacity of `buf` (tokio's `poll_read` shape):
/// the kernel writes straight into `buf`. Returns the bytes appended (0 = EOF).
async fn recv_some<S: Rd>(s: &S, buf: &mut Vec<u8>) -> io::Result<usize> {
    loop {
        let ready = poll_fn(|cx| s.poll_read_ready(cx)).await?;
        let res = s.try_recv_uninit(buf.spare_capacity_mut());
        match res {
            Ok(n) => {
                // SAFETY: `try_recv_uninit` initialized the first `n` spare bytes.
                unsafe { buf.set_len(buf.len() + n) };
                return Ok(n);
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => s.clear_readiness(ready),
            Err(e) => return Err(e),
        }
    }
}

/// Readiness-mode `write_all`.
async fn send_all<S: Wr>(s: &S, mut data: &[u8]) -> io::Result<()> {
    while !data.is_empty() {
        let ready = poll_fn(|cx| s.poll_write_ready(cx)).await?;
        match s.try_send(data) {
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => s.clear_readiness(ready),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Clear the optimistic initial readiness so the next poll has to wait for the kernel.
fn drain_read<S: Rd>(s: &S) {
    let mut buf = [MaybeUninit::uninit(); 64];
    let ready = match poll_once(&mut Box::pin(poll_fn(|cx| s.poll_read_ready(cx)))) {
        Poll::Ready(r) => r.unwrap(),
        Poll::Pending => return,
    };
    assert!(would_block(&s.try_recv_uninit(&mut buf)));
    s.clear_readiness(ready);
}

fn set_buf(fd: RawFd, opt: libc::c_int, size: libc::c_int) {
    // SAFETY: `size` is a valid `int` option value.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            (&size as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as _,
        )
    };
    assert_eq!(rc, 0);
}

// ---- echo: the whole pattern, both directions, halves waiting at once ----

const ECHO_LEN: usize = 4 << 20;

/// The server echoes with readiness IO only; the client sends and receives at the same time
/// through its owned halves (a reader and a writer waiting on the same socket's readiness).
async fn echo<S, R, W>(server: S, client: S)
where
    S: Rd + Wr + AsyncWriteRent + Splitable<OwnedRead = R, OwnedWrite = W> + 'static,
    R: Rd + 'static,
    W: Wr + AsyncWriteRent + 'static,
{
    let server = monoio::spawn(async move {
        let mut server = server;
        let mut buf = Vec::with_capacity(64 << 10);
        let mut echoed = 0;
        loop {
            buf.clear();
            if recv_some(&server, &mut buf).await.unwrap() == 0 {
                break;
            }
            send_all(&server, &buf).await.unwrap();
            echoed += buf.len();
        }
        server.shutdown().await.unwrap();
        echoed
    });

    let data: Vec<u8> = (0..ECHO_LEN).map(|i| (i % 251) as u8).collect();
    let (r, mut w) = client.into_split();
    let sender = async {
        // Odd chunk sizes so the writes do not line up with the reads.
        for chunk in data.chunks(70_001) {
            send_all(&w, chunk).await.unwrap();
        }
        w.shutdown().await.unwrap();
    };
    let receiver = async {
        let mut got = Vec::with_capacity(ECHO_LEN + (64 << 10));
        loop {
            if got.spare_capacity_mut().len() < (16 << 10) {
                got.reserve(64 << 10);
            }
            if recv_some(&r, &mut got).await.unwrap() == 0 {
                break;
            }
        }
        got
    };
    let ((), got) = monoio::join!(sender, receiver);
    assert_eq!(got.len(), ECHO_LEN);
    assert!(got == data, "echoed bytes differ");
    assert_eq!(server.await.unwrap(), ECHO_LEN);
}

#[monoio::test(timer_enabled = true)]
async fn echo_tcp() {
    let (client, server) = tcp_pair().await;
    // Small buffers: many `WouldBlock`s in both directions.
    for s in [&client, &server] {
        set_buf(s.as_raw_fd(), libc::SO_SNDBUF, 16 << 10);
        set_buf(s.as_raw_fd(), libc::SO_RCVBUF, 16 << 10);
    }
    timeout(Duration::from_secs(30), echo(server, client))
        .await
        .expect("echo hung");
}

#[monoio::test(timer_enabled = true)]
async fn echo_unix() {
    let (client, server) = UnixStream::pair().unwrap();
    for s in [&client, &server] {
        set_buf(s.as_raw_fd(), libc::SO_SNDBUF, 16 << 10);
    }
    timeout(Duration::from_secs(30), echo(server, client))
        .await
        .expect("echo hung");
}

// ---- single behaviours ----

/// Optimistic start, then `Pending` until the peer writes, then the bytes land in the
/// caller's uninitialized memory.
async fn pending_until_data<S: Rd>(a: &S, b: &mut impl AsyncWriteRent) {
    // The initial readiness is a hint: readable, but nothing is there.
    let mut first = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    let ready = match poll_once(&mut first) {
        Poll::Ready(r) => r.unwrap(),
        Poll::Pending => panic!("starts readable"),
    };
    assert!(ready.is_readable());
    let mut buf = [MaybeUninit::uninit(); 16];
    assert!(would_block(&a.try_recv_uninit(&mut buf)));
    a.clear_readiness(ready);

    let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());
    sleep(Duration::from_millis(20)).await;
    assert!(poll_once(&mut wait).is_pending(), "no event yet");

    let (res, _) = b.write_all(b"hi").await;
    res.unwrap();
    let ready = timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_readable());
    let n = a.try_recv_uninit(&mut buf).unwrap();
    assert_eq!(n, 2);
    // SAFETY: two bytes were written.
    assert_eq!(
        unsafe { [buf[0].assume_init(), buf[1].assume_init()] },
        *b"hi"
    );
}

#[monoio::test(timer_enabled = true)]
async fn pending_until_data_tcp() {
    let (a, mut b) = tcp_pair().await;
    pending_until_data(&a, &mut b).await;
}

#[monoio::test(timer_enabled = true)]
async fn pending_until_data_unix() {
    let (a, mut b) = UnixStream::pair().unwrap();
    pending_until_data(&a, &mut b).await;
}

/// The peer's shutdown shows as `READ_CLOSED`, which `clear_readiness` keeps.
#[monoio::test(timer_enabled = true)]
async fn read_closed_is_sticky() {
    let (a, mut b) = tcp_pair().await;
    drain_read(&a);
    b.shutdown().await.unwrap();
    let ready = timeout(Duration::from_secs(5), poll_fn(|cx| a.poll_read_ready(cx)))
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_read_closed(), "{ready:?}");
    let mut buf = [MaybeUninit::uninit(); 16];
    assert_eq!(a.try_recv_uninit(&mut buf).unwrap(), 0, "EOF");
    a.clear_readiness(ready);
    let again = poll_once(&mut Box::pin(poll_fn(|cx| a.poll_read_ready(cx))));
    match again {
        Poll::Ready(Ok(r)) => assert!(r.is_read_closed() && !r.is_readable(), "{r:?}"),
        other => panic!("READ_CLOSED must stay: {other:?}"),
    }
}

/// A full socket buffer makes the writer wait; the peer draining it wakes the writer.
#[monoio::test(timer_enabled = true)]
async fn writable_after_peer_drains() {
    let (a, mut b) = tcp_pair().await;
    set_buf(a.as_raw_fd(), libc::SO_SNDBUF, 4 << 10);
    set_buf(b.as_raw_fd(), libc::SO_RCVBUF, 4 << 10);
    let chunk = vec![7u8; 64 << 10];
    let mut sent = 0;
    let ready = loop {
        let ready = poll_fn(|cx| a.poll_write_ready(cx)).await.unwrap();
        match a.try_send(&chunk) {
            Ok(n) => sent += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break ready,
            Err(e) => panic!("{e}"),
        }
    };
    a.clear_readiness(ready);
    let mut wait = Box::pin(poll_fn(|cx| a.poll_write_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());

    let drain = async {
        let mut got = 0;
        while got < sent {
            let (res, _) = b.read(vec![0u8; 64 << 10]).await;
            got += res.unwrap();
        }
    };
    let (ready, ()) = monoio::join!(timeout(Duration::from_secs(5), wait), drain);
    assert!(ready.unwrap().unwrap().is_writable());
    assert!(a.try_send(b"more").unwrap() > 0);
    drop(b.shutdown().await);
}

/// Dropping a stream whose read poll is armed really closes the socket: the kernel's file
/// reference held by the poll is released (the cancel goes out before the close), so the
/// peer sees EOF.
#[monoio::test(timer_enabled = true)]
async fn drop_with_armed_poll_closes() {
    let (a, mut b) = tcp_pair().await;
    drain_read(&a);
    let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());
    drop(wait);
    drop(a);
    let (res, _) = timeout(Duration::from_secs(5), b.read(vec![0u8; 16]))
        .await
        .expect("peer must see the close");
    assert_eq!(res.unwrap(), 0);
}

/// Same for a direction armed on each owned half, dropped one after the other.
#[monoio::test(timer_enabled = true)]
async fn drop_halves_with_armed_polls_closes() {
    let (a, mut b) = UnixStream::pair().unwrap();
    set_buf(a.as_raw_fd(), libc::SO_SNDBUF, 4 << 10);
    let (r, w) = a.into_split();
    drain_read(&r);
    assert!(poll_once(&mut Box::pin(poll_fn(|cx| r.poll_read_ready(cx)))).is_pending());
    // Fill the send buffer so the write poll is armed too.
    loop {
        let ready = poll_fn(|cx| w.poll_write_ready(cx)).await.unwrap();
        if would_block(&w.try_send(&[1u8; 4096])) {
            w.clear_readiness(ready);
            break;
        }
    }
    assert!(poll_once(&mut Box::pin(poll_fn(|cx| w.poll_write_ready(cx)))).is_pending());
    drop(r);
    drop(w);
    // Read everything that was queued, then EOF.
    let mut eof = false;
    for _ in 0..10_000 {
        let (res, _) = timeout(Duration::from_secs(5), b.read(vec![0u8; 64 << 10]))
            .await
            .expect("peer must see the close");
        if res.unwrap() == 0 {
            eof = true;
            break;
        }
    }
    assert!(eof);
}

/// A readiness wait is cancel safe: dropping it (here: losing a `select!`) loses no event.
#[monoio::test(timer_enabled = true)]
async fn cancel_safe_in_select() {
    let (a, mut b) = tcp_pair().await;
    drain_read(&a);
    for round in 0..20u8 {
        monoio::select! {
            r = poll_fn(|cx| a.poll_read_ready(cx)) => panic!("no data yet: {r:?}"),
            _ = sleep(Duration::from_millis(2)) => {}
        }
        let (res, _) = b.write_all(vec![round]).await;
        res.unwrap();
        let mut buf = Vec::with_capacity(16);
        let n = timeout(Duration::from_secs(5), recv_some(&a, &mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!((n, buf[0]), (1, round));
        // Consume the readiness so the next round waits again.
        let ready = poll_fn(|cx| a.poll_read_ready(cx)).await.unwrap();
        assert!(would_block(&a.try_recv_uninit(buf.spare_capacity_mut())));
        a.clear_readiness(ready);
    }
}

/// A poll the kernel ends (here: `cancel_all`, i.e. `ECANCELED`) is re-armed by the next
/// poll; the caller never sees the `ECANCELED`.
#[monoio::test(timer_enabled = true)]
async fn rearm_after_poll_ends() {
    let (a, mut b) = tcp_pair().await;
    drain_read(&a);
    let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());
    a.cancel_all().unwrap();
    sleep(Duration::from_millis(20)).await;
    // The final `ECANCELED` CQE is taken here, and a new poll is armed.
    assert!(poll_once(&mut wait).is_pending());
    let (res, _) = b.write_all(b"x").await;
    res.unwrap();
    let ready = timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_readable());
}

/// UDP: the readiness half of what quinn's `UdpPoller` / `try_io` need.
#[monoio::test(timer_enabled = true)]
async fn udp_read_ready() {
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let a_addr = a.local_addr().unwrap();

    let ready = poll_fn(|cx| a.poll_read_ready(cx)).await.unwrap();
    let mut buf = [0u8; 64];
    // SAFETY: `buf` is valid for 64 bytes.
    let n = unsafe {
        libc::recv(
            a.as_raw_fd(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            libc::MSG_DONTWAIT,
        )
    };
    assert_eq!(n, -1);
    a.clear_readiness(ready);
    let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());

    let (res, _) = b.send_to(b"dgram".to_vec(), a_addr).await;
    res.unwrap();
    let ready = timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_readable());
    // SAFETY: as above.
    let n = unsafe {
        libc::recv(
            a.as_raw_fd(),
            buf.as_mut_ptr().cast(),
            buf.len(),
            libc::MSG_DONTWAIT,
        )
    };
    assert_eq!(&buf[..n as usize], b"dgram");

    // Writable from the start (optimistic), without arming anything.
    let ready = poll_fn(|cx| a.poll_write_ready(cx)).await.unwrap();
    assert!(ready.is_writable());
}

/// One `POLL_ADD` per direction for the life of the socket, however many waits: the
/// multishot poll stays armed (no SQE per `WouldBlock`).
#[cfg(feature = "metrics")]
#[monoio::test(timer_enabled = true)]
async fn one_poll_add_for_many_waits() {
    use monoio::io_uring::opcode;

    let (a, mut b) = tcp_pair().await;
    monoio::reset_driver_stats();
    for i in 0..50u8 {
        // Clear: the next poll must wait for the kernel.
        let ready = poll_fn(|cx| a.poll_read_ready(cx)).await.unwrap();
        let mut buf = [MaybeUninit::uninit(); 16];
        if !would_block(&a.try_recv_uninit(&mut buf)) {
            continue;
        }
        a.clear_readiness(ready);
        let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
        assert!(poll_once(&mut wait).is_pending());
        let (res, _) = b.write_all(vec![i]).await;
        res.unwrap();
        timeout(Duration::from_secs(5), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.try_recv_uninit(&mut buf).unwrap(), 1);
    }
    let s = monoio::driver_stats();
    assert_eq!(s.ops_by_opcode[opcode::PollAdd::CODE as usize], 1);
}

// ---- ready(Interest) / readable() / writable() / try_io: the waiter-list API ----

/// `fut` is still pending after `ms` milliseconds (it is dropped then: cancel safe).
async fn stays_pending<F: Future>(fut: F, ms: u64)
where
    F::Output: std::fmt::Debug,
{
    if let Ok(out) = timeout(Duration::from_millis(ms), fut).await {
        panic!("must still wait, got {out:?}");
    }
}

/// A `WouldBlock` clear is tick-guarded: an event folded between the observation and the
/// clear survives a stale `clear_readiness`. Also the plain path: clear, wait, event.
#[monoio::test(timer_enabled = true)]
async fn would_block_clear_repoll_ordering() {
    let (a, mut b) = tcp_pair().await;
    let mut buf = [MaybeUninit::uninit(); 16];

    // Plain path: WouldBlock -> clear -> Pending -> peer writes -> Ready.
    let r0 = match poll_once(&mut Box::pin(poll_fn(|cx| a.poll_read_ready(cx)))) {
        Poll::Ready(r) => r.unwrap(),
        Poll::Pending => panic!("starts readable"),
    };
    assert!(would_block(&a.try_recv_uninit(&mut buf)));
    a.clear_readiness(r0);
    let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
    assert!(poll_once(&mut wait).is_pending());
    let (res, _) = b.write_all(b"1").await;
    res.unwrap();
    let old = timeout(Duration::from_secs(5), wait)
        .await
        .unwrap()
        .unwrap();
    assert!(old.is_readable());

    // Drain until WouldBlock (which clears the bits seen, at `old`'s tick).
    assert_eq!(a.try_recv_uninit(&mut buf).unwrap(), 1);
    assert!(would_block(&a.try_recv_uninit(&mut buf)));
    // New data; another poll folds its event (new tick) before the stale clear runs.
    let (res, _) = b.write_all(b"2").await;
    res.unwrap();
    let new = timeout(Duration::from_secs(5), poll_fn(|cx| a.poll_read_ready(cx)))
        .await
        .unwrap()
        .unwrap();
    assert!(new.is_readable());
    a.clear_readiness(old);
    // The newer bit survived: Ready at once (no new CQE would come to wake a waiter).
    match poll_once(&mut Box::pin(poll_fn(|cx| a.poll_read_ready(cx)))) {
        Poll::Ready(Ok(r)) => assert!(r.is_readable(), "{r:?}"),
        other => panic!("stale clear erased a newer event: {other:?}"),
    }
    assert_eq!(a.try_recv_uninit(&mut buf).unwrap(), 1);
    // SAFETY: one byte was received.
    assert_eq!(unsafe { buf[0].assume_init() }, b'2');
}

/// A multishot poll the kernel ends (no `F_MORE`: `cancel_all` ends it with `ECANCELED`) is
/// re-armed by the next wait, which submits a second `POLL_ADD` and still sees the data.
#[cfg(feature = "metrics")]
#[monoio::test(timer_enabled = true)]
async fn multishot_end_rearms() {
    use monoio::io_uring::opcode;

    let (a, mut b) = tcp_pair().await;
    monoio::reset_driver_stats();
    stays_pending(a.readable(), 30).await;
    assert_eq!(
        monoio::driver_stats().ops_by_opcode[opcode::PollAdd::CODE as usize],
        1
    );
    a.cancel_all().unwrap();
    sleep(Duration::from_millis(20)).await;
    // Folds the final `ECANCELED` CQE (not reported) and arms a new poll.
    let mut wait = Box::pin(a.readable());
    assert!(poll_once(&mut wait).is_pending());
    assert_eq!(
        monoio::driver_stats().ops_by_opcode[opcode::PollAdd::CODE as usize],
        2
    );
    let (res, _) = b.write_all(b"x").await;
    res.unwrap();
    timeout(Duration::from_secs(5), wait)
        .await
        .expect("re-armed poll must see the data")
        .unwrap();
    let mut buf = [0u8; 4];
    assert_eq!(a.try_recv(&mut buf).unwrap(), 1);
}

/// `ready()` losing a `select!` many times leaves nothing behind: a later event still wakes a
/// fresh `readable()`, and the losers' entries do not keep it from waiting again.
#[monoio::test(timer_enabled = true)]
async fn ready_cancel_safe_in_select() {
    let (a, mut b) = tcp_pair().await;
    for _ in 0..100 {
        monoio::select! {
            r = a.ready(Interest::READABLE) => panic!("no data yet: {r:?}"),
            _ = sleep(Duration::from_millis(1)) => {}
        }
    }
    let (res, _) = b.write_all(b"z").await;
    res.unwrap();
    timeout(Duration::from_secs(5), a.readable())
        .await
        .expect("event lost")
        .unwrap();
    let mut buf = [0u8; 4];
    assert_eq!(a.try_recv(&mut buf).unwrap(), 1);
    assert!(would_block(&a.try_recv(&mut buf)));
    // Cleared: waits again, then wakes again.
    for _ in 0..10 {
        monoio::select! {
            r = a.ready(Interest::READABLE) => panic!("no data yet: {r:?}"),
            _ = sleep(Duration::from_millis(1)) => {}
        }
    }
    let (res, _) = b.write_all(b"y").await;
    res.unwrap();
    timeout(Duration::from_secs(5), a.readable())
        .await
        .expect("event lost")
        .unwrap();
}

/// Two tasks waiting on `readable()` of one stream are both woken by one write: a waiter
/// list, not a single last-poller-wins slot.
#[monoio::test(timer_enabled = true)]
async fn two_waiters_both_woken() {
    let (a, mut b) = tcp_pair().await;
    let a = Rc::new(a);
    let woken = Rc::new(Cell::new(0u32));
    for _ in 0..2 {
        let (a, woken) = (a.clone(), woken.clone());
        monoio::spawn(async move {
            timeout(Duration::from_secs(5), a.readable())
                .await
                .unwrap()
                .unwrap();
            woken.set(woken.get() + 1);
        });
    }
    // Both are registered (and waiting: a fresh socket has no data).
    sleep(Duration::from_millis(30)).await;
    assert_eq!(woken.get(), 0);
    let (res, _) = b.write_all(b"!").await;
    res.unwrap();
    timeout(Duration::from_secs(5), async {
        while woken.get() < 2 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("only {} of 2 waiters woken", woken.get()));
}

/// On a fresh socket `readable()` waits for the kernel, while `poll_read_ready` takes the
/// optimistic initial bit; `writable()` resolves (the armed poll reports `POLLOUT`).
#[monoio::test(timer_enabled = true)]
async fn ready_on_fresh_socket_waits() {
    let (a, _b) = tcp_pair().await;
    stays_pending(a.readable(), 50).await;
    match poll_once(&mut Box::pin(poll_fn(|cx| a.poll_read_ready(cx)))) {
        Poll::Ready(Ok(r)) => assert!(r.is_readable(), "{r:?}"),
        other => panic!("assumed bit: {other:?}"),
    }
    stays_pending(a.ready(Interest::READABLE), 20).await;
    timeout(Duration::from_secs(5), a.writable())
        .await
        .unwrap()
        .unwrap();
    let r = timeout(Duration::from_secs(5), a.ready(Interest::WRITABLE))
        .await
        .unwrap()
        .unwrap();
    assert!(r.is_writable() && !r.is_readable(), "{r:?}");
}

/// `try_io`: on the closure's `WouldBlock` the readiness is cleared (the next `readable()`
/// waits); with nothing cached it returns `WouldBlock` without calling the closure.
#[monoio::test(timer_enabled = true)]
async fn try_io_clears_on_would_block() {
    let (a, mut b) = tcp_pair().await;
    let called = Cell::new(0u32);
    let res: io::Result<()> = a.try_io(Interest::READABLE, || {
        called.set(called.get() + 1);
        Err(io::ErrorKind::WouldBlock.into())
    });
    assert!(would_block(&res));
    assert_eq!(
        called.get(),
        1,
        "the optimistic bit lets the first attempt through"
    );
    let res: io::Result<()> = a.try_io(Interest::READABLE, || {
        called.set(called.get() + 1);
        Ok(())
    });
    assert!(would_block(&res));
    assert_eq!(called.get(), 1, "nothing cached: closure not called");
    stays_pending(a.readable(), 30).await;

    let (res, _) = b.write_all(b"io").await;
    res.unwrap();
    timeout(Duration::from_secs(5), a.readable())
        .await
        .unwrap()
        .unwrap();
    let mut buf = [0u8; 8];
    let n = a
        .try_io(Interest::READABLE, || {
            // SAFETY: `buf` is valid for `buf.len()` bytes.
            let n = unsafe {
                libc::recv(
                    a.as_raw_fd(),
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n < 0 {
                Err(io::Error::last_os_error())
            } else {
                Ok(n as usize)
            }
        })
        .unwrap();
    assert_eq!(&buf[..n], b"io");
    // `async_io` loops through the WouldBlock: waits for the next write.
    let read = a.async_io(Interest::READABLE, || a.try_recv(&mut buf));
    let write = async {
        sleep(Duration::from_millis(20)).await;
        let (res, _) = b.write_all(b"ok").await;
        res.unwrap();
    };
    let (n, ()) = monoio::join!(timeout(Duration::from_secs(5), read), write);
    assert_eq!(n.unwrap().unwrap(), 2);
}

/// Steady state: many readable()/try_recv/WouldBlock rounds cost one `POLL_ADD` for the read
/// direction; mixing in writable() adds at most the write direction's one.
#[cfg(feature = "metrics")]
#[monoio::test(timer_enabled = true)]
async fn steady_state_one_poll_add() {
    use monoio::io_uring::opcode;

    let (a, mut b) = tcp_pair().await;
    monoio::reset_driver_stats();
    let mut buf = [0u8; 16];
    for i in 0..200u32 {
        let mut wait = Box::pin(a.readable());
        assert!(poll_once(&mut wait).is_pending(), "round {i}");
        let (res, _) = b.write_all(vec![i as u8]).await;
        res.unwrap();
        timeout(Duration::from_secs(5), wait)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.try_recv(&mut buf).unwrap(), 1);
        assert!(would_block(&a.try_recv(&mut buf)));
    }
    let poll_adds = || monoio::driver_stats().ops_by_opcode[opcode::PollAdd::CODE as usize];
    assert_eq!(poll_adds(), 1);
    for i in 0..50u8 {
        timeout(Duration::from_secs(5), a.writable())
            .await
            .unwrap()
            .unwrap();
        let (res, _) = b.write_all(vec![i]).await;
        res.unwrap();
        timeout(Duration::from_secs(5), a.readable())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.try_recv(&mut buf).unwrap(), 1);
        assert!(would_block(&a.try_recv(&mut buf)));
    }
    assert!(poll_adds() <= 2, "{}", poll_adds());
}

/// `UnixStream` (and its owned halves): the ready()/readable()/writable() basic path.
#[monoio::test(timer_enabled = true)]
async fn unix_ready_basic() {
    let (a, mut b) = UnixStream::pair().unwrap();
    stays_pending(a.ready(Interest::READABLE), 30).await;
    let (res, _) = b.write_all(b"u").await;
    res.unwrap();
    let r = timeout(
        Duration::from_secs(5),
        a.ready(Interest::READABLE | Interest::WRITABLE),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(r.is_readable(), "{r:?}");
    let mut buf = [0u8; 4];
    assert_eq!(a.try_recv(&mut buf).unwrap(), 1);
    assert!(would_block(&a.try_recv(&mut buf)));

    let (r, w) = a.into_split();
    stays_pending(r.readable(), 30).await;
    timeout(Duration::from_secs(5), w.writable())
        .await
        .unwrap()
        .unwrap();
    let (res, _) = b.write_all(b"v").await;
    res.unwrap();
    let ready = timeout(Duration::from_secs(5), r.ready(Interest::READABLE))
        .await
        .unwrap()
        .unwrap();
    assert!(ready.is_readable());
    assert_eq!(
        r.try_io(Interest::READABLE, || r.try_recv(&mut buf))
            .unwrap(),
        1
    );
}

/// `UdpSocket`: readable() waits, a datagram wakes it, `try_io` with a raw `recv` reads it and
/// clears on the following `WouldBlock`.
#[monoio::test(timer_enabled = true)]
async fn udp_ready_basic() {
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let a_addr = a.local_addr().unwrap();
    let mut buf = [0u8; 64];
    let recv = |buf: &mut [u8]| {
        // SAFETY: `buf` is valid for `buf.len()` bytes.
        let n = unsafe {
            libc::recv(
                a.as_raw_fd(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    };

    stays_pending(a.readable(), 30).await;
    let (res, _) = b.send_to(b"dgram".to_vec(), a_addr).await;
    res.unwrap();
    let r = timeout(Duration::from_secs(5), a.ready(Interest::READABLE))
        .await
        .unwrap()
        .unwrap();
    assert!(r.is_readable());
    let n = a.try_io(Interest::READABLE, || recv(&mut buf)).unwrap();
    assert_eq!(&buf[..n], b"dgram");
    assert!(would_block(
        &a.try_io(Interest::READABLE, || recv(&mut buf))
    ));
    stays_pending(a.readable(), 30).await;
    timeout(Duration::from_secs(5), a.writable())
        .await
        .unwrap()
        .unwrap();
}

// ---- cached bits must not hide queued events (issue #73) ----

/// `ready(READABLE)` while `READABLE` stays cached (the data is never read, so no `WouldBlock`
/// ever clears it), after the peer closed: the loop must see `READ_CLOSED` and end. The
/// kernel's HUP event sits queued in the armed poll's slot; a `ready()` that answers from the
/// cached bits without folding the queued events spins on `READABLE` forever.
async fn cached_readable_sees_close<R, F, W>(ready: R, mut peer: W)
where
    R: Fn() -> F,
    F: Future<Output = io::Result<Ready>>,
    W: AsyncWriteRent,
{
    // A fresh socket: `ready()` ignores the assumed bit and arms the poll, which waits for
    // the kernel (armed before the peer writes or closes).
    let mut wait = Box::pin(ready());
    assert!(poll_once(&mut wait).is_pending(), "fresh socket must wait");
    sleep(Duration::from_millis(10)).await;
    let (res, _) = peer.write_all(b"data").await;
    res.unwrap();
    let r = timeout(Duration::from_secs(5), wait)
        .await
        .expect("data must wake ready()")
        .unwrap();
    assert!(r.is_readable() && !r.is_read_closed(), "{r:?}");
    // The close: its event is queued behind the cached READABLE.
    drop(peer);

    let start = std::time::Instant::now();
    let mut rounds = 0u64;
    let spin = async {
        loop {
            let r = ready().await.unwrap();
            assert!(r.is_readable(), "the unread data keeps READABLE: {r:?}");
            if r.is_read_closed() {
                return;
            }
            rounds += 1;
            // Also bounded by wall time, should the timer not fire under the spin.
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "READ_CLOSED never seen after {rounds} cached READABLE rounds"
            );
            monoio::task::yield_now().await;
        }
    };
    if timeout(Duration::from_secs(5), spin).await.is_err() {
        panic!("READ_CLOSED never seen: ready() spun on the cached READABLE");
    }
}

#[monoio::test(timer_enabled = true)]
async fn cached_readable_spin_sees_close_tcp() {
    let (a, b) = tcp_pair().await;
    cached_readable_sees_close(|| a.ready(Interest::READABLE), b).await;
}

#[monoio::test(timer_enabled = true)]
async fn cached_readable_spin_sees_close_unix() {
    let (a, b) = UnixStream::pair().unwrap();
    cached_readable_sees_close(|| a.ready(Interest::READABLE), b).await;
}

// ---- dropped outside of `block_on` (issues #118, #119) ----

/// Drop a stream outside of `block_on` while its runtime is alive on this thread, with the read
/// poll armed (`arm`) and the fd in the fixed table (`fixed`): the peer must see EOF. The
/// cancel of the poll (and the close of the fixed slot) must reach the kernel although no
/// runtime is driving the ring.
fn drop_outside_block_on(arm: bool, fixed: bool) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut builder = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new().enable_timer();
    if fixed {
        builder = builder.with_fixed_files(8);
    }
    let mut rt = match builder.build() {
        Ok(rt) => rt,
        Err(e) if fixed && matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOSYS)) => {
            eprintln!("skipped: fixed file table unsupported: {e}");
            return;
        }
        Err(e) => panic!("{e}"),
    };
    let stream = rt.block_on(async move {
        let s = TcpStream::connect(addr).await.unwrap();
        if fixed {
            s.register_fixed().unwrap();
            assert!(s.is_fixed());
        }
        if arm {
            drain_read(&s);
            let mut wait = Box::pin(poll_fn(|cx| s.poll_read_ready(cx)));
            assert!(poll_once(&mut wait).is_pending());
            // Let the ring submit the POLL_ADD.
            sleep(Duration::from_millis(20)).await;
        }
        s
    });
    let (mut peer, _) = listener.accept().unwrap();
    // Outside of `block_on`, with the runtime alive.
    drop(stream);
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let res = std::io::Read::read(&mut peer, &mut [0u8; 16]);
    drop(rt);
    assert_eq!(
        res.expect("peer must see EOF, not a timeout"),
        0,
        "arm={arm} fixed={fixed}"
    );
}

#[test]
fn drop_outside_block_on_unarmed() {
    drop_outside_block_on(false, false);
}

#[test]
fn drop_outside_block_on_armed() {
    drop_outside_block_on(true, false);
}

#[test]
fn drop_outside_block_on_armed_fixed() {
    drop_outside_block_on(true, true);
}

/// `try_into_raw_fd` on a stream in the fixed table whose read poll was just armed (its
/// POLL_ADD names the slot and is still unsubmitted in the SQ): the slot must not be free for
/// another stream until the ring has taken the SQEs that name it, so a POLL_ADD can never
/// find it empty or holding another file. Once the ring went round, the slot is back.
/// (Issue #117.)
#[test]
fn try_into_raw_fd_keeps_slot_until_ring_ran() {
    let mut rt = match monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .with_fixed_files(8)
        .enable_timer()
        .build()
    {
        Ok(rt) => rt,
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOSYS)) => {
            eprintln!("skipped: fixed file table unsupported: {e}");
            return;
        }
        Err(e) => panic!("{e}"),
    };
    rt.block_on(async {
        let (a, _peer_a) = tcp_pair().await;
        let (b, _peer_b) = tcp_pair().await;
        let (c, _peer_c) = tcp_pair().await;
        a.register_fixed().unwrap();
        let slot = a.fixed_slot().unwrap();
        drain_read(&a);
        // Arm the poll; no park until the slot is taken by `b` below, so its POLL_ADD is
        // still in the SQ.
        let mut wait = Box::pin(poll_fn(|cx| a.poll_read_ready(cx)));
        assert!(poll_once(&mut wait).is_pending());
        drop(wait);
        let fd = a
            .try_into_raw_fd()
            .unwrap_or_else(|_| panic!("only handle"));
        b.register_fixed().unwrap();
        assert_ne!(
            b.fixed_slot().unwrap(),
            slot,
            "slot reused while a POLL_ADD naming it was unsubmitted"
        );
        // The ring takes the close and the slot goes back to the free list.
        sleep(Duration::from_millis(20)).await;
        c.register_fixed().unwrap();
        assert_eq!(
            c.fixed_slot().unwrap(),
            slot,
            "slot given back after the close"
        );
        // The fd handed out is still open and ours.
        // SAFETY: handed over by `try_into_raw_fd`: ours alone to close.
        assert_eq!(unsafe { libc::close(fd) }, 0);
    });
}
