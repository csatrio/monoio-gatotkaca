//! Readiness mode (M1): `poll_read_ready` / `poll_write_ready` / `clear_readiness` fed by a
//! multishot `IORING_OP_POLL_ADD`, and `try_recv_uninit`, on `TcpStream`, `UnixStream`, their
//! owned halves and `UdpSocket`.
//!
//! The pattern under test is tokio's: poll readiness, make the syscall on the caller's own
//! memory, clear readiness on `WouldBlock`. No ring op ever holds the caller's buffer.

use std::{
    future::{poll_fn, Future},
    io,
    mem::MaybeUninit,
    os::fd::{AsRawFd, RawFd},
    pin::Pin,
    task::{Context, Poll, Waker},
    time::Duration,
};

use monoio::{
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt, Ready, Splitable},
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
