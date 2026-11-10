//! `monoio::io::AsyncFd`: readiness of an fd the caller owns (here: one end of a nonblocking
//! `std` Unix socket pair), on the readiness core of `driver/readiness.rs`.

use std::{
    future::poll_fn,
    io::{self, Read, Write},
    os::{fd::AsRawFd, unix::net::UnixStream},
    time::Duration,
};

use monoio::{
    io::{AsyncFd, Interest, Ready},
    time::{sleep, timeout},
};

const SHORT: Duration = Duration::from_millis(50);
const LONG: Duration = Duration::from_secs(5);

fn pair() -> (UnixStream, UnixStream) {
    let (a, b) = UnixStream::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    (a, b)
}

/// Read everything queued; the count (`WouldBlock` ends it).
fn drain(s: &UnixStream) -> io::Result<usize> {
    let mut total = 0;
    let mut buf = [0u8; 256];
    loop {
        match (&*s).read(&mut buf) {
            Ok(0) => return Ok(total),
            Ok(n) => total += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && total > 0 => return Ok(total),
            Err(e) => return Err(e),
        }
    }
}

/// `readable()` does not resolve within `SHORT`.
async fn assert_not_readable(fd: &AsyncFd<UnixStream>) {
    assert!(
        timeout(SHORT, fd.readable()).await.is_err(),
        "readable without data"
    );
}

#[monoio::test(timer_enabled = true)]
async fn readable_waits_for_peer() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    // A fresh `AsyncFd`: `readable()` waits for the kernel (tokio semantics).
    assert_not_readable(&a).await;
    b.write_all(b"hi").unwrap();
    let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
    assert!(guard.ready().is_readable());
    let mut buf = [0u8; 8];
    let n = guard
        .try_io(|fd| fd.get_ref().read(&mut buf))
        .unwrap()
        .unwrap();
    assert_eq!(&buf[..n], b"hi");
}

#[monoio::test(timer_enabled = true)]
async fn poll_ready_fresh_is_optimistic() {
    let (a, _b) = pair();
    let a = AsyncFd::new(a).unwrap();
    // The dedicated-slot polls take the initial bits as set: the first syscall is tried.
    let g = poll_fn(|cx| a.poll_read_ready(cx)).await.unwrap();
    assert!(g.ready().is_readable());
    drop(g);
    let g = poll_fn(|cx| a.poll_write_ready(cx)).await.unwrap();
    assert!(g.ready().is_writable());
    drop(g);
    let g = timeout(LONG, a.writable()).await.unwrap().unwrap();
    assert!(g.ready().is_writable());
}

#[monoio::test(timer_enabled = true)]
async fn unassumed_waits_and_assume_ready_is_real() {
    let (a, mut b) = pair();
    let a = AsyncFd::new_unassumed(a).unwrap();
    // Nothing assumed: `poll_read_ready` waits for the kernel too, `try_io` sees nothing.
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(a.poll_read_ready(&mut cx).is_pending());
    assert_eq!(
        a.try_io(Interest::READABLE, |_| Ok(())).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    b.write_all(b"x").unwrap();
    let g = timeout(LONG, a.readable()).await.unwrap().unwrap();
    assert!(g.ready().is_readable());
    drop(g);

    // `assume_ready` makes the bits real: `readable()` resolves at once, and a clear removes it.
    let (c, _d) = pair();
    let c = AsyncFd::new_unassumed(c).unwrap();
    c.assume_ready(Ready::READABLE | Ready::WRITABLE);
    let mut g = timeout(LONG, c.readable()).await.unwrap().unwrap();
    g.clear_ready();
    assert_not_readable(&c).await;
}

#[monoio::test(timer_enabled = true)]
async fn clear_ready_waits_again() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    for round in 0..3u8 {
        b.write_all(&[round]).unwrap();
        let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
        assert_eq!(drain(guard.get_inner()).unwrap(), 1);
        guard.clear_ready();
        assert!(guard.ready().is_empty());
        assert_not_readable(&a).await;
    }
}

#[monoio::test(timer_enabled = true)]
async fn retained_readiness_stays() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    b.write_all(b"x").unwrap();
    let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
    guard.retain_ready();
    drop(guard);
    // Not cleared: resolves at once.
    let _ = timeout(SHORT, a.readable()).await.unwrap().unwrap();
}

#[monoio::test(timer_enabled = true)]
async fn try_io_would_block_clears() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    b.write_all(b"abc").unwrap();
    let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
    assert_eq!(guard.try_io(|fd| drain(fd.get_ref())).unwrap().unwrap(), 3);
    // Nothing left: `WouldBlock` → `TryIoError`, readiness cleared.
    let mut buf = [0u8; 8];
    assert!(guard.try_io(|fd| fd.get_ref().read(&mut buf)).is_err());
    assert!(guard.ready().is_empty());
    assert_not_readable(&a).await;

    // `AsyncFd::try_io` too: `WouldBlock` without calling `f` once cleared.
    let mut called = false;
    let r = a.try_io(Interest::READABLE, |_| {
        called = true;
        Ok(())
    });
    assert_eq!(r.unwrap_err().kind(), io::ErrorKind::WouldBlock);
    assert!(!called);
}

#[monoio::test(timer_enabled = true)]
async fn clear_ready_matching_keeps_rest() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    b.write_all(b"x").unwrap();
    let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
    assert!(guard.ready().is_readable());
    // Another bit: READABLE stays, in the guard and in the cache.
    guard.clear_ready_matching(Ready::WRITABLE);
    assert!(guard.ready().is_readable());
    let _ = timeout(SHORT, a.readable()).await.unwrap().unwrap();
    guard.clear_ready_matching(Ready::READABLE);
    assert!(guard.ready().is_empty());
    drop(guard);
    // Data still queued but READABLE cleared: waits for the next event.
    assert_not_readable(&a).await;
    b.write_all(b"y").unwrap();
    let _ = timeout(LONG, a.readable()).await.unwrap().unwrap();
}

#[monoio::test(timer_enabled = true)]
async fn two_readable_waiters_both_woken() {
    // Two tasks (two wakers): a last-poller-wins slot would leave one of them asleep.
    use std::{cell::Cell, rc::Rc};
    let (a, mut b) = pair();
    let a = Rc::new(AsyncFd::new(a).unwrap());
    let woken = Rc::new(Cell::new(0u32));
    for _ in 0..2 {
        let (a, woken) = (a.clone(), woken.clone());
        monoio::spawn(async move {
            let g = a.readable().await.unwrap();
            assert!(g.ready().is_readable());
            woken.set(woken.get() + 1);
        });
    }
    // Let both tasks register before the write.
    sleep(SHORT).await;
    assert_eq!(woken.get(), 0, "no data yet");
    b.write_all(b"z").unwrap();
    timeout(LONG, async {
        while woken.get() < 2 {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("both waiters woken");
}

#[monoio::test(timer_enabled = true)]
async fn ready_dropped_in_select_then_works() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    for round in 0..20u8 {
        monoio::select! {
            r = a.ready(Interest::READABLE) => panic!("no data yet: {:?}", r.map(|g| g.ready())),
            _ = sleep(Duration::from_millis(2)) => {}
        }
        b.write_all(&[round]).unwrap();
        let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
        assert_eq!(drain(guard.get_inner()).unwrap(), 1);
        guard.clear_ready();
    }
}

#[monoio::test(timer_enabled = true)]
async fn async_io_retries_until_data() {
    let (a, mut b) = pair();
    let mut a = AsyncFd::new(a).unwrap();
    let writer = async {
        sleep(SHORT).await;
        b.write_all(b"data").unwrap();
    };
    let reader = async {
        let mut buf = [0u8; 8];
        let n = a
            .async_io_mut(Interest::READABLE, |s| s.read(&mut buf))
            .await
            .unwrap();
        buf[..n].to_vec()
    };
    let (got, ()) = timeout(LONG, async { monoio::join!(reader, writer) })
        .await
        .unwrap();
    assert_eq!(got, b"data");
}

/// The peer sees EOF once `s` is really closed (no poll left holding the socket).
async fn peer_sees_eof(peer: UnixStream) {
    let peer = AsyncFd::new(peer).unwrap();
    let eof = async {
        loop {
            let mut guard = peer.readable().await.unwrap();
            let mut buf = [0u8; 16];
            match guard.try_io(|fd| fd.get_ref().read(&mut buf)) {
                Ok(Ok(0)) => return,
                Ok(Ok(_)) => {}
                Ok(Err(e)) => panic!("{e}"),
                Err(_would_block) => {}
            }
        }
    };
    timeout(LONG, eof).await.expect("peer saw EOF");
}

#[monoio::test(timer_enabled = true)]
async fn into_inner_cancels_poll_and_fd_is_reusable() {
    let (a, b) = pair();
    let a = AsyncFd::new(a).unwrap();
    // Arm the read poll.
    assert_not_readable(&a).await;
    let a = a.into_inner();
    let old = a.as_raw_fd();
    drop(a);
    peer_sees_eof(b).await;

    // A new socket, most likely on the same fd number (other tests run in parallel): no
    // stale event from the old poll, and readiness works on it.
    let (c, d) = pair();
    let (x, mut y) = if d.as_raw_fd() == old { (d, c) } else { (c, d) };
    let x = AsyncFd::new(x).unwrap();
    assert_not_readable(&x).await;
    y.write_all(b"q").unwrap();
    let mut guard = timeout(LONG, x.readable()).await.unwrap().unwrap();
    assert_eq!(drain(guard.get_inner()).unwrap(), 1);
    guard.clear_ready();
    assert_not_readable(&x).await;
}

#[monoio::test(timer_enabled = true)]
async fn drop_with_armed_poll_closes() {
    let (a, b) = pair();
    let a = AsyncFd::new(a).unwrap();
    {
        let mut wait = Box::pin(a.readable());
        assert!(timeout(SHORT, &mut wait).await.is_err());
        // Dropped while pending: only its waker goes.
    }
    drop(a);
    peer_sees_eof(b).await;
}

#[monoio::test(timer_enabled = true)]
async fn constructors_and_accessors() {
    let (a, _b) = pair();
    let fd = a.as_raw_fd();
    let mut a = AsyncFd::try_with_interest(a, Interest::READABLE).unwrap();
    assert_eq!(a.as_raw_fd(), fd);
    assert_eq!(a.get_ref().as_raw_fd(), fd);
    assert_eq!(a.get_mut().as_raw_fd(), fd);
    let mut guard = timeout(LONG, a.writable_mut()).await.unwrap().unwrap();
    assert_eq!(guard.get_inner_mut().as_raw_fd(), fd);
    assert_eq!(guard.get_mut().as_raw_fd(), fd);
    drop(guard);
    let a = AsyncFd::try_new(a.into_inner()).unwrap();
    let a = AsyncFd::with_interest(a.into_inner(), Interest::WRITABLE).unwrap();
    assert!(format!("{a:?}").starts_with("AsyncFd"));
    assert_eq!(a.into_inner().as_raw_fd(), fd);
}

#[monoio::test(timer_enabled = true)]
async fn clear_readiness_skips_newer_event() {
    let (a, mut b) = pair();
    let a = AsyncFd::new(a).unwrap();
    b.write_all(b"x").unwrap();
    let mut guard = timeout(LONG, a.readable()).await.unwrap().unwrap();
    let stale = guard.ready();
    assert_eq!(drain(guard.get_inner()).unwrap(), 1);
    guard.clear_ready();
    // A new event, folded by this wait.
    b.write_all(b"y").unwrap();
    let fresh = timeout(LONG, a.readable()).await.unwrap().unwrap().ready();
    // A clear with what was seen before that event is skipped: the event stays.
    a.clear_readiness(stale);
    let _ = timeout(SHORT, a.readable()).await.unwrap().unwrap();
    // With the current one it clears.
    assert_eq!(drain(a.get_ref()).unwrap(), 1);
    a.clear_readiness(fresh);
    assert_not_readable(&a).await;
}
