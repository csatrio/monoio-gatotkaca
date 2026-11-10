//! `tokio::io::unix::AsyncFd` over the engine's `AsyncFd`, adapted from tokio 1.54.1's
//! `tests/io_async_fd.rs` (MIT, Copyright (c) Tokio Contributors).
//!
//! The shim has no tokio runtime yet (SH-RT): each test runs on a monoio io_uring runtime, with
//! `monoio::spawn` for `tokio::spawn`, and is bounded by a timeout. std's `UnixStream::pair` stands in
//! for nix's socketpair. Left out: the runtime-shutdown tests (`driver_shutdown_*`, no tokio runtime)
//! and `await_error_readiness_invalid_address` (needs `tokio::spawn` + raw `sendmsg`).
//!
//! Adapted where the shim differs on purpose (see `src/io/async_fd.rs`):
//! - a fresh `AsyncFd` reports `READABLE | WRITABLE` to `poll_*_ready` and `try_io` (optimistic, the
//!   first syscall is tried) until a `WouldBlock` clears it; `ready()`/`readable()`/`writable()` wait for
//!   the kernel as in tokio;
//! - readiness is only refreshed by a wait (`readable()`, `poll_*_ready`), not in the background by a
//!   reactor turn, so `try_io` after `yield_now` becomes `try_io` after a wait;
//! - nothing is registered at construction (an invalid fd registers fine), and `Interest::PRIORITY` is
//!   `ErrorKind::Unsupported`.
#![cfg(all(
    unix,
    feature = "net",
    feature = "macros",
    feature = "sync",
    feature = "time"
))]

use std::future::Future;
use std::io::{self, ErrorKind, Read, Write};
use std::os::unix::io::{AsRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::task::{Context, Waker};
use std::time::Duration;

use futures::poll;

use tokio::io::unix::{AsyncFd, AsyncFdReadyGuard};
use tokio::io::{Interest, Ready};

/// Every test is bounded by this.
const LIMIT: Duration = Duration::from_secs(10);

fn run<F: Future>(f: F) -> F::Output {
    monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(LIMIT, f)
                .await
                .expect("test timed out")
        })
}

struct TestWaker {
    inner: Arc<TestWakerInner>,
    waker: Waker,
}

#[derive(Default)]
struct TestWakerInner {
    awoken: AtomicBool,
}

impl futures::task::ArcWake for TestWakerInner {
    fn wake_by_ref(arc_self: &Arc<Self>) {
        arc_self.awoken.store(true, Ordering::SeqCst);
    }
}

impl TestWaker {
    fn new() -> Self {
        let inner: Arc<TestWakerInner> = Default::default();
        Self {
            inner: inner.clone(),
            waker: futures::task::waker(inner),
        }
    }

    fn awoken(&self) -> bool {
        self.inner.awoken.swap(false, Ordering::SeqCst)
    }

    fn context(&self) -> Context<'_> {
        Context::from_waker(&self.waker)
    }
}

fn socketpair() -> (UnixStream, UnixStream) {
    let (a, b) = UnixStream::pair().expect("socketpair");
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    (a, b)
}

fn drain(mut fd: &UnixStream, mut amt: usize) {
    let mut buf = [0u8; 512];
    while amt > 0 {
        match fd.read(&mut buf[..]) {
            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
            Ok(0) => panic!("unexpected EOF"),
            Err(e) => panic!("unexpected error: {e:?}"),
            Ok(x) => amt -= x,
        }
    }
}

fn register<T: AsRawFd>(t: T) -> AsyncFd<T> {
    // SAFETY: every fd registered here is owned by `t` and stays open while the `AsyncFd` lives.
    unsafe { AsyncFd::register(t) }.unwrap()
}

#[test]
fn initially_writable() {
    run(async {
        let (a, b) = socketpair();
        let afd_a = register(a);
        let afd_b = register(b);

        afd_a.writable().await.unwrap().clear_ready();
        afd_b.writable().await.unwrap().clear_ready();

        tokio::select! {
            biased;
            _ = tokio::time::sleep(Duration::from_millis(10)) => {},
            _ = afd_a.readable() => panic!("Unexpected readable state"),
            _ = afd_b.readable() => panic!("Unexpected readable state"),
        }
    });
}

#[test]
fn reset_readable() {
    run(async {
        let (a, mut b) = socketpair();
        let afd_a = register(a);

        let readable = afd_a.readable();
        tokio::pin!(readable);

        tokio::select! {
            _ = readable.as_mut() => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        b.write_all(b"0").unwrap();

        let mut guard = readable.await.unwrap();

        guard
            .try_io(|_| afd_a.get_ref().read(&mut [0]))
            .unwrap()
            .unwrap();

        // `a` is not readable, but the reactor still thinks it is
        // (because we have not observed a not-ready error yet)
        afd_a.readable().await.unwrap().retain_ready();

        // Explicitly clear the ready state
        guard.clear_ready();

        let readable = afd_a.readable();
        tokio::pin!(readable);

        tokio::select! {
            _ = readable.as_mut() => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        b.write_all(b"0").unwrap();

        // We can observe the new readable event
        afd_a.readable().await.unwrap().clear_ready();
    });
}

#[test]
fn reset_writable() {
    run(async {
        let (a, b) = socketpair();
        let afd_a = register(a);

        let mut guard = afd_a.writable().await.unwrap();

        // Write until we get a WouldBlock. This also clears the ready state.
        let mut bytes = 0;
        while let Ok(Ok(amt)) = guard.try_io(|_| afd_a.get_ref().write(&[0; 512][..])) {
            bytes += amt;
        }

        // Writable state should be cleared now.
        let writable = afd_a.writable();
        tokio::pin!(writable);

        tokio::select! {
            _ = writable.as_mut() => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        // Read from the other side; we should become writable now.
        drain(&b, bytes);

        let _ = writable.await.unwrap();
    });
}

#[derive(Debug)]
struct ArcFd<T>(Arc<T>);
impl<T: AsRawFd> AsRawFd for ArcFd<T> {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

#[test]
fn drop_closes() {
    run(async {
        let (a, mut b) = socketpair();
        let afd_a = register(a);
        assert_eq!(
            ErrorKind::WouldBlock,
            b.read(&mut [0]).err().unwrap().kind()
        );
        std::mem::drop(afd_a);
        assert_eq!(0, b.read(&mut [0]).unwrap());

        // into_inner does not close the fd
        let (a, mut b) = socketpair();
        let afd_a = register(a);
        let _a: UnixStream = afd_a.into_inner();
        assert_eq!(
            ErrorKind::WouldBlock,
            b.read(&mut [0]).err().unwrap().kind()
        );

        // Drop closure behavior is delegated to the inner object
        let (a, mut b) = socketpair();
        let arc_fd = Arc::new(a);
        let afd_a = register(ArcFd(arc_fd.clone()));
        std::mem::drop(afd_a);
        assert_eq!(
            ErrorKind::WouldBlock,
            b.read(&mut [0]).err().unwrap().kind()
        );
        std::mem::drop(arc_fd);
    });
}

/// Shim addition: with a poll armed, dropping the `AsyncFd` cancels it, so the socket really
/// closes (the peer sees EOF once the cancel ran).
#[test]
fn drop_with_armed_poll_closes() {
    run(async {
        let (a, b) = socketpair();
        let afd_a = register(a);
        tokio::select! {
            _ = afd_a.readable() => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }
        drop(afd_a);
        let afd_b = register(b);
        loop {
            let mut guard = afd_b.readable().await.unwrap();
            match guard.try_io(|fd| fd.get_ref().read(&mut [0; 16])) {
                Ok(Ok(0)) => break,
                Ok(r) => panic!("{r:?}"),
                Err(_would_block) => {}
            }
        }
    });
}

#[test]
fn reregister() {
    run(async {
        let (a, _b) = socketpair();
        let afd_a = register(a);
        let a = afd_a.into_inner();
        register(a);
    });
}

/// Shim addition: nothing is registered at construction, so it works outside a runtime.
#[test]
fn register_outside_runtime() {
    let (a, _b) = socketpair();
    let afd_a = register(a);
    let fd = afd_a.as_raw_fd();
    assert_eq!(std::os::unix::io::AsFd::as_fd(&afd_a).as_raw_fd(), fd);
    assert_eq!(afd_a.into_inner().as_raw_fd(), fd);
}

#[test]
fn guard_try_io() {
    run(async {
        let (a, mut b) = socketpair();
        b.write_all(b"0").unwrap();
        let afd_a = register(a);

        let mut guard = afd_a.readable().await.unwrap();

        afd_a.get_ref().read_exact(&mut [0]).unwrap();

        // Should not clear the readable state
        let _ = guard.try_io(|_| Ok(()));

        // Still readable...
        let _ = afd_a.readable().await.unwrap();

        // Should clear the readable state
        let _ = guard.try_io(|_| io::Result::<()>::Err(ErrorKind::WouldBlock.into()));

        // Assert not readable
        let readable = afd_a.readable();
        tokio::pin!(readable);

        tokio::select! {
            _ = readable.as_mut() => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        // Write something down b again and make sure we're reawoken
        b.write_all(b"0").unwrap();
        let _ = readable.await.unwrap();
    });
}

#[test]
fn try_io_readable() {
    run(async {
        let (a, mut b) = socketpair();
        let mut afd_a = register(a);

        // gk: optimistic start: the first `try_io` is tried; its `WouldBlock` clears the readiness.
        {
            let mut called = false;
            let _ = afd_a.try_io_mut(Interest::READABLE, |_| {
                called = true;
                io::Result::<()>::Err(ErrorKind::WouldBlock.into())
            });
            assert!(called, "optimistic initial readiness");
        }
        {
            let mut called = false;
            let _ = afd_a.try_io_mut(Interest::READABLE, |_| {
                called = true;
                Ok(())
            });
            assert!(
                !called,
                "closure should not have been called, since socket should not be readable"
            );
        }

        // Make `a` readable by writing to `b`.
        // gk: readiness is refreshed by a wait, not by a reactor turn (tokio: `yield_now`).
        b.write_all(&[0]).unwrap();
        afd_a.readable().await.unwrap().retain_ready();

        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::READABLE, |_| {
                called = true;
                Ok(())
            });
            assert!(
                called,
                "closure should have been called, since socket should have data available to read"
            );
        }

        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::READABLE, |_| {
                called = true;
                io::Result::<()>::Err(ErrorKind::WouldBlock.into())
            });
            assert!(
                called,
                "closure should have been called, since socket should have data available to read"
            );
        }

        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::READABLE, |_| {
                called = true;
                Ok(())
            });
            assert!(!called, "closure should not have been called, since socket readable state should have been cleared");
        }
    });
}

#[test]
fn try_io_writable() {
    run(async {
        let (a, _b) = socketpair();
        let afd_a = register(a);

        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::WRITABLE, |_| {
                called = true;
                Ok(())
            });
            assert!(
                called,
                "closure should have been called, since socket should still be marked as writable"
            );
        }
        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::WRITABLE, |_| {
                called = true;
                io::Result::<()>::Err(ErrorKind::WouldBlock.into())
            });
            assert!(
                called,
                "closure should have been called, since socket should still be marked as writable"
            );
        }

        {
            let mut called = false;
            let _ = afd_a.try_io(Interest::WRITABLE, |_| {
                called = true;
                Ok(())
            });
            assert!(!called, "closure should not have been called, since socket writable state should have been cleared");
        }
    });
}

#[test]
fn multiple_waiters() {
    run(async {
        let (a, mut b) = socketpair();
        let afd_a = Arc::new(register(a));

        let barrier = Arc::new(tokio::sync::Barrier::new(11));

        let mut tasks = Vec::new();
        for _ in 0..10 {
            let afd_a = afd_a.clone();
            let barrier = barrier.clone();

            let f = async move {
                let notify_barrier = async {
                    barrier.wait().await;
                    futures::future::pending::<()>().await;
                };

                tokio::select! {
                    biased;
                    guard = afd_a.readable() => {
                        // gk: `monoio::task::yield_now` for `tokio::task::yield_now` (SH-RT).
                        monoio::task::yield_now().await;
                        guard.unwrap().clear_ready()
                    },
                    _ = notify_barrier => unreachable!(),
                }

                std::mem::drop(afd_a);
            };

            tasks.push(monoio::spawn(f));
        }

        let mut all_tasks = futures::future::join_all(tasks);

        tokio::select! {
            _ = std::pin::Pin::new(&mut all_tasks) => panic!("Tasks exited unexpectedly"),
            _ = barrier.wait() => {}
        }

        b.write_all(b"0").unwrap();

        all_tasks.await;
    });
}

#[test]
fn poll_fns() {
    run(async {
        let (a, b) = socketpair();
        let afd_a = Arc::new(register(a));
        let afd_b = Arc::new(register(b));

        // Fill up the write side of A
        let mut bytes = 0;
        while let Ok(amt) = afd_a.get_ref().write(&[0; 512]) {
            bytes += amt;
        }

        // gk: drop the optimistic initial readiness (the writes above went around the `AsyncFd`).
        std::future::poll_fn(|cx| afd_a.poll_read_ready(cx))
            .await
            .unwrap()
            .clear_ready();
        std::future::poll_fn(|cx| afd_a.poll_write_ready(cx))
            .await
            .unwrap()
            .clear_ready();

        let waker = TestWaker::new();

        assert!(afd_a
            .as_ref()
            .poll_read_ready(&mut waker.context())
            .is_pending());

        let afd_a_2 = afd_a.clone();
        let r_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let barrier_clone = r_barrier.clone();

        let read_fut = monoio::spawn(async move {
            // Move waker onto this task first
            assert!(poll!(std::future::poll_fn(|cx| afd_a_2
                .as_ref()
                .poll_read_ready(cx)))
            .is_pending());
            barrier_clone.wait().await;

            let _ = std::future::poll_fn(|cx| afd_a_2.as_ref().poll_read_ready(cx)).await;
        });

        let afd_a_2 = afd_a.clone();
        let w_barrier = Arc::new(tokio::sync::Barrier::new(2));
        let barrier_clone = w_barrier.clone();

        let mut write_fut = monoio::spawn(async move {
            // Move waker onto this task first
            assert!(poll!(std::future::poll_fn(|cx| afd_a_2
                .as_ref()
                .poll_write_ready(cx)))
            .is_pending());
            barrier_clone.wait().await;

            let _ = std::future::poll_fn(|cx| afd_a_2.as_ref().poll_write_ready(cx)).await;
        });

        r_barrier.wait().await;
        w_barrier.wait().await;

        let readable = afd_a.readable();
        tokio::pin!(readable);

        tokio::select! {
            _ = &mut readable => unreachable!(),
            _ = tokio::time::sleep(Duration::from_millis(1)) => {}
        }

        // Make A readable. We expect that 'readable' and 'read_fut' will both complete quickly
        afd_b.get_ref().write_all(b"0").unwrap();

        let _ = tokio::join!(readable, read_fut);

        // Our original waker should _not_ be awoken (poll_read_ready retains only the last context)
        assert!(!waker.awoken());

        // The writable side should not be awoken
        tokio::select! {
            _ = &mut write_fut => unreachable!(),
            _ = tokio::time::sleep(Duration::from_millis(5)) => {}
        }

        // Make it writable now
        drain(afd_b.get_ref(), bytes);

        // now we should be writable (ie - the waker for poll_write should still be registered after we wake the read side)
        write_fut.await.expect("write task panicked");
    });
}

async fn poll_readable<T: AsRawFd>(fd: &AsyncFd<T>) -> io::Result<AsyncFdReadyGuard<'_, T>> {
    std::future::poll_fn(|cx| fd.poll_read_ready(cx)).await
}

/// Shim: `Interest::PRIORITY` is `Unsupported` everywhere (tokio: `priority_event_on_oob_data`).
#[test]
fn priority_is_unsupported() {
    run(async {
        let (a, _b) = socketpair();
        let fd = a.as_raw_fd();
        // SAFETY: `a` owns the fd.
        let err = unsafe { AsyncFd::register_with_interest(a, Interest::PRIORITY) }.unwrap_err();
        let (a, cause) = err.into_parts();
        assert_eq!(a.as_raw_fd(), fd);
        assert_eq!(cause.kind(), ErrorKind::Unsupported);
        assert!(cause.to_string().contains("PRIORITY"));

        let afd = register(a);
        let unsupported = |r: io::Result<()>| r.unwrap_err().kind() == ErrorKind::Unsupported;
        assert!(unsupported(
            afd.ready(Interest::READABLE | Interest::PRIORITY)
                .await
                .map(|_| ())
        ));
        assert!(unsupported(afd.try_io(Interest::PRIORITY, |_| Ok(()))));
        assert!(unsupported(
            afd.async_io(Interest::PRIORITY, |_| Ok(())).await
        ));
        // The readiness polls still work.
        let _ = poll_readable(&afd).await.unwrap();
    });
}

#[test]
fn clear_ready_matching_clears_ready() {
    run(async {
        let (a, mut b) = socketpair();

        let afd_a = register(a);
        b.write_all(b"0").unwrap();

        let mut guard = afd_a
            .ready(Interest::READABLE | Interest::WRITABLE)
            .await
            .unwrap();

        assert_eq!(guard.ready(), Ready::READABLE | Ready::WRITABLE);

        guard.clear_ready_matching(Ready::READABLE);
        assert_eq!(guard.ready(), Ready::WRITABLE);

        guard.clear_ready_matching(Ready::WRITABLE);
        assert_eq!(guard.ready(), Ready::EMPTY);
    });
}

#[test]
fn clear_ready_matching_clears_ready_mut() {
    run(async {
        let (a, mut b) = socketpair();

        let mut afd_a = register(a);
        b.write_all(b"0").unwrap();

        let mut guard = afd_a
            .ready_mut(Interest::READABLE | Interest::WRITABLE)
            .await
            .unwrap();

        assert_eq!(guard.ready(), Ready::READABLE | Ready::WRITABLE);

        guard.clear_ready_matching(Ready::READABLE);
        assert_eq!(guard.ready(), Ready::WRITABLE);

        guard.clear_ready_matching(Ready::WRITABLE);
        assert_eq!(guard.ready(), Ready::EMPTY);
    });
}

#[test]
fn await_error_readiness_timestamping() {
    use std::net::{Ipv4Addr, SocketAddr};

    run(async {
        let address_a = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let address_b = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));

        let socket = std::net::UdpSocket::bind(address_a).unwrap();

        socket.set_nonblocking(true).unwrap();

        // configure send timestamps
        configure_timestamping_socket(&socket).unwrap();

        socket.connect(address_b).unwrap();

        let fd = register(socket);

        tokio::select! {
            _ = fd.ready(Interest::ERROR) => panic!(),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {}
        }

        let buf = b"hello there";
        fd.get_ref().send(buf).unwrap();

        // the send timestamp should now be in the error queue
        let guard = fd.ready(Interest::ERROR).await.unwrap();
        assert_eq!(guard.ready(), Ready::ERROR);
    });
}

fn configure_timestamping_socket(udp_socket: &std::net::UdpSocket) -> io::Result<libc::c_int> {
    // enable software timestamping, and specifically software send timestamping
    let options = libc::SOF_TIMESTAMPING_SOFTWARE | libc::SOF_TIMESTAMPING_TX_SOFTWARE;

    // SAFETY: a valid socket fd, and a pointer to a live `c_int` with its size.
    let res = unsafe {
        libc::setsockopt(
            udp_socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_TIMESTAMP,
            &options as *const _ as *const libc::c_void,
            std::mem::size_of_val(&options) as libc::socklen_t,
        )
    };

    if res == -1 {
        Err(io::Error::last_os_error())
    } else {
        Ok(res)
    }
}

#[derive(Debug, PartialEq, Eq)]
struct InvalidSource;

impl AsRawFd for InvalidSource {
    fn as_raw_fd(&self) -> RawFd {
        -1
    }
}

/// tokio: `register_error`. Nothing is registered at construction here, so an invalid fd is
/// accepted (the first wait reports `EBADF`) and `into_inner` hands the value back.
#[test]
fn register_invalid_fd_is_lazy() {
    run(async {
        let original = Arc::new(InvalidSource);
        let afd = register(original.clone());
        // `readable()` arms the poll, which the kernel ends with `EBADF`.
        let err = afd.readable().await.map(|_| ());
        assert_eq!(err.unwrap_err().raw_os_error(), Some(libc::EBADF));
        assert!(Arc::ptr_eq(&original, &afd.into_inner()));
    });
}

#[test]
fn register_with_interest_error() {
    let original = Arc::new(InvalidSource);

    // SAFETY: the fd is never used for IO (the constructor fails).
    let error = unsafe { AsyncFd::register_with_interest(original.clone(), Interest::PRIORITY) }
        .unwrap_err();
    let (returned, _cause) = error.into_parts();

    assert!(Arc::ptr_eq(&original, &returned));
}

#[test]
#[allow(deprecated)]
fn try_new() {
    let original = Arc::new(InvalidSource);
    let afd = AsyncFd::try_new(original.clone()).unwrap();
    assert!(Arc::ptr_eq(&original, &afd.into_inner()));
    let afd = AsyncFd::new(original.clone()).unwrap();
    assert!(Arc::ptr_eq(&original, &afd.into_inner()));
}

#[test]
#[allow(deprecated)]
fn try_with_interest() {
    let original = Arc::new(InvalidSource);

    let error = AsyncFd::try_with_interest(original.clone(), Interest::PRIORITY).unwrap_err();
    let (returned, _cause) = error.into_parts();
    assert!(Arc::ptr_eq(&original, &returned));

    let err = AsyncFd::with_interest(original.clone(), Interest::PRIORITY).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::Unsupported);

    let afd = AsyncFd::try_with_interest(original.clone(), Interest::READABLE).unwrap();
    assert!(Arc::ptr_eq(&original, &afd.into_inner()));
}

#[test]
#[allow(deprecated)]
fn drop_after_closing_raw_fd_with_live_duplicate() {
    run(async {
        let (original, mut peer) = socketpair();
        let duplicate = original.try_clone().unwrap();

        let registered = AsyncFd::with_interest(original.as_raw_fd(), Interest::READABLE).unwrap();

        drop(original);
        drop(registered);

        tokio::time::sleep(Duration::from_millis(1)).await;

        peer.write_all(b"x").unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;

        drop(duplicate);
    });
}
