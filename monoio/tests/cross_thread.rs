//! The cross-thread move matrix of the `sync` feature, in one place.
//!
//! Every handle type is (M) made on runtime thread A and moved to runtime thread B, where it
//! completes; (P) dropped on a plain thread (no runtime) and (R) dropped on another runtime
//! thread, with an op or a registration in flight on A; (S) checked `Send`/`Sync` at compile
//! time. Checks: the data or result; no hang (every case runs under a 10 s watchdog); the fd
//! is closed, and closed only once (see [`FdId`]); a socket dropped with a poll armed on A is
//! released (FIN to a stream peer, the port freed for UDP) only once A runs (the "Lifetime"
//! section of `src/driver/readiness.rs`); a timer dropped elsewhere leaves A's wheel empty; a
//! `JoinHandle` awaited on B gives `Ok(output)`, an aborted one a cancelled `JoinError`.
//!
//! Cells covered elsewhere are not repeated here:
//!
//! | type | M (A → B) | P (plain thread) | R (runtime thread) | S |
//! |---|---|---|---|---|
//! | `TcpStream` | ring ops: `send_handles::tcp_stream_moves_between_runtimes`; readiness: `send_handles::{readiness_moves_between_runtimes, ready_rearms_on_polling_ring}`; fixed slot: `send_handles::fixed_slot_stream_on_foreign_ring`; inside a `Send` future: `send_handles::timer_and_stream_in_spawned_send_future` | ring recv orphan: `send_handles::drop_on_foreign_thread_closes_once`; readiness armed: [`tcp_dropped_on_plain_thread`] | readiness armed: [`tcp_dropped_on_runtime_thread`]; ring recv orphan: [`tcp_ring_recv_orphan_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `TcpOwnedReadHalf`/`WriteHalf` | not movable: `Rc` halves, `!Send` by design (asserted here) | - | - | here |
//! | `UdpSocket` | [`udp_moves`] | [`udp_dropped_on_plain_thread`] | [`udp_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `UnixStream` | [`unix_moves`] | [`unix_dropped_on_plain_thread`] | [`unix_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `UnixOwnedReadHalf`/`WriteHalf` | not movable: `Rc` halves, `!Send` (asserted here) | - | - | here |
//! | `AsyncFd<T>` | [`async_fd_moves`] | [`async_fd_dropped_on_plain_thread`] | [`async_fd_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `Sleep` | `time::driver::thread_tests::{sleep_moves_to_the_polling_runtime, sleeps_bounce_between_runtimes, timer_of_a_gone_runtime_fires_on_another_runtime}` | `thread_tests::sleeps_dropped_on_another_thread` (wheel checked through the crate-internal handle); [`timers_dropped_on_plain_thread`] | [`timers_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `Deadline` | `thread_tests::deadline_rearmed_on_another_runtime` | [`timers_dropped_on_plain_thread`] | [`timers_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `Timeout<F>` (`timeout`) | [`timeout_moves`] | [`timers_dropped_on_plain_thread`] | [`timers_dropped_on_runtime_thread`] | `src/send_assertions.rs`, here |
//! | `fs::File` borrowed (`poll_*`) | staged write: `fs_file_staged::{staged_write_flushed_on_another_runtime, set_len_from_another_thread_waits_for_write, staged_write_flushed_after_origin_runtime_exits}`; staged read, A gone: `fs_file_staged::runtime_dropped_with_staged_read_other_thread`; staged read, A alive: [`file_staged_read_moves`] | staged write in flight: [`file_dropped_on_plain_thread`] | staged write in flight: [`file_dropped_on_runtime_thread`] | `src/send_assertions.rs`, `fs_file_staged::file_is_send_sync`, here |
//! | `fs::File` owned (`read_bytes_at`, `write_all_at_owned`) | file moved: `fs_file_owned::owned_ops_on_another_runtime_thread`; futures moved in flight: [`owned_futures_move`] | write future + file dropped mid-write: [`owned_write_dropped_on_plain_thread`] | [`owned_write_dropped_on_runtime_thread`] | futures `Send`: `fs_file_owned` (O8), here |
//! | `JoinHandle` | awaited on B: [`join_handle_awaited_on_other_runtime`]; aborted from B: [`join_handle_aborted_from_other_runtime`]; `AbortHandle` from a plain thread: `task_abort::remote_abort_local_set_3929` | detached: [`join_handle_dropped_on_plain_thread`] | detached: [`join_handle_dropped_on_runtime_thread`] | `src/send_assertions.rs`, `task_send_assertions`, here |
//! | `spawn_blocking` handle | [`blocking_handle_awaited_on_other_runtime`] | [`blocking_handle_dropped_on_plain_thread`] | [`blocking_handle_dropped_on_runtime_thread`] | (a `JoinHandle`) |
//!
//! The fd checks need no other test of this binary to open or close fds at the same time, so
//! every case holds [`SERIAL`] (this works with any `--test-threads`).
//!
//! Run: `cargo test -p adaptif-gatotkaca-monoio --features sync,metrics --test cross_thread`
//! (the timer cases need `metrics`; the owned-mode cases `bytes`, a default feature).
#![cfg(feature = "sync")]

use std::{
    future::{pending, poll_fn, Future},
    io::{self, Write},
    mem::MaybeUninit,
    net::SocketAddr,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::net::UnixStream as StdUnixStream,
    },
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc, Mutex,
    },
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};

use monoio::{
    fs::File,
    io::{AsyncFd, Ready},
    net::{udp::UdpSocket, TcpStream, UnixStream},
    time::{sleep, timeout, Deadline, Sleep, Timeout},
    uring::libc,
    IoUringDriver, RuntimeBuilder,
};

const T5: Duration = Duration::from_secs(5);
const WATCHDOG: Duration = Duration::from_secs(10);

// ---- (S) static Send/Sync assertions ----

const fn send_sync<T: Send + Sync>() {}

const _: () = {
    send_sync::<TcpStream>();
    send_sync::<UdpSocket>();
    send_sync::<UnixStream>();
    send_sync::<AsyncFd<OwnedFd>>();
    send_sync::<AsyncFd<StdUnixStream>>();
    send_sync::<Sleep>();
    send_sync::<Deadline>();
    send_sync::<Timeout<Sleep>>();
    send_sync::<Timeout<std::future::Pending<()>>>();
    send_sync::<File>();
    send_sync::<monoio::task::JoinHandle<u32>>();
    send_sync::<monoio::task::AbortHandle>();
};

/// `<T as NotSend<_>>::OK` is ambiguous (a compile error) exactly when `T` is `Send`.
trait NotSend<A> {
    const OK: () = ();
}
impl<T: ?Sized> NotSend<()> for T {}
struct IsSend;
impl<T: ?Sized + Send> NotSend<IsSend> for T {}

/// The owned split halves share the stream through an `Rc`: they stay on their thread.
const _: () = {
    let () = <monoio::net::tcp::TcpOwnedReadHalf as NotSend<_>>::OK;
    let () = <monoio::net::tcp::TcpOwnedWriteHalf as NotSend<_>>::OK;
    let () = <monoio::net::unix::UnixOwnedReadHalf as NotSend<_>>::OK;
    let () = <monoio::net::unix::UnixOwnedWriteHalf as NotSend<_>>::OK;
};

#[cfg(feature = "bytes")]
fn assert_send<T: Send>(_: &T) {}

// ---- harness ----

/// Held by every case: the fd checks must not see other tests' fds come and go.
static SERIAL: Mutex<()> = Mutex::new(());

/// Runs one case on its own thread, serialized, and fails it if it takes longer than 10 s.
fn case(name: &'static str, f: impl FnOnce() + Send + 'static) {
    let _serial = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let (tx, rx) = mpsc::channel();
    let t = thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            f();
            let _ = tx.send(());
        })
        .unwrap();
    match rx.recv_timeout(WATCHDOG) {
        Ok(()) => t.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(t.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("{name}: hung (not done after 10 s)"),
    }
}

type Rt = monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>>;

fn rt() -> Rt {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// Runs `f()` on a new runtime thread.
fn on_rt<T, Fut>(f: impl FnOnce() -> Fut + Send + 'static) -> thread::JoinHandle<T>
where
    T: Send + 'static,
    Fut: Future<Output = T>,
{
    thread::spawn(move || rt().block_on(f()))
}

/// Keeps the runtime turning until `rx` says stop (or its sender is gone).
async fn until(rx: &mpsc::Receiver<()>) {
    while let Err(mpsc::TryRecvError::Empty) = rx.try_recv() {
        sleep(Duration::from_millis(5)).await;
    }
}

fn poll_noop_fn<T>(f: impl FnOnce(&mut Context<'_>) -> Poll<T>) -> Poll<T> {
    f(&mut Context::from_waker(Waker::noop()))
}

fn poll_noop<F: Future + ?Sized>(f: Pin<&mut F>) -> Poll<F::Output> {
    f.poll(&mut Context::from_waker(Waker::noop()))
}

#[derive(Clone, Copy)]
enum Dropper {
    /// A plain thread without a runtime.
    Plain,
    /// Another runtime's thread, inside its `block_on`.
    Runtime,
}

/// Drops `v` on a new thread of the given kind and waits for it.
fn drop_on<T: Send + 'static>(how: Dropper, v: T) {
    match how {
        Dropper::Plain => thread::spawn(move || drop(v)).join().unwrap(),
        Dropper::Runtime => on_rt(move || async move {
            drop(v);
            // Let this ring run what the drop queued on it.
            sleep(Duration::from_millis(10)).await;
        })
        .join()
        .unwrap(),
    }
}

/// Polls `f` every millisecond until it is true; panics with `what` after 5 s.
fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let start = Instant::now();
    while !f() {
        assert!(start.elapsed() < T5, "{what}: not reached in 5 s");
        thread::sleep(Duration::from_millis(1));
    }
}

// ---- fd identity: closed, and closed once ----

/// An fd number and the file it names (device and inode): fd numbers are reused at once, the
/// inode of a live file is not.
#[derive(Clone, Copy, Debug)]
struct FdId {
    fd: RawFd,
    dev: u64,
    ino: u64,
}

fn stat_of(fd: RawFd) -> Option<(u64, u64)> {
    let mut st = MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `fstat` writes a `stat` into `st` on success; it is read only then.
    if unsafe { libc::fstat(fd, st.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: initialized by the successful `fstat`.
    let st = unsafe { st.assume_init() };
    Some((st.st_dev, st.st_ino))
}

impl FdId {
    fn of(fd: RawFd) -> Self {
        let (dev, ino) = stat_of(fd).expect("fd is open");
        Self { fd, dev, ino }
    }

    /// Whether `fd` still names this file.
    fn is_open(&self) -> bool {
        stat_of(self.fd) == Some((self.dev, self.ino))
    }

    fn wait_closed(&self) {
        eventually(&format!("fd {} closed", self.fd), || !self.is_open());
    }

    /// Opens sentinels until one lands on this (closed) fd number: a second close of the
    /// number after this would close a sentinel, which [`Sentinels::check`] sees. Each sentinel
    /// is its own memfd (its own inode), so one closed and the number reused by another
    /// sentinel is seen too.
    ///
    /// A second close that runs before `occupy` hits `EBADF` unseen. The cases keep the thread
    /// that is not the closer blocked until `occupy` returned where they can; where the closer
    /// is the runtime that must run for the close (a ring `Close` op) the check is best-effort.
    fn occupy(&self) -> Sentinels {
        assert!(!self.is_open());
        let mut fds = Vec::new();
        for _ in 0..4096 {
            // SAFETY: a valid NUL-terminated name; the flags are valid.
            let fd =
                unsafe { libc::memfd_create(c"cross_thread_sentinel".as_ptr(), libc::MFD_CLOEXEC) };
            assert!(fd >= 0, "memfd_create: {}", io::Error::last_os_error());
            // SAFETY: `fd` was just created and is owned by nothing else.
            let owned = unsafe { OwnedFd::from_raw_fd(fd) };
            fds.push((FdId::of(fd), owned));
            if fd == self.fd {
                return Sentinels(fds);
            }
        }
        panic!("fd number {} was taken by another file", self.fd);
    }
}

struct Sentinels(Vec<(FdId, OwnedFd)>);

impl Sentinels {
    fn check(&self) {
        for (id, _) in &self.0 {
            assert!(
                id.is_open(),
                "fd {} closed twice (a sentinel was closed)",
                id.fd
            );
        }
    }
}

// ---- sockets ----

fn raw_recv(fd: RawFd, buf: &mut [u8]) -> io::Result<usize> {
    // SAFETY: `buf` is valid for `buf.len()` bytes of writes.
    let n = unsafe { libc::recv(fd, buf.as_mut_ptr().cast(), buf.len(), libc::MSG_DONTWAIT) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

fn raw_send(fd: RawFd, buf: &[u8]) -> io::Result<usize> {
    let flags = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
    // SAFETY: `buf` is valid for `buf.len()` bytes of reads.
    let n = unsafe { libc::send(fd, buf.as_ptr().cast(), buf.len(), flags) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

/// The readiness API of the socket types (tokio-style: wait, syscall, clear on `WouldBlock`).
trait Sock: AsRawFd + Send + Sync + 'static {
    type Raw: Send + 'static;
    /// A connected pair: the end the runtime wraps, and the peer the test thread drives.
    fn pair() -> (Self::Raw, Peer);
    fn wrap(raw: Self::Raw) -> Self;
    fn read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>>;
    fn clear(&self, ready: Ready);
}

impl Sock for TcpStream {
    type Raw = std::net::TcpStream;
    fn pair() -> (Self::Raw, Peer) {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let c = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
        let (s, _) = l.accept().unwrap();
        (s, Peer::Stream(c.into()))
    }
    fn wrap(raw: Self::Raw) -> Self {
        TcpStream::from_std(raw).unwrap()
    }
    fn read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.poll_read_ready(cx)
    }
    fn clear(&self, ready: Ready) {
        self.clear_readiness(ready)
    }
}

impl Sock for UnixStream {
    type Raw = StdUnixStream;
    fn pair() -> (Self::Raw, Peer) {
        let (a, b) = StdUnixStream::pair().unwrap();
        (a, Peer::Stream(b.into()))
    }
    fn wrap(raw: Self::Raw) -> Self {
        UnixStream::from_std(raw).unwrap()
    }
    fn read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.poll_read_ready(cx)
    }
    fn clear(&self, ready: Ready) {
        self.clear_readiness(ready)
    }
}

impl Sock for UdpSocket {
    type Raw = std::net::UdpSocket;
    fn pair() -> (Self::Raw, Peer) {
        let a = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let b = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        a.connect(b.local_addr().unwrap()).unwrap();
        b.connect(a.local_addr().unwrap()).unwrap();
        let local = a.local_addr().unwrap();
        (a, Peer::Udp { sock: b, local })
    }
    fn wrap(raw: Self::Raw) -> Self {
        UdpSocket::from_std(raw).unwrap()
    }
    fn read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.poll_read_ready(cx)
    }
    fn clear(&self, ready: Ready) {
        self.clear_readiness(ready)
    }
}

impl Sock for AsyncFd<StdUnixStream> {
    type Raw = StdUnixStream;
    fn pair() -> (Self::Raw, Peer) {
        <UnixStream as Sock>::pair()
    }
    fn wrap(raw: Self::Raw) -> Self {
        AsyncFd::new(raw).unwrap()
    }
    fn read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.poll_read_ready(cx).map_ok(|guard| guard.ready())
    }
    fn clear(&self, ready: Ready) {
        self.clear_readiness(ready)
    }
}

/// The far end of a socket pair, driven by the test thread with plain syscalls.
enum Peer {
    Stream(OwnedFd),
    /// `local` is the runtime's end's address: it can be bound again once that socket is gone.
    Udp {
        sock: std::net::UdpSocket,
        local: SocketAddr,
    },
}

impl Peer {
    fn fd(&self) -> RawFd {
        match self {
            Peer::Stream(fd) => fd.as_raw_fd(),
            Peer::Udp { sock, .. } => sock.as_raw_fd(),
        }
    }

    fn send(&self, b: &[u8]) {
        assert_eq!(raw_send(self.fd(), b).unwrap(), b.len());
    }

    fn recv(&self, n: usize) -> Vec<u8> {
        let mut got = Vec::new();
        eventually("peer received", || {
            let mut buf = [0u8; 64];
            match raw_recv(self.fd(), &mut buf) {
                Ok(0) => panic!("peer: unexpected EOF"),
                Ok(k) => got.extend_from_slice(&buf[..k]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("peer: {e}"),
            }
            got.len() >= n
        });
        got
    }

    /// Whether the kernel released the runtime's socket: EOF on a stream, the address free
    /// again for UDP.
    fn released(&self) -> bool {
        match self {
            Peer::Stream(fd) => match raw_recv(fd.as_raw_fd(), &mut [0u8; 16]) {
                Ok(0) => true,
                Ok(n) => panic!("peer: unexpected {n} bytes"),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => false,
                Err(e) if e.raw_os_error() == Some(libc::ECONNRESET) => true,
                Err(e) => panic!("peer: {e}"),
            },
            Peer::Udp { local, .. } => std::net::UdpSocket::bind(local).is_ok(),
        }
    }

    fn wait_released(&self) {
        eventually("peer sees the socket released (FIN / port free)", || {
            self.released()
        });
    }
}

/// Polls read readiness until it is pending with no data there: a poll is then armed on the
/// current ring. Parks once after, so its SQE has reached the kernel.
async fn arm<S: Sock>(s: &S) {
    poll_fn(|cx| loop {
        match s.read_ready(cx) {
            Poll::Pending => return Poll::Ready(()),
            Poll::Ready(Ok(r)) => match raw_recv(s.as_raw_fd(), &mut [0u8; 64]) {
                // Readiness starts optimistic: the first syscall clears it.
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => s.clear(r),
                res => panic!("arming: {res:?}"),
            },
            Poll::Ready(Err(e)) => panic!("arming: {e}"),
        }
    })
    .await;
    sleep(Duration::from_millis(20)).await;
}

/// Waits for readiness and receives until `want` bytes arrived.
async fn ready_recv<S: Sock>(s: &S, want: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < want {
        let r = timeout(T5, poll_fn(|cx| s.read_ready(cx)))
            .await
            .expect("no readiness in 5 s")
            .unwrap();
        let mut buf = [0u8; 64];
        match raw_recv(s.as_raw_fd(), &mut buf) {
            Ok(0) => panic!("unexpected EOF"),
            Ok(n) => got.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => s.clear(r),
            Err(e) => panic!("{e}"),
        }
    }
    got
}

/// (M) Made on A with a poll armed there, moved to B: B gets the peer's data and replies,
/// A's poll is released on A, and B's drop closes the fd once and releases the socket.
fn sock_moves<S: Sock>() {
    let (raw, peer) = S::pair();
    let (to_b, from_a) = mpsc::channel::<S>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let a = on_rt(move || async move {
        let s = S::wrap(raw);
        arm(&s).await;
        to_b.send(s).unwrap();
        // Block A until the sentinels are in place: B's first poll posts the release of A's
        // poll here, and A runs it (a chance to close the fd again) only after `occupy`.
        go_rx.recv_timeout(T5).unwrap();
        until(&done_rx).await;
    });
    let (on_b_tx, on_b_rx) = mpsc::channel::<()>();
    let b = on_rt(move || async move {
        let s = from_a.recv_timeout(T5).unwrap();
        on_b_tx.send(()).unwrap();
        let id = FdId::of(s.as_raw_fd());
        assert_eq!(ready_recv(&s, 4).await, b"ping");
        assert_eq!(raw_send(s.as_raw_fd(), b"pong").unwrap(), 4);
        drop(s);
        sleep(Duration::from_millis(10)).await;
        id
    });
    // Sent once B has the socket (A's arming must see no data), maybe before B polls it:
    // the kernel reports the current state when B arms its own poll.
    on_b_rx.recv_timeout(T5).unwrap();
    peer.send(b"ping");
    assert_eq!(peer.recv(4), b"pong");
    let id = b.join().unwrap();
    id.wait_closed();
    let sentinels = id.occupy();
    // A's poll still holds the socket in the kernel until A runs its release.
    assert!(!peer.released(), "socket released before A ran");
    go_tx.send(()).unwrap();
    peer.wait_released();
    thread::sleep(Duration::from_millis(30));
    sentinels.check();
    done_tx.send(()).unwrap();
    a.join().unwrap();
    sentinels.check();
}

/// (P)/(R) Made on A with a read poll armed there, dropped on another thread while A does not
/// run: the fd is closed at once, but the kernel keeps the socket (A's poll holds it) until A
/// runs the release posted to it. Then the peer sees it released, and no fd was closed twice.
fn sock_dropped<S: Sock>(how: Dropper) {
    let (raw, peer) = S::pair();
    let (to_main, from_a) = mpsc::channel::<S>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let a = on_rt(move || async move {
        let s = S::wrap(raw);
        arm(&s).await;
        to_main.send(s).unwrap();
        // Block A's thread: its ring does not run until the test says so.
        go_rx.recv_timeout(T5).unwrap();
        until(&done_rx).await;
    });
    let s = from_a.recv_timeout(T5).unwrap();
    let id = FdId::of(s.as_raw_fd());
    drop_on(how, s);
    id.wait_closed();
    let sentinels = id.occupy();
    // Documented behavior (readiness.rs "Lifetime"): only A can cancel A's poll.
    assert!(
        !peer.released(),
        "socket released before its poll's runtime ran"
    );
    go_tx.send(()).unwrap();
    peer.wait_released();
    // A ran the release; let it run a while longer before the double-close check.
    thread::sleep(Duration::from_millis(30));
    sentinels.check();
    done_tx.send(()).unwrap();
    a.join().unwrap();
    sentinels.check();
}

#[test]
fn udp_moves() {
    case("udp_moves", sock_moves::<UdpSocket>);
}

#[test]
fn unix_moves() {
    case("unix_moves", sock_moves::<UnixStream>);
}

#[test]
fn async_fd_moves() {
    case("async_fd_moves", sock_moves::<AsyncFd<StdUnixStream>>);
}

#[test]
fn tcp_dropped_on_plain_thread() {
    case("tcp_dropped_on_plain_thread", || {
        sock_dropped::<TcpStream>(Dropper::Plain)
    });
}

#[test]
fn tcp_dropped_on_runtime_thread() {
    case("tcp_dropped_on_runtime_thread", || {
        sock_dropped::<TcpStream>(Dropper::Runtime)
    });
}

#[test]
fn udp_dropped_on_plain_thread() {
    case("udp_dropped_on_plain_thread", || {
        sock_dropped::<UdpSocket>(Dropper::Plain)
    });
}

#[test]
fn udp_dropped_on_runtime_thread() {
    case("udp_dropped_on_runtime_thread", || {
        sock_dropped::<UdpSocket>(Dropper::Runtime)
    });
}

#[test]
fn unix_dropped_on_plain_thread() {
    case("unix_dropped_on_plain_thread", || {
        sock_dropped::<UnixStream>(Dropper::Plain)
    });
}

#[test]
fn unix_dropped_on_runtime_thread() {
    case("unix_dropped_on_runtime_thread", || {
        sock_dropped::<UnixStream>(Dropper::Runtime)
    });
}

#[test]
fn async_fd_dropped_on_plain_thread() {
    case("async_fd_dropped_on_plain_thread", || {
        sock_dropped::<AsyncFd<StdUnixStream>>(Dropper::Plain)
    });
}

#[test]
fn async_fd_dropped_on_runtime_thread() {
    case("async_fd_dropped_on_runtime_thread", || {
        sock_dropped::<AsyncFd<StdUnixStream>>(Dropper::Runtime)
    });
}

/// (R) A ring recv submitted on A, its future dropped (the cancel is queued on A, not yet
/// run), then the stream dropped on another runtime thread while A does not run: the recv is
/// still in flight, so its slot keeps the fd open and the socket alive. Once A runs, the
/// cancel ends the recv, the slot's handle (the last one) closes the fd once on A, and the
/// peer sees EOF. The plain-thread variant is `send_handles::drop_on_foreign_thread_closes_once`.
/// The closer is A, which must run for its `Close` op: the double-close check is best-effort.
#[cfg(feature = "async-cancel")]
#[test]
fn tcp_ring_recv_orphan_dropped_on_runtime_thread() {
    case("tcp_ring_recv_orphan_dropped_on_runtime_thread", || {
        use monoio::io::AsyncReadRent;

        let (raw, peer) = <TcpStream as Sock>::pair();
        let (to_main, from_a) = mpsc::channel::<TcpStream>();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let a = on_rt(move || async move {
            let mut s = TcpStream::from_std(raw).unwrap();
            {
                let mut fut = std::pin::pin!(s.read(vec![0u8; 16]));
                poll_fn(|cx| {
                    assert!(fut.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                // Park with the future alive: the recv's SQE reaches the kernel.
                sleep(Duration::from_millis(20)).await;
            }
            to_main.send(s).unwrap();
            // Block A: the queued cancel does not run until the test says so.
            go_rx.recv_timeout(T5).unwrap();
            until(&done_rx).await;
        });
        let s = from_a.recv_timeout(T5).unwrap();
        let id = FdId::of(s.as_raw_fd());
        drop_on(Dropper::Runtime, s);
        assert!(id.is_open(), "fd closed while A's recv was in flight");
        assert!(
            !peer.released(),
            "socket released while A's recv was in flight"
        );
        go_tx.send(()).unwrap();
        id.wait_closed();
        let sentinels = id.occupy();
        peer.wait_released();
        thread::sleep(Duration::from_millis(30));
        sentinels.check();
        done_tx.send(()).unwrap();
        a.join().unwrap();
        sentinels.check();
    });
}

// ---- timers ----

/// (M) Two timeouts made and polled on A (one that elapses, one whose inner sleep finishes
/// first), moved to B: each gives its result there, on time.
#[test]
fn timeout_moves() {
    const INNER: Duration = Duration::from_millis(500);
    const ELAPSES: Duration = Duration::from_millis(1000);
    case("timeout_moves", || {
        type Pair = (
            Pin<Box<Timeout<std::future::Pending<()>>>>,
            Pin<Box<Timeout<Sleep>>>,
            Instant,
        );
        let (to_b, from_a) = mpsc::channel::<Pair>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let a = on_rt(move || async move {
            let start = Instant::now();
            let mut elapses = Box::pin(timeout(ELAPSES, pending::<()>()));
            let mut inner_first = Box::pin(timeout(T5, sleep(INNER)));
            assert!(poll_noop(elapses.as_mut()).is_pending());
            assert!(poll_noop(inner_first.as_mut()).is_pending());
            to_b.send((elapses, inner_first, start)).unwrap();
            until(&done_rx).await;
        });
        let b = on_rt(move || async move {
            let (mut elapses, mut inner_first, start) = from_a.recv_timeout(T5).unwrap();
            // Both are still in flight at the move: neither is done when B first polls them
            // (the deadlines are long enough that a stalled machine does not get here late).
            assert!(
                start.elapsed() < INNER,
                "B got the timeouts after {:?}: too late to prove they were in flight",
                start.elapsed()
            );
            assert!(
                poll_noop(elapses.as_mut()).is_pending(),
                "elapsed before the move"
            );
            assert!(
                poll_noop(inner_first.as_mut()).is_pending(),
                "finished before the move"
            );
            assert_eq!(inner_first.await, Ok(()));
            assert!(start.elapsed() >= INNER);
            assert!(elapses.await.is_err(), "must elapse");
            let t = start.elapsed();
            assert!(t >= ELAPSES && t < Duration::from_secs(5), "{t:?}");
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        a.join().unwrap();
    });
}

/// (P)/(R) `Sleep`s, armed `Deadline`s and `Timeout`s registered on A's wheel (100..330 ms
/// out), dropped on another thread while A does not run. A then parks until a peer writes at
/// 800 ms: a timer left on its wheel would wake it on the way (each a park of its own), and
/// would be a use after free when fired. The wheel itself is crate-internal; `parks` counts
/// those wakeups.
#[cfg(feature = "metrics")]
fn timers_dropped(how: Dropper) {
    use std::io::Read;

    let (wake_raw, mut wake_peer) = StdUnixStream::pair().unwrap();
    wake_raw.set_nonblocking(true).unwrap();
    let (to_main, from_a) = mpsc::channel::<Vec<Box<dyn Send>>>();
    let (dropped_tx, dropped_rx) = mpsc::channel::<()>();
    let a = on_rt(move || async move {
        let wake = AsyncFd::new(wake_raw).unwrap();
        let ms = Duration::from_millis;
        let mut timers: Vec<Box<dyn Send>> = Vec::new();
        for i in 0..3u64 {
            let mut s = Box::pin(sleep(ms(100 + 80 * i)));
            assert!(poll_noop(s.as_mut()).is_pending());
            timers.push(Box::new(s));
            let mut d = Box::pin(Deadline::new());
            d.as_mut().arm(ms(120 + 80 * i));
            let mut cx = Context::from_waker(Waker::noop());
            assert!(d.as_mut().poll_expired(&mut cx).is_pending());
            timers.push(Box::new(d));
            let mut t = Box::pin(timeout(ms(140 + 80 * i), pending::<()>()));
            assert!(poll_noop(t.as_mut()).is_pending());
            timers.push(Box::new(t));
        }
        to_main.send(timers).unwrap();
        dropped_rx.recv_timeout(T5).unwrap();
        let start = Instant::now();
        monoio::reset_runtime_stats();
        loop {
            let mut guard = wake.readable().await.unwrap();
            match guard.get_inner().read(&mut [0u8; 8]) {
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => guard.clear_ready(),
                Err(e) => panic!("{e}"),
            }
        }
        let parks = monoio::runtime_stats().parks;
        (parks, start.elapsed())
    });
    let timers = from_a.recv_timeout(T5).unwrap();
    drop_on(how, timers);
    dropped_tx.send(()).unwrap();
    thread::sleep(Duration::from_millis(800));
    wake_peer.write_all(b"x").unwrap();
    let (parks, waited) = a.join().unwrap();
    assert!(waited >= Duration::from_millis(500), "{waited:?}");
    // Removing a timer does not move the wheel's `next_wake` later, so A wakes once early at
    // the stale bound and then parks for the write: 2, plus one if a round ends just before
    // the write. The margin of 2 is for spurious wakes (EINTR, a remote wake). Nine dropped
    // timers left on the wheel add about one each (13 when leaked with `mem::forget`).
    assert!(
        parks <= 5,
        "A woke {parks} times: dropped timers still on its wheel"
    );
}

#[cfg(feature = "metrics")]
#[test]
fn timers_dropped_on_plain_thread() {
    case("timers_dropped_on_plain_thread", || {
        timers_dropped(Dropper::Plain)
    });
}

#[cfg(feature = "metrics")]
#[test]
fn timers_dropped_on_runtime_thread() {
    case("timers_dropped_on_runtime_thread", || {
        timers_dropped(Dropper::Runtime)
    });
}

// ---- fs::File ----

fn pattern(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 7 + i / 251) as u8).collect()
}

fn tempfile_with(content: &[u8]) -> tempfile::NamedTempFile {
    let mut t = tempfile::NamedTempFile::new().unwrap();
    t.write_all(content).unwrap();
    t
}

async fn open_rw(path: &std::path::Path) -> File {
    File::options()
        .read(true)
        .write(true)
        .open(path)
        .await
        .unwrap()
}

/// (M) Borrowed mode: a staged ring read started on A (pending), the file moved to B while A
/// runs: B's reads hand out exactly the file's bytes, from offset 0, and a write on B lands.
#[test]
fn file_staged_read_moves() {
    case("file_staged_read_moves", || {
        let data = pattern(256 << 10);
        let t = tempfile_with(&data);
        let path = t.path().to_owned();
        let (to_b, from_a) = mpsc::channel::<File>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let (polled_tx, polled_rx) = mpsc::channel::<()>();
        let a = on_rt(move || async move {
            let mut file = open_rw(&path).await;
            // A hot file would be read inline by the `RWF_NOWAIT` path, without a ring op.
            file.set_read_nowait(false);
            let mut dst = vec![MaybeUninit::<u8>::uninit(); 64 << 10];
            poll_fn(|cx| {
                assert!(
                    file.poll_read(cx, &mut dst).is_pending(),
                    "read finished inline"
                );
                Poll::Ready(())
            })
            .await;
            to_b.send(file).unwrap();
            // A does not run (it cannot reap the read) until B has polled the file once.
            polled_rx.recv_timeout(T5).unwrap();
            until(&done_rx).await;
        });
        let expect = data.clone();
        let b = on_rt(move || async move {
            let mut file = from_a.recv_timeout(T5).unwrap();
            // The staged read is still in flight at the move: A has not run since starting it,
            // so B's first read finds nothing yet.
            let mut first = vec![MaybeUninit::<u8>::uninit(); 50_000];
            assert!(
                poll_noop_fn(|cx| file.poll_read(cx, &mut first)).is_pending(),
                "staged read finished before the move"
            );
            polled_tx.send(()).unwrap();
            let mut got = Vec::new();
            loop {
                let mut dst = vec![MaybeUninit::<u8>::uninit(); 50_000];
                let n = timeout(T5, poll_fn(|cx| file.poll_read(cx, &mut dst)))
                    .await
                    .expect("poll_read hung")
                    .unwrap();
                if n == 0 {
                    break;
                }
                // SAFETY: `poll_read` initialized `dst[..n]`.
                got.extend(dst[..n].iter().map(|b| unsafe { b.assume_init() }));
            }
            assert!(got == expect, "data read on B differs");
            let n = poll_fn(|cx| file.poll_write(cx, b"tail")).await.unwrap();
            assert_eq!(n, 4);
            poll_fn(|cx| file.poll_flush(cx)).await.unwrap();
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        a.join().unwrap();
        let mut expect = data;
        expect.extend_from_slice(b"tail");
        assert!(std::fs::read(t.path()).unwrap() == expect);
    });
}

/// (P)/(R) Borrowed mode: a staged write in flight on A (its task on A keeps the fd), the file
/// dropped on another thread while A does not run. Once A runs the write lands, and the fd
/// is closed once. The closer is A, which must run for its `Close` op: the double-close
/// check is best-effort (see [`FdId::occupy`]).
fn file_dropped(how: Dropper) {
    let t = tempfile_with(b"");
    let path = t.path().to_owned();
    let data = pattern(1 << 20);
    let (to_main, from_a) = mpsc::channel::<File>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let src = data.clone();
    let a = on_rt(move || async move {
        let mut file = open_rw(&path).await;
        let n = poll_fn(|cx| file.poll_write(cx, &src)).await.unwrap();
        assert_eq!(n, src.len(), "staged write took all");
        to_main.send(file).unwrap();
        go_rx.recv_timeout(T5).unwrap();
        until(&done_rx).await;
    });
    let file = from_a.recv_timeout(T5).unwrap();
    let id = FdId::of(file.as_raw_fd());
    drop_on(how, file);
    // A has not run since: the write's task (spawned on A, not yet run) holds the fd.
    assert!(id.is_open(), "fd closed with a staged write still to run");
    go_tx.send(()).unwrap();
    id.wait_closed();
    let sentinels = id.occupy();
    thread::sleep(Duration::from_millis(30));
    done_tx.send(()).unwrap();
    a.join().unwrap();
    sentinels.check();
    assert!(
        std::fs::read(t.path()).unwrap() == data,
        "staged write lost"
    );
}

#[test]
fn file_dropped_on_plain_thread() {
    case("file_dropped_on_plain_thread", || {
        file_dropped(Dropper::Plain)
    });
}

#[test]
fn file_dropped_on_runtime_thread() {
    case("file_dropped_on_runtime_thread", || {
        file_dropped(Dropper::Runtime)
    });
}

/// (M) Owned mode: a `read_bytes_at` and a `write_all_at_owned` future polled once on A (their
/// ops run in tasks on A), moved to B in flight and finished there.
#[cfg(feature = "bytes")]
#[test]
fn owned_futures_move() {
    use bytes::Bytes;

    type Fut<T> = Pin<Box<dyn Future<Output = T> + Send>>;
    case("owned_futures_move", || {
        let data = pattern(1 << 20);
        let len = data.len();
        let t = tempfile_with(&data);
        let path = t.path().to_owned();
        let (to_b, from_a) = mpsc::channel::<(Fut<Bytes>, Fut<()>, Arc<File>)>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let (polled_tx, polled_rx) = mpsc::channel::<()>();
        let a = on_rt(move || async move {
            let file = Arc::new(open_rw(&path).await);
            let f = file.clone();
            let mut rd: Fut<Bytes> =
                Box::pin(async move { f.read_bytes_at(len, 0).await.unwrap() });
            let f = file.clone();
            let mut wr: Fut<()> = Box::pin(async move {
                let (res, _) = f
                    .write_all_at_owned(Bytes::from(vec![0xAB; 64 << 10]), len as u64)
                    .await;
                res.unwrap()
            });
            assert!(poll_noop(rd.as_mut()).is_pending());
            assert!(poll_noop(wr.as_mut()).is_pending());
            to_b.send((rd, wr, file)).unwrap();
            // A does not run (its tasks cannot finish the ops) until B has polled both once.
            polled_rx.recv_timeout(T5).unwrap();
            until(&done_rx).await;
        });
        let expect = data.clone();
        let b = on_rt(move || async move {
            let (mut rd, mut wr, file) = from_a.recv_timeout(T5).unwrap();
            // Still in flight at the move: A has not run since it polled them.
            assert!(
                poll_noop(rd.as_mut()).is_pending(),
                "read done before the move"
            );
            assert!(
                poll_noop(wr.as_mut()).is_pending(),
                "write done before the move"
            );
            polled_tx.send(()).unwrap();
            let got = timeout(T5, rd).await.expect("read_bytes_at hung");
            assert!(got[..] == expect[..]);
            timeout(T5, wr).await.expect("write_all_at_owned hung");
            let tail = file.read_bytes_at(64 << 10, len as u64).await.unwrap();
            assert!(tail.iter().all(|&b| b == 0xAB) && tail.len() == 64 << 10);
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        a.join().unwrap();
    });
}

/// (P)/(R) Owned mode: a `write_all_at_owned` future polled once on A, dropped mid-write on
/// another thread together with the last `File` handle while A does not run: the write keeps
/// going once A runs, lands, and the fd is closed once. The closer is A (best-effort
/// double-close check, see [`FdId::occupy`]).
#[cfg(feature = "bytes")]
fn owned_write_dropped(how: Dropper) {
    use bytes::Bytes;

    type Fut = Pin<Box<dyn Future<Output = ()> + Send>>;
    let t = tempfile_with(b"");
    let path = t.path().to_owned();
    let data = pattern(2 << 20);
    let (to_main, from_a) = mpsc::channel::<(Fut, RawFd)>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let src = Bytes::from(data.clone());
    let a = on_rt(move || async move {
        let file = open_rw(&path).await;
        let fd = file.as_raw_fd();
        let mut wr: Fut = Box::pin(async move {
            let (res, _) = file.write_all_at_owned(src, 0).await;
            res.unwrap()
        });
        assert_send(&wr);
        assert!(poll_noop(wr.as_mut()).is_pending());
        to_main.send((wr, fd)).unwrap();
        go_rx.recv_timeout(T5).unwrap();
        until(&done_rx).await;
    });
    let (wr, fd) = from_a.recv_timeout(T5).unwrap();
    let id = FdId::of(fd);
    drop_on(how, wr);
    // A has not run since: the write's task (spawned on A, not yet run) holds the fd.
    assert!(id.is_open(), "fd closed with an owned write still to run");
    go_tx.send(()).unwrap();
    id.wait_closed();
    let sentinels = id.occupy();
    thread::sleep(Duration::from_millis(30));
    done_tx.send(()).unwrap();
    a.join().unwrap();
    sentinels.check();
    assert!(
        std::fs::read(t.path()).unwrap() == data,
        "orphaned write lost"
    );
}

#[cfg(feature = "bytes")]
#[test]
fn owned_write_dropped_on_plain_thread() {
    case("owned_write_dropped_on_plain_thread", || {
        owned_write_dropped(Dropper::Plain)
    });
}

#[cfg(feature = "bytes")]
#[test]
fn owned_write_dropped_on_runtime_thread() {
    case("owned_write_dropped_on_runtime_thread", || {
        owned_write_dropped(Dropper::Runtime)
    });
}

// ---- JoinHandle ----

/// (M) Handles of a task still running and of one already done, spawned on A, awaited on B.
#[test]
fn join_handle_awaited_on_other_runtime() {
    case("join_handle_awaited_on_other_runtime", || {
        type H = monoio::task::JoinHandle<u32>;
        let (to_b, from_a) = mpsc::channel::<(H, H)>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        // The running task ends only once B polled its handle (so B's waker is the one A wakes).
        let release = Arc::new(AtomicBool::new(false));
        let r = release.clone();
        let a = on_rt(move || async move {
            let running = monoio::spawn(async move {
                while !r.load(Ordering::SeqCst) {
                    sleep(Duration::from_millis(1)).await;
                }
                42
            });
            let finished = monoio::spawn(async { 7 });
            while !finished.is_finished() {
                sleep(Duration::from_millis(1)).await;
            }
            to_b.send((running, finished)).unwrap();
            until(&done_rx).await;
        });
        let b = on_rt(move || async move {
            let (mut running, finished) = from_a.recv_timeout(T5).unwrap();
            assert!(!running.is_finished());
            assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut running).poll(cx).is_pending())).await);
            release.store(true, Ordering::SeqCst);
            assert_eq!(timeout(T5, running).await.unwrap().unwrap(), 42);
            assert_eq!(timeout(T5, finished).await.unwrap().unwrap(), 7);
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        a.join().unwrap();
    });
}

/// Records the thread its value is dropped on.
struct DropOn(Arc<Mutex<Option<thread::ThreadId>>>);

impl Drop for DropOn {
    fn drop(&mut self) {
        *self.0.lock().unwrap() = Some(thread::current().id());
    }
}

/// (M) A pending task spawned on A, aborted and awaited from B: a cancelled `JoinError`, and
/// the task's future is dropped on A (its thread), not on B.
#[test]
fn join_handle_aborted_from_other_runtime() {
    case("join_handle_aborted_from_other_runtime", || {
        let dropped_on = Arc::new(Mutex::new(None));
        let (to_b, from_a) = mpsc::channel::<monoio::task::JoinHandle<()>>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let d = dropped_on.clone();
        let a = on_rt(move || async move {
            let guard = DropOn(d);
            let h = monoio::spawn(async move {
                let _guard = guard;
                pending::<()>().await
            });
            to_b.send(h).unwrap();
            until(&done_rx).await;
            thread::current().id()
        });
        let b = on_rt(move || async move {
            let h = from_a.recv_timeout(T5).unwrap();
            h.abort();
            let err = timeout(T5, h).await.expect("abort lost").unwrap_err();
            assert!(err.is_cancelled(), "{err}");
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        let a_id = a.join().unwrap();
        assert_eq!(*dropped_on.lock().unwrap(), Some(a_id));
    });
}

/// (P)/(R) A handle dropped on another thread while its task runs on A: the task is detached
/// and still runs to completion on A.
fn join_handle_dropped(how: Dropper) {
    let finished = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let (to_main, from_a) = mpsc::channel::<monoio::task::JoinHandle<u32>>();
    let f = finished.clone();
    let r = release.clone();
    let a = on_rt(move || async move {
        let f2 = f.clone();
        // Ends only after the handle was dropped.
        let h = monoio::spawn(async move {
            while !r.load(Ordering::SeqCst) {
                sleep(Duration::from_millis(1)).await;
            }
            f2.store(true, Ordering::SeqCst);
            1
        });
        to_main.send(h).unwrap();
        let start = Instant::now();
        while !f.load(Ordering::SeqCst) {
            assert!(start.elapsed() < T5, "detached task never finished");
            sleep(Duration::from_millis(5)).await;
        }
    });
    let h = from_a.recv_timeout(T5).unwrap();
    drop_on(how, h);
    assert!(!finished.load(Ordering::SeqCst));
    release.store(true, Ordering::SeqCst);
    a.join().unwrap();
    assert!(finished.load(Ordering::SeqCst));
}

#[test]
fn join_handle_dropped_on_plain_thread() {
    case("join_handle_dropped_on_plain_thread", || {
        join_handle_dropped(Dropper::Plain)
    });
}

#[test]
fn join_handle_dropped_on_runtime_thread() {
    case("join_handle_dropped_on_runtime_thread", || {
        join_handle_dropped(Dropper::Runtime)
    });
}

// ---- spawn_blocking ----

fn rt_with_pool() -> Rt {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .attach_thread_pool(Box::new(monoio::blocking::DefaultThreadPool::new(2)))
        .build()
        .unwrap()
}

/// (M) A `spawn_blocking` handle made on A (its closure held until B polled), awaited on B.
#[test]
fn blocking_handle_awaited_on_other_runtime() {
    case("blocking_handle_awaited_on_other_runtime", || {
        let (to_b, from_a) = mpsc::channel::<monoio::task::JoinHandle<u32>>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        // The closure ends only once B polled the handle.
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let a = thread::spawn(move || {
            rt_with_pool().block_on(async move {
                let h = monoio::spawn_blocking(move || {
                    release_rx.recv_timeout(T5).unwrap();
                    99
                });
                to_b.send(h).unwrap();
                until(&done_rx).await;
            })
        });
        let b = on_rt(move || async move {
            let mut h = from_a.recv_timeout(T5).unwrap();
            assert!(!h.is_finished());
            assert!(poll_fn(|cx| Poll::Ready(Pin::new(&mut h).poll(cx).is_pending())).await);
            release_tx.send(()).unwrap();
            assert_eq!(timeout(T5, h).await.expect("hung").unwrap(), 99);
        });
        b.join().unwrap();
        done_tx.send(()).unwrap();
        a.join().unwrap();
    });
}

/// (P)/(R) A `spawn_blocking` handle dropped on another thread before its closure ends: the
/// closure finishes, nothing hangs.
fn blocking_handle_dropped(how: Dropper) {
    let finished = Arc::new(AtomicBool::new(false));
    let (to_main, from_a) = mpsc::channel::<monoio::task::JoinHandle<()>>();
    let (done_tx, done_rx) = mpsc::channel::<()>();
    let f = finished.clone();
    // The closure ends only after the handle was dropped.
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let a = thread::spawn(move || {
        rt_with_pool().block_on(async move {
            let h = monoio::spawn_blocking(move || {
                release_rx.recv_timeout(T5).unwrap();
                f.store(true, Ordering::SeqCst);
            });
            to_main.send(h).unwrap();
            until(&done_rx).await;
        })
    });
    let h = from_a.recv_timeout(T5).unwrap();
    drop_on(how, h);
    assert!(!finished.load(Ordering::SeqCst));
    release_tx.send(()).unwrap();
    eventually("blocking closure finished", || {
        finished.load(Ordering::SeqCst)
    });
    done_tx.send(()).unwrap();
    a.join().unwrap();
}

#[test]
fn blocking_handle_dropped_on_plain_thread() {
    case("blocking_handle_dropped_on_plain_thread", || {
        blocking_handle_dropped(Dropper::Plain)
    });
}

#[test]
fn blocking_handle_dropped_on_runtime_thread() {
    case("blocking_handle_dropped_on_runtime_thread", || {
        blocking_handle_dropped(Dropper::Runtime)
    });
}
