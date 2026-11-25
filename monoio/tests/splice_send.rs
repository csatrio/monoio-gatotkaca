//! `net::splice_send` (feature `splice`): `splice_file_to` / `SpliceFileTo` moving a file range
//! into a plain `TcpStream`, against a std peer thread: integrity at unaligned offsets, a file
//! truncated under a transfer, dropped transfers, a peer that goes away, the `EAGAIN` path, the
//! pollable state machine and the pipe pool.
//!
//! Miri does not apply to these tests: they run real io_uring and splice(2) syscalls.
#![cfg(feature = "splice")]

use std::{
    future::Future,
    io::{self, Read},
    net::SocketAddr,
    os::fd::{AsRawFd, BorrowedFd, FromRawFd},
    sync::mpsc,
    task::{Context, Poll},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use monoio::{
    fs::File,
    io::AsyncReadRent,
    net::{
        splice_send::{
            probe_writable, splice_file_to, PipePool, SpliceFd, SpliceFileTo, SpliceSink,
        },
        AcceptFlags, TcpListener, TcpStream,
    },
    uring::libc,
    IoUringDriver, RuntimeBuilder,
};
use tempfile::NamedTempFile;

/// Hang guard for one transfer (never a synchronisation: every wait below has a real signal).
const HANG_GUARD: Duration = Duration::from_secs(30);
/// Read timeout of the peer sockets (hang guard of the peer threads).
const PEER_TIMEOUT: Duration = Duration::from_secs(30);
/// Seed of the offsets and the file contents; printed by every test that uses it.
const SEED: u64 = 0x5eed_5911_ce0f_f5e7;

// ---- helpers ----

fn run<F: Future>(f: F) -> F::Output {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
        .block_on(f)
}

/// One xorshift64 step.
fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Seeded xorshift64 bytes.
fn xorshift(mut seed: u64, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        out.extend_from_slice(&next(&mut seed).to_le_bytes());
    }
    out.truncate(len);
    out
}

/// A pseudo-random offset with `offset + len <= file_len`, never 512-aligned.
fn unaligned_offset(rng: &mut u64, file_len: u64, len: u64) -> u64 {
    let room = file_len - len;
    assert!(room >= 2, "no room for an unaligned offset");
    let mut off = next(rng) % room;
    if off.is_multiple_of(512) {
        off += 1;
    }
    off
}

fn source(data: &[u8]) -> NamedTempFile {
    let f = NamedTempFile::new().unwrap();
    std::fs::write(f.path(), data).unwrap();
    f
}

fn setsockopt_int(fd: i32, opt: i32, val: i32) {
    // SAFETY: an int option on a valid socket fd; `val` outlives the call and the length is
    // its size.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            opt,
            &val as *const i32 as *const libc::c_void,
            std::mem::size_of::<i32>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
}

/// `SO_LINGER` on with a zero timeout: the close sends a RST.
fn set_linger0(fd: i32) {
    let l = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: a `linger` option on a valid socket fd; `l` outlives the call and the length is
    // its size.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &l as *const libc::linger as *const libc::c_void,
            std::mem::size_of::<libc::linger>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", io::Error::last_os_error());
}

/// Start `client` on a thread against a fresh listener and accept its connection (a plain
/// `accept`: the socket is blocking, as every monoio socket by default).
async fn accept_with<T, C>(client: C) -> (TcpStream, JoinHandle<T>)
where
    T: Send + 'static,
    C: FnOnce(SocketAddr) -> T + Send + 'static,
{
    accept_flags_with(AcceptFlags::EMPTY, client).await
}

/// [`accept_with`] with `accept4` flags on the accepted socket.
async fn accept_flags_with<T, C>(flags: AcceptFlags, client: C) -> (TcpStream, JoinHandle<T>)
where
    T: Send + 'static,
    C: FnOnce(SocketAddr) -> T + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || client(addr));
    let (tcp, _) = listener.accept_with(flags).await.unwrap();
    (tcp, handle)
}

/// `O_NONBLOCK` is set on the socket's open file.
fn is_nonblocking(fd: i32) -> bool {
    // SAFETY: `F_GETFL` takes no pointer; `fd` is open.
    let fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    assert!(fl >= 0, "{}", io::Error::last_os_error());
    fl & libc::O_NONBLOCK != 0
}

/// Wait for the peer thread without blocking the runtime; re-raise its panic.
async fn join<T>(handle: JoinHandle<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(40);
    while !handle.is_finished() {
        assert!(Instant::now() < deadline, "peer thread hung");
        monoio::time::sleep(Duration::from_millis(2)).await;
    }
    match handle.join() {
        Ok(v) => v,
        Err(p) => std::panic::resume_unwind(p),
    }
}

/// A blocking std socket connected to `addr`, with `SO_RCVBUF` set before the connect (so the
/// window it advertises matches the small buffer from the start).
fn connect(addr: SocketAddr, rcvbuf: Option<i32>) -> std::net::TcpStream {
    let SocketAddr::V4(v4) = addr else {
        panic!("IPv4 only: {addr}")
    };
    // SAFETY: socket(2) takes no pointer; the new fd is owned by `s` right away.
    let fd = unsafe { libc::socket(libc::AF_INET, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0) };
    assert!(fd >= 0, "{}", io::Error::last_os_error());
    // SAFETY: `fd` is a fresh socket nothing else owns.
    let s = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    if let Some(b) = rcvbuf {
        setsockopt_int(fd, libc::SO_RCVBUF, b);
    }
    let sin = libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: v4.port().to_be(),
        sin_addr: libc::in_addr {
            s_addr: u32::from(*v4.ip()).to_be(),
        },
        sin_zero: [0; 8],
    };
    // SAFETY: `sin` is a valid `sockaddr_in` that outlives the call, with its size as length;
    // `fd` is open (owned by `s`).
    let rc = unsafe {
        libc::connect(
            fd,
            &sin as *const libc::sockaddr_in as *const libc::sockaddr,
            std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "connect: {}", io::Error::last_os_error());
    s.set_read_timeout(Some(PEER_TIMEOUT)).unwrap();
    s
}

/// A peer that reads everything until EOF, in `piece`-sized reads with an optional pause
/// after each (a slow reader); with a `gate`, it reads nothing before the gate opens.
fn reader(
    gate: Option<mpsc::Receiver<()>>,
    rcvbuf: Option<i32>,
    piece: usize,
    pause: Option<Duration>,
) -> impl FnOnce(SocketAddr) -> Vec<u8> + Send + 'static {
    move |addr| {
        let mut s = connect(addr, rcvbuf);
        if let Some(gate) = gate {
            gate.recv_timeout(PEER_TIMEOUT)
                .expect("peer: the gate never opened");
        }
        let mut got = Vec::new();
        let mut buf = vec![0u8; piece];
        loop {
            match s.read(&mut buf) {
                Ok(0) => return got,
                Ok(n) => got.extend_from_slice(&buf[..n]),
                Err(e) => panic!("peer: read failed after {} bytes: {e}", got.len()),
            }
            if let Some(p) = pause {
                thread::sleep(p);
            }
        }
    }
}

/// `got == want`, reporting the first difference instead of dumping megabytes.
fn assert_bytes(got: &[u8], want: &[u8], what: &str) {
    if got != want {
        let first = got
            .iter()
            .zip(want)
            .position(|(a, b)| a != b)
            .unwrap_or(got.len().min(want.len()));
        panic!(
            "{what}: {} bytes received, {} expected, first difference at {first}",
            got.len(),
            want.len()
        );
    }
}

/// A sink that forwards to a `TcpStream` and counts what the transfer asked of it.
struct Counting {
    tcp: TcpStream,
    /// `splice_would_block` calls: drains that hit `EAGAIN`.
    would_block: usize,
    /// Sum of `spliced(n)`.
    spliced: u64,
    /// `splice_target` calls.
    targets: usize,
}

impl Counting {
    fn new(tcp: TcpStream) -> Self {
        Counting {
            tcp,
            would_block: 0,
            spliced: 0,
            targets: 0,
        }
    }
}

impl SpliceSink for Counting {
    fn splice_target(&mut self) -> io::Result<SpliceFd> {
        self.targets += 1;
        self.tcp.splice_target()
    }

    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.tcp.poll_splice_ready(cx)
    }

    fn splice_would_block(&mut self) {
        self.would_block += 1;
        self.tcp.splice_would_block()
    }

    fn spliced(&mut self, n: usize) {
        self.spliced += n as u64;
        self.tcp.spliced(n)
    }
}

fn state_of(t: &SpliceFileTo) -> String {
    format!("{t:?}")
}

/// Poll `t` until it ends (`Some(result)`), or until it is Pending and `stop` says so (`None`).
/// `stop` is asked after every Pending poll and every `RECHECK` (a drain blocked in the kernel
/// wakes nobody). Checks the accounting at every poll: `sent` never goes back,
/// `sent + remaining == len`, and the sink was told about exactly the bytes sent.
async fn drive(
    t: &mut SpliceFileTo,
    sink: &mut Counting,
    mut stop: impl FnMut(&SpliceFileTo, &Counting) -> bool,
) -> Option<io::Result<()>> {
    const RECHECK: Duration = Duration::from_millis(1);
    let len = t.sent() + t.remaining();
    let mut last_sent = t.sent();
    // The sink may have served earlier transfers.
    let base = sink.spliced - t.sent();
    let mut tick = Box::pin(monoio::time::sleep(RECHECK));
    let fut = std::future::poll_fn(|cx| loop {
        let r = t.poll_send(cx, sink);
        assert!(t.sent() >= last_sent, "sent went back: {t:?}");
        last_sent = t.sent();
        assert_eq!(t.sent() + t.remaining(), len, "{t:?}");
        assert_eq!(sink.spliced - base, t.sent(), "{t:?}");
        match r {
            Poll::Ready(r) => return Poll::Ready(Some(r)),
            Poll::Pending if stop(t, sink) => return Poll::Ready(None),
            Poll::Pending => {}
        }
        match tick.as_mut().poll(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(()) => tick = Box::pin(monoio::time::sleep(RECHECK)),
        }
    });
    monoio::time::timeout(HANG_GUARD, fut)
        .await
        .unwrap_or_else(|_| panic!("transfer hung: {t:?}"))
}

/// The socket polls not writable right now (its send buffer is full).
fn socket_full(tcp: &TcpStream) -> bool {
    // SAFETY: the fd is open while `tcp` lives; the borrow ends with the call.
    let fd = unsafe { BorrowedFd::borrow_raw(tcp.as_raw_fd()) };
    match probe_writable(fd) {
        Ok(()) => false,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => true,
        Err(e) => panic!("poll: {e}"),
    }
}

/// Pending with the socket's send buffer full (the peer is not reading): the drain said
/// `EAGAIN`, or the socket polls not writable (on a fresh connection that means spliced bytes
/// fill it; on a blocking socket the drain is then blocked in the kernel, `sent()` may be 0).
fn stalled(_: &SpliceFileTo, s: &Counting) -> bool {
    s.would_block > 0 || socket_full(&s.tcp)
}

fn never(_: &SpliceFileTo, _: &Counting) -> bool {
    false
}

/// One poll, its result as is.
async fn poll_once(t: &mut SpliceFileTo, sink: &mut Counting) -> Poll<io::Result<()>> {
    std::future::poll_fn(|cx| Poll::Ready(t.poll_send(cx, sink))).await
}

/// Let the runtime run a few rounds: cancelled splices complete and their tasks end.
async fn settle() {
    for _ in 0..8 {
        monoio::task::yield_now().await;
    }
    monoio::time::sleep(Duration::from_millis(20)).await;
    for _ in 0..8 {
        monoio::task::yield_now().await;
    }
}

/// A complete transfer of `data[off..off + len]` on a fresh connection: the peer gets exactly
/// those bytes, then EOF. Returns the `EAGAIN` count.
async fn send_checked(file: &File, data: &[u8], off: u64, len: u64) -> usize {
    let (tcp, peer) = accept_with(reader(None, None, 64 << 10, None)).await;
    let mut sink = Counting::new(tcp);
    let mut t = SpliceFileTo::new(file, off, len);
    assert_eq!((t.sent(), t.remaining()), (0, len));
    let res = drive(&mut t, &mut sink, never).await.expect("ended");
    res.unwrap_or_else(|e| panic!("off {off} len {len}: {e}"));
    assert_eq!((t.sent(), t.remaining()), (len, 0));
    assert_eq!(sink.spliced, len);
    assert!(
        sink.targets <= 1,
        "splice_target asked {} times",
        sink.targets
    );
    // Done: polling again repeats Ok.
    assert!(matches!(
        poll_once(&mut t, &mut sink).await,
        Poll::Ready(Ok(()))
    ));
    let would_block = sink.would_block;
    drop(sink);
    let got = join(peer).await;
    assert_bytes(
        &got,
        &data[off as usize..(off + len) as usize],
        &format!("off {off} len {len}"),
    );
    would_block
}

// ---- 1. integrity ----

/// Exactly `file[offset..offset + len]` arrives for len 0, 1, 64 KiB - 1 and 3 MiB + 17 at
/// seeded unaligned offsets; len 0 takes no pipe; every completed transfer returns its pipe
/// and the next one reuses it (the pool stays at one).
#[test]
fn integrity_at_unaligned_offsets() {
    const FILE_LEN: usize = (4 << 20) + 4099;
    let data = xorshift(SEED, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0x1111;
        let cases = [0u64, 1, (64 << 10) - 1, (3 << 20) + 17, 0];
        for (i, len) in cases.into_iter().enumerate() {
            let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
            println!("integrity: seed {SEED:#x} case {i}: offset {off} len {len}");
            let idle = PipePool::idle();
            send_checked(&file, &data, off, len).await;
            if len == 0 {
                assert_eq!(PipePool::idle(), idle, "len 0 touched the pool");
            } else {
                assert_eq!(PipePool::idle(), 1, "the drained pipe went back (once)");
            }
        }
    });
}

/// `splice_file_to` (the async fn) on a plain `TcpStream`, > 1 MiB at an unaligned offset.
#[test]
fn async_fn_on_tcp_stream() {
    const FILE_LEN: usize = (2 << 20) + 77;
    let data = xorshift(SEED ^ 2, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0x2222;
        let len = (1 << 20) + 4097;
        let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        println!("async fn: seed {SEED:#x} offset {off} len {len}");
        let (mut tcp, peer) = accept_with(reader(None, None, 64 << 10, None)).await;
        monoio::time::timeout(HANG_GUARD, splice_file_to(&file, off, len, &mut tcp))
            .await
            .expect("transfer hung")
            .unwrap();
        assert_eq!(PipePool::idle(), 1);
        drop(tcp);
        let got = join(peer).await;
        assert_bytes(&got, &data[off as usize..(off + len) as usize], "async fn");
    });
}

// ---- 2. truncation ----

/// A 4 MiB transfer stalls on a full socket, the file is cut to 1 MiB, the peer reads: the
/// transfer ends with `UnexpectedEof` (no hang), its pipe does not go back to the pool, the
/// peer got exactly the `sent()` bytes, the first ones intact, and a further poll fails again.
#[test]
fn truncated_file_is_unexpected_eof() {
    const FILE_LEN: usize = 4 << 20;
    const CUT: u64 = 1 << 20;
    let data = xorshift(SEED ^ 3, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        // A pipe in the pool first: the transfer takes it and must not give it back.
        send_checked(&file, &data, 5, 1000).await;
        assert_eq!(PipePool::idle(), 1);

        let (go, gate) = mpsc::channel();
        let (tcp, peer) = accept_with(reader(Some(gate), Some(16 << 10), 64 << 10, None)).await;
        setsockopt_int(tcp.as_raw_fd(), libc::SO_SNDBUF, 16 << 10);
        let mut sink = Counting::new(tcp);
        let len = FILE_LEN as u64;
        let mut t = SpliceFileTo::new(&file, 0, len);
        assert!(drive(&mut t, &mut sink, stalled).await.is_none());
        assert_eq!(PipePool::idle(), 0, "the transfer holds the pooled pipe");
        // Still more than a pipe's worth to fill from beyond the cut.
        assert!(t.remaining() > CUT, "{t:?}");
        println!("truncation: stalled at {t:?}, {} EAGAIN", sink.would_block);

        std::fs::OpenOptions::new()
            .write(true)
            .open(tmp.path())
            .unwrap()
            .set_len(CUT)
            .unwrap();
        go.send(()).unwrap();
        let err = drive(&mut t, &mut sink, never)
            .await
            .expect("ended")
            .expect_err("a truncated file can't complete");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{err}");
        assert!(t.sent() < len);
        assert_eq!(PipePool::idle(), 0, "a failed transfer returned its pipe");
        // Over: polling again fails again.
        match poll_once(&mut t, &mut sink).await {
            Poll::Ready(Err(_)) => {}
            other => panic!("poll after the error: {other:?}"),
        }
        assert_eq!(PipePool::idle(), 0);
        let sent = t.sent();
        drop(sink);
        let got = join(peer).await;
        assert_eq!(got.len() as u64, sent, "peer got other than sent()");
        let intact = got.len().min(CUT as usize);
        assert_bytes(&got[..intact], &data[..intact], "truncation prefix");
    });
}

// ---- 3. dropped transfers ----

/// Dropped while stalled on a full socket (bytes sent, a drain waiting): no panic, the pipe is
/// not pooled, the peer gets an intact prefix; then a fresh transfer delivers intact data and
/// pools one pipe, and a further one reuses it.
#[test]
fn dropped_mid_transfer_then_fresh_transfers_reuse_pipe() {
    const FILE_LEN: usize = (4 << 20) + 1234;
    let data = xorshift(SEED ^ 4, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0x4444;
        let len = (3 << 20) + 5;
        let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        println!("drop: seed {SEED:#x} offset {off} len {len}");

        let (go, gate) = mpsc::channel();
        let (tcp, peer) = accept_with(reader(Some(gate), Some(16 << 10), 64 << 10, None)).await;
        setsockopt_int(tcp.as_raw_fd(), libc::SO_SNDBUF, 16 << 10);
        let mut sink = Counting::new(tcp);
        let mut t = SpliceFileTo::new(&file, off, len);
        let idle = PipePool::idle();
        assert!(drive(&mut t, &mut sink, stalled).await.is_none());
        let sent = t.sent();
        assert!(
            (sent > 0 || state_of(&t).contains("\"draining\"")) && sent < len,
            "neither bytes sent nor a drain in flight: {t:?}"
        );
        drop(t);
        settle().await;
        assert_eq!(PipePool::idle(), idle, "a dropped transfer pooled its pipe");
        // The stream must be closed after a dropped transfer.
        drop(sink);
        go.send(()).unwrap();
        let got = join(peer).await;
        assert!(got.len() as u64 >= sent, "{} < {sent}", got.len());
        assert!(got.len() as u64 <= len);
        assert_bytes(
            &got,
            &data[off as usize..off as usize + got.len()],
            "prefix after drop",
        );

        // A fresh transfer: intact, and its pipe pooled.
        let off2 = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        println!("drop: fresh offset {off2} len {len}");
        send_checked(&file, &data, off2, len).await;
        assert_eq!(PipePool::idle(), 1);

        // A further one takes that pipe (the pool is empty while it runs) and returns it.
        let off3 = unaligned_offset(&mut rng, FILE_LEN as u64, 70_000);
        let (tcp, peer) = accept_with(reader(None, None, 64 << 10, None)).await;
        let mut sink = Counting::new(tcp);
        let mut t = SpliceFileTo::new(&file, off3, 70_000);
        assert!(poll_once(&mut t, &mut sink).await.is_pending());
        assert_eq!(PipePool::idle(), 0, "the pooled pipe was not reused");
        drive(&mut t, &mut sink, never).await.unwrap().unwrap();
        assert_eq!(PipePool::idle(), 1);
        drop(sink);
        let got = join(peer).await;
        assert_bytes(
            &got,
            &data[off3 as usize..off3 as usize + 70_000],
            "reused pipe",
        );
    });
}

/// Dropped while the fill (file → pipe) is in flight, before and after the runtime submitted
/// it, and while a drain (pipe → socket) is in flight: no panic, the pipe taken from the pool
/// does not come back, the runtime goes on, and the next transfer is intact.
#[test]
fn dropped_while_filling_or_draining() {
    const FILE_LEN: usize = (3 << 20) + 99;
    let data = xorshift(SEED ^ 5, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0x5555;
        let len = (2 << 20) + 3;

        for round in 0..3 {
            // A pipe in the pool for the transfer to take.
            send_checked(&file, &data, 1, 4096).await;
            assert_eq!(PipePool::idle(), 1);
            let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
            println!("drop in flight: seed {SEED:#x} round {round} offset {off} len {len}");
            let (tcp, peer) = accept_with(reader(None, None, 64 << 10, None)).await;
            let mut sink = Counting::new(tcp);
            let mut t = SpliceFileTo::new(&file, off, len);
            assert!(poll_once(&mut t, &mut sink).await.is_pending());
            assert!(state_of(&t).contains("\"filling\""), "{t:?}");
            assert_eq!(PipePool::idle(), 0);
            match round {
                // Dropped before the runtime ran: the op is queued, not yet submitted.
                0 => {}
                // One runtime round: the fill is submitted (in flight or done).
                1 => monoio::task::yield_now().await,
                // Polled until a drain is in flight.
                _ => {
                    let r = drive(&mut t, &mut sink, |t, _| {
                        state_of(t).contains("\"draining\"")
                    })
                    .await;
                    assert!(r.is_none(), "ended before a drain was in flight: {t:?}");
                }
            }
            drop(t);
            settle().await;
            assert_eq!(
                PipePool::idle(),
                0,
                "round {round}: the dropped pipe came back"
            );
            drop(sink);
            let got = join(peer).await;
            assert!(got.len() as u64 <= len);
            assert_bytes(
                &got,
                &data[off as usize..off as usize + got.len()],
                "prefix after drop",
            );
        }
        // The runtime and the pool still work.
        let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        send_checked(&file, &data, off, len).await;
        assert_eq!(PipePool::idle(), 1);
    });
}

// ---- 4. peer close ----

#[derive(Clone, Copy, Debug, PartialEq)]
enum PeerClose {
    /// Closed (FIN) before the transfer starts.
    FinBefore,
    /// Reset (`SO_LINGER` 0) before the transfer starts.
    RstBefore,
    /// Reads 64 KiB, then closes with data unread (the kernel resets).
    CloseDuring,
    /// Reads 64 KiB, then resets (`SO_LINGER` 0).
    RstDuring,
}

const PEER_CLOSE_CASES: [PeerClose; 4] = [
    PeerClose::FinBefore,
    PeerClose::RstBefore,
    PeerClose::CloseDuring,
    PeerClose::RstDuring,
];

/// An 8 MiB transfer to a peer that goes away: `BrokenPipe` or `ConnectionReset`, no hang,
/// the pipe is not pooled.
fn peer_close(kind: PeerClose) {
    const FILE_LEN: usize = 8 << 20;
    const READ: usize = 64 << 10;
    let data = xorshift(SEED ^ 6, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let off = 4097u64;
        let len = FILE_LEN as u64 - off;
        let expect = data[off as usize..off as usize + READ].to_vec();
        let (mut tcp, peer) = accept_with(move |addr| {
            let mut s = connect(addr, Some(64 << 10));
            if matches!(kind, PeerClose::RstBefore | PeerClose::RstDuring) {
                set_linger0(s.as_raw_fd());
            }
            if matches!(kind, PeerClose::CloseDuring | PeerClose::RstDuring) {
                let mut got = vec![0u8; READ];
                s.read_exact(&mut got).unwrap();
                assert_bytes(&got, &expect, "before the close");
            }
            drop(s);
        })
        .await;
        setsockopt_int(tcp.as_raw_fd(), libc::SO_SNDBUF, 64 << 10);
        if matches!(kind, PeerClose::FinBefore | PeerClose::RstBefore) {
            join(peer).await;
            // Wait until our side saw the close (EOF or the reset).
            let (res, _) = monoio::time::timeout(HANG_GUARD, tcp.read(vec![0u8; 64]))
                .await
                .expect("the peer's close never arrived");
            match res {
                Ok(0) | Err(_) => {}
                Ok(n) => panic!("{kind:?}: the peer sent {n} bytes"),
            }
            let mut sink = Counting::new(tcp);
            let mut t = SpliceFileTo::new(&file, off, len);
            let err = drive(&mut t, &mut sink, never)
                .await
                .expect("ended")
                .expect_err("sent to a closed peer");
            check_disconnect(kind, &err);
            assert!(t.sent() < len);
            assert_eq!(
                PipePool::idle(),
                0,
                "{kind:?}: a failed transfer pooled its pipe"
            );
        } else {
            let mut sink = Counting::new(tcp);
            let mut t = SpliceFileTo::new(&file, off, len);
            let err = drive(&mut t, &mut sink, never)
                .await
                .expect("ended")
                .expect_err("the peer went away mid-transfer");
            check_disconnect(kind, &err);
            assert!(t.sent() >= READ as u64 && t.sent() < len, "{t:?}");
            assert_eq!(
                PipePool::idle(),
                0,
                "{kind:?}: a failed transfer pooled its pipe"
            );
            join(peer).await;
        }
        println!("{kind:?}: ok");
    });
}

fn check_disconnect(kind: PeerClose, err: &io::Error) {
    assert!(
        matches!(
            err.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
        ),
        "{kind:?}: {:?} {err}",
        err.kind()
    );
}

#[test]
fn peer_fin_before_transfer() {
    peer_close(PeerClose::FinBefore);
}

#[test]
fn peer_rst_before_transfer() {
    peer_close(PeerClose::RstBefore);
}

#[test]
fn peer_close_during_transfer() {
    peer_close(PeerClose::CloseDuring);
}

#[test]
fn peer_rst_during_transfer() {
    peer_close(PeerClose::RstDuring);
}

const SIGPIPE_CHILD: &str = "MONOIO_SPLICE_SEND_SIGPIPE_CHILD";

/// Runs only in the child process of `peer_close_with_default_sigpipe`: every peer-close case
/// with `SIGPIPE` at its default action (terminate), not ignored as the Rust runtime sets it.
#[test]
fn peer_close_sigpipe_child() {
    if std::env::var_os(SIGPIPE_CHILD).is_none() {
        return;
    }
    // SAFETY: `signal` with a valid signal number and `SIG_DFL`; no handler code is installed.
    let prev = unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    assert_ne!(prev, libc::SIG_ERR);
    for kind in PEER_CLOSE_CASES {
        peer_close(kind);
    }
    println!("sigpipe child ok");
}

/// The splice into a dead socket must not kill the process with `SIGPIPE`, even where
/// `SIGPIPE` is not ignored.
#[test]
fn peer_close_with_default_sigpipe() {
    use std::os::unix::process::ExitStatusExt;
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "peer_close_sigpipe_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SIGPIPE_CHILD, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_ne!(
        out.status.signal(),
        Some(libc::SIGPIPE),
        "child killed by SIGPIPE\n{stdout}\n{stderr}"
    );
    assert!(
        out.status.success(),
        "child failed: {}\n{stdout}\n{stderr}",
        out.status
    );
    assert!(stdout.contains("sigpipe child ok"), "{stdout}\n{stderr}");
}

// ---- 5. EAGAIN ----

/// A slow reader behind small buffers. The peer reads nothing until the transfer stalls on the
/// full socket, then reads 4 KiB at a time with pauses. The data must stay intact. On a
/// non-blocking socket the drain must have hit `EAGAIN` (counted through the sink's
/// `splice_would_block`) and gone on after write readiness; on a blocking one it waits in the
/// kernel instead and never sees `EAGAIN`.
fn slow_reader(flags: AcceptFlags) {
    const FILE_LEN: usize = (2 << 20) + 555;
    let data = xorshift(SEED ^ 7, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0x7777;
        let len = (1 << 20) + 333;
        let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        let (go, gate) = mpsc::channel();
        let (tcp, peer) = accept_flags_with(
            flags,
            reader(
                Some(gate),
                Some(8 << 10),
                4096,
                Some(Duration::from_micros(500)),
            ),
        )
        .await;
        let nonblocking = is_nonblocking(tcp.as_raw_fd());
        println!("eagain: seed {SEED:#x} offset {off} len {len}, socket O_NONBLOCK: {nonblocking}");
        setsockopt_int(tcp.as_raw_fd(), libc::SO_SNDBUF, 8 << 10);
        let mut sink = Counting::new(tcp);
        let mut t = SpliceFileTo::new(&file, off, len);
        assert!(drive(&mut t, &mut sink, stalled).await.is_none());
        let first = sink.would_block;
        println!("eagain: stalled at {t:?} after {first} EAGAIN");
        go.send(()).unwrap();
        drive(&mut t, &mut sink, never).await.unwrap().unwrap();
        println!(
            "eagain: {} EAGAIN in total ({first} before the reader started), O_NONBLOCK {nonblocking}",
            sink.would_block
        );
        assert_eq!(PipePool::idle(), 1);
        let would_block = sink.would_block;
        drop(sink);
        let got = join(peer).await;
        assert_bytes(&got, &data[off as usize..(off + len) as usize], "eagain");
        if nonblocking {
            assert!(
                would_block >= 1,
                "no EAGAIN on a full non-blocking socket: the drain did not wait for write \
                 readiness"
            );
        } else {
            // A blocking socket: the drain waits for space inside the io-wq worker (see the
            // module docs of `net::splice_send`), so the readiness path is never taken.
            assert_eq!(would_block, 0, "EAGAIN on a blocking socket");
        }
    });
}

/// A socket accepted with `SOCK_NONBLOCK`.
#[test]
fn slow_reader_eagain_nonblocking_socket() {
    slow_reader(AcceptFlags::NONBLOCK);
}

/// A socket from a plain `accept` (monoio's default: blocking): intact data, no `EAGAIN`.
#[test]
fn slow_reader_blocking_socket() {
    slow_reader(AcceptFlags::EMPTY);
}

/// A direct-only socket (`accept_direct` with `SOCK_NONBLOCK`: no fd, only a fixed-file slot)
/// behind a slow reader. The drain hits `EAGAIN`, and the sink must clear the readiness without
/// an fd to probe (it once passed -1 to `BorrowedFd::borrow_raw`, which panics); the transfer
/// then goes on after write readiness, and the data stays intact.
#[test]
fn slow_reader_eagain_direct_socket() {
    const FILE_LEN: usize = (1 << 20) + 777;
    let data = xorshift(SEED ^ 11, FILE_LEN);
    let tmp = source(&data);
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .with_fixed_files(4)
        .build()
        .unwrap();
    rt.block_on(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let mut rng = SEED ^ 0xd1ec7;
        let len = (512 << 10) + 3;
        let off = unaligned_offset(&mut rng, FILE_LEN as u64, len);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // A direct-only socket takes no plain socket option: it inherits the listener's.
        setsockopt_int(listener.as_raw_fd(), libc::SO_SNDBUF, 8 << 10);
        let addr = listener.local_addr().unwrap();
        let (go, gate) = mpsc::channel();
        let read = reader(
            Some(gate),
            Some(8 << 10),
            4096,
            Some(Duration::from_micros(500)),
        );
        let peer = thread::spawn(move || read(addr));
        let (tcp, _) = listener
            .accept_direct_with(AcceptFlags::NONBLOCK)
            .await
            .unwrap();
        assert!(tcp.is_direct() && tcp.as_raw_fd() == -1);
        println!("eagain direct: seed {SEED:#x} offset {off} len {len}");
        let mut sink = Counting::new(tcp);
        let mut t = SpliceFileTo::new(&file, off, len);
        assert!(drive(&mut t, &mut sink, |_, s| s.would_block > 0)
            .await
            .is_none());
        go.send(()).unwrap();
        drive(&mut t, &mut sink, never).await.unwrap().unwrap();
        println!("eagain direct: {} EAGAIN in total", sink.would_block);
        assert_eq!(PipePool::idle(), 1);
        drop(sink);
        let got = join(peer).await;
        assert_bytes(
            &got,
            &data[off as usize..(off + len) as usize],
            "eagain direct",
        );
    });
}

// ---- 6. the state machine ----

/// `poll_send` through `poll_fn`: `sent`/`remaining` before, during and after; a poll after
/// success is Ok again, a poll after an error is an error again; len 0 and an offset past
/// `i64::MAX` take no pipe; a range past the end of the file fails with `UnexpectedEof` after
/// sending what exists, and loses its pipe.
#[test]
fn state_machine_poll_api() {
    const FILE_LEN: usize = (1 << 20) + 10_000;
    let data = xorshift(SEED ^ 8, FILE_LEN);
    let tmp = source(&data);
    run(async move {
        PipePool::clear();
        let file = File::open(tmp.path()).await.unwrap();
        let (tcp, peer) = accept_with(reader(None, None, 64 << 10, None)).await;
        let mut sink = Counting::new(tcp);
        let mut want = Vec::new();

        // Complete.
        let (off, len) = (3u64, (1u64 << 20) + 5);
        let mut t = SpliceFileTo::new(&file, off, len);
        assert_eq!((t.sent(), t.remaining()), (0, len));
        assert_eq!(PipePool::idle(), 0);
        let mut polls = 0;
        let res = monoio::time::timeout(
            HANG_GUARD,
            std::future::poll_fn(|cx| {
                polls += 1;
                let r = t.poll_send(cx, &mut sink);
                assert_eq!(t.sent() + t.remaining(), len);
                r
            }),
        )
        .await
        .expect("hung");
        res.unwrap();
        assert!(polls > 1, "a > 1 MiB transfer completed in {polls} poll");
        assert_eq!((t.sent(), t.remaining()), (len, 0));
        want.extend_from_slice(&data[off as usize..(off + len) as usize]);
        for _ in 0..2 {
            assert!(matches!(
                poll_once(&mut t, &mut sink).await,
                Poll::Ready(Ok(()))
            ));
        }
        assert_eq!(PipePool::idle(), 1);

        // Len 0: Ok at the first poll, no pipe taken.
        let mut t = SpliceFileTo::new(&file, 17, 0);
        assert_eq!((t.sent(), t.remaining()), (0, 0));
        assert!(matches!(
            poll_once(&mut t, &mut sink).await,
            Poll::Ready(Ok(()))
        ));
        assert!(matches!(
            poll_once(&mut t, &mut sink).await,
            Poll::Ready(Ok(()))
        ));
        assert_eq!(PipePool::idle(), 1);

        // offset + len past i64::MAX: InvalidInput before any pipe is taken, then an error again.
        let mut t = SpliceFileTo::new(&file, i64::MAX as u64, 1);
        match poll_once(&mut t, &mut sink).await {
            Poll::Ready(Err(e)) => assert_eq!(e.kind(), io::ErrorKind::InvalidInput, "{e}"),
            other => panic!("offset past i64::MAX: {other:?}"),
        }
        assert!(matches!(
            poll_once(&mut t, &mut sink).await,
            Poll::Ready(Err(_))
        ));
        assert_eq!(PipePool::idle(), 1);

        // Past the end of the file: the 10 existing bytes go out, then UnexpectedEof; the pooled
        // pipe it took is closed.
        let off = FILE_LEN as u64 - 10;
        let mut t = SpliceFileTo::new(&file, off, 20);
        let err = drive(&mut t, &mut sink, never)
            .await
            .expect("ended")
            .expect_err("past the end");
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof, "{err}");
        assert_eq!((t.sent(), t.remaining()), (10, 10));
        want.extend_from_slice(&data[off as usize..]);
        for _ in 0..2 {
            match poll_once(&mut t, &mut sink).await {
                Poll::Ready(Err(_)) => {}
                other => panic!("poll after the error: {other:?}"),
            }
        }
        assert_eq!(PipePool::idle(), 0, "a failed transfer pooled its pipe");

        drop(sink);
        let got = join(peer).await;
        assert_bytes(&got, &want, "state machine");
    });
}

// ---- 8. Send ----

#[cfg(feature = "sync")]
fn assert_send<T: Send>(_: &T) {}

/// Type-checked only: the future of `splice_file_to` into a `TcpStream` is `Send`.
#[cfg(feature = "sync")]
#[allow(dead_code)]
fn splice_file_to_future_is_send(file: &File, tcp: &mut TcpStream) {
    assert_send(&splice_file_to(file, 0, 1, tcp));
}

#[cfg(feature = "sync")]
#[test]
fn transfer_types_are_send() {
    fn send<T: Send>() {}
    send::<SpliceFileTo>();
    send::<SpliceFd>();
    let _ = splice_file_to_future_is_send as fn(&File, &mut TcpStream);
}
