//! Send a file range to a socket without copying the payload (feature `splice`): page cache →
//! pipe → socket through `IORING_OP_SPLICE`, with a per-thread pool of pipes.
//!
//! [`splice_file_to`] (async) and [`SpliceFileTo`] (the same as a pollable state machine, for
//! callers that only have `poll_*` hooks) move `len` bytes of a [`File`] starting at `offset`
//! into a [`SpliceSink`]: a cleartext [`TcpStream`](crate::net::TcpStream), a
//! [`KtlsStream`](crate::net::ktls::KtlsStream) (the kernel encrypts straight from the page
//! cache), or any stream that implements the trait (the `tokio` shim's `TcpStream`).
//!
//! # How a transfer runs
//! It alternates two splices, one at a time, on a pipe taken from the [`PipePool`]:
//! 1. **fill**: file → pipe, at most the pipe's capacity, at the explicit file offset (the file
//!    has no cursor). It only runs on an empty pipe, so it never waits for pipe space. A fill that
//!    moves 0 bytes means the file ends before `offset + len` (it was truncated): the transfer
//!    fails with [`UnexpectedEof`](io::ErrorKind::UnexpectedEof) instead of waiting.
//! 2. **drain**: pipe → socket, asking for exactly the bytes in the pipe, until it is empty. On a
//!    non-blocking socket (`O_NONBLOCK`: every socket of the `tokio` shim, and a kTLS stream made
//!    from one) a full send buffer gives `EAGAIN` (nothing moved): the transfer waits for write
//!    readiness (see [`SpliceSink::splice_would_block`]) and tries again. Short splices just loop.
//!
//!    The socket's own mode decides this (`SPLICE_F_NONBLOCK` only concerns the pipe). An engine
//!    socket from a plain `accept`/`connect` is blocking: there a drain into a full socket waits
//!    for space inside its io-wq worker and never returns `EAGAIN`. It is still correct (the
//!    bytes arrive intact), but every stalled transfer holds a worker, and a dropped transfer
//!    frees it only with feature `async-cancel` (the cancel interrupts the worker); without it
//!    the splice runs on until the peer reads or goes away, and keeps the socket open until
//!    then. Accept with [`AcceptFlags::NONBLOCK`](crate::net::AcceptFlags::NONBLOCK) to avoid
//!    that (the `tokio` shim does: its sockets are non-blocking and its engine has no
//!    `async-cancel`, so a dropped splice there always ends on its own, quickly).
//!
//!    A socket that polls writable but keeps refusing the splice with `EAGAIN` (memory
//!    pressure) makes the transfer retry at once, as the engine's other readiness writes do.
//!
//! # Pipes and cancellation
//! A pipe goes back to the pool only after a transfer that completed: the pipe was drained to
//! empty (the bytes moved add up and `FIONREAD` says 0) and no splice is in flight. On any error,
//! or when the transfer is dropped part way, its content is unknown, so the pipe is closed
//! instead. A dropped transfer drops its splice op in flight: the engine keeps the op's own
//! references to the file, the pipe and the socket open until its completion arrives (and, with
//! feature `async-cancel`, cancels it), so no fd is closed (or reused) under the kernel. No user
//! memory is ever handed to the kernel: the payload stays in page-cache pages the pipe
//! references.
//!
//! The pool keeps only pipes that got the full [`PIPE_SIZE`]: [`POOL_MAX_IDLE`] per thread and
//! [`POOL_MAX_IDLE_TOTAL`] in the process, because idle pipes still count against the user's
//! `pipe-user-pages-soft` (16384 pages by default, 64 such pipes for every process of the user);
//! past that limit new pipes only get 2 slots (8 KiB), and those are closed after use instead of
//! pooled.
//!
//! # The file
//! The splice reads the page cache, so the bytes are those of the file as the kernel has it:
//! writes still staged in this process (an owned-mode [`File`] not yet flushed) are not seen.
//! An `O_DIRECT` file works, but the kernel then copies through a buffer of its own.
//!
//! # Cost
//! Every `IORING_OP_SPLICE` runs in an io-wq worker (see
//! [`File::splice_to_pipe`](crate::fs::File::splice_to_pipe)); this is meant for large files.

use std::{
    cell::RefCell,
    fmt,
    future::Future,
    io,
    os::fd::{AsRawFd, BorrowedFd, IntoRawFd, OwnedFd},
    pin::Pin,
    sync::atomic::{AtomicUsize, Ordering},
    task::{Context, Poll},
};

use crate::{
    driver::{op::Op, shared_fd::SharedFd},
    fs::File,
    io::{as_fd::AsWriteFd, Interest},
    net::unix::{new_pipe, Pipe},
    task::JoinHandle,
};

/// Capacity asked for every new pipe (`F_SETPIPE_SZ`, best effort: an unprivileged process
/// gets at most `/proc/sys/fs/pipe-max-size`, 1 MiB by default, and less once its pipe pages
/// pass `pipe-user-pages-soft`). The capacity a pipe really has is read back and used.
pub const PIPE_SIZE: usize = 1 << 20;

/// Most idle pipes the pool of one thread keeps; a pipe returned to a full pool is closed.
pub const POOL_MAX_IDLE: usize = 4;

/// Most idle pipes all the pools of the process keep together (16 MiB of pipe pages).
pub const POOL_MAX_IDLE_TOTAL: usize = 16;

/// Idle pipes in all the pools of the process.
static POOL_IDLE_TOTAL: AtomicUsize = AtomicUsize::new(0);

/// A pipe of the pool: both ends and the capacity the kernel granted.
struct PooledPipe {
    rx: Pipe,
    tx: Pipe,
    cap: u32,
    /// `F_SETPIPE_SZ` granted [`PIPE_SIZE`]: only such pipes are pooled.
    full: bool,
}

impl fmt::Debug for PooledPipe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledPipe")
            .field("rx", &self.rx.as_raw_fd())
            .field("tx", &self.tx.as_raw_fd())
            .field("cap", &self.cap)
            .finish()
    }
}

impl PooledPipe {
    fn new() -> io::Result<Self> {
        let (rx, tx) = new_pipe()?;
        // SAFETY: `fcntl(F_SETPIPE_SZ)` on an fd `tx` keeps open; it takes no pointer. Failing
        // (EPERM above pipe-max-size or past pipe-user-pages-soft) leaves the pipe as it is,
        // which works, only with smaller splices.
        let set =
            unsafe { libc::fcntl(tx.as_raw_fd(), libc::F_SETPIPE_SZ, PIPE_SIZE as libc::c_int) };
        // SAFETY: as above; `F_GETPIPE_SZ` only returns the capacity.
        let cap = unsafe { libc::fcntl(tx.as_raw_fd(), libc::F_GETPIPE_SZ) };
        if cap <= 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(PooledPipe {
            rx,
            tx,
            cap: cap as u32,
            full: set >= 0 && cap as usize >= PIPE_SIZE,
        })
    }

    /// Bytes in the pipe right now (`FIONREAD`).
    fn queued(&self) -> io::Result<usize> {
        let mut n: libc::c_int = 0;
        // SAFETY: `FIONREAD` writes one `c_int` through the pointer, which points at `n`; the fd
        // is open while `self.rx` lives.
        let r = unsafe { libc::ioctl(self.rx.as_raw_fd(), libc::FIONREAD, &mut n) };
        if r < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(n as usize)
    }
}

/// The idle pipes of one thread; their count is part of [`POOL_IDLE_TOTAL`] until they leave.
struct LocalPool(Vec<PooledPipe>);

impl LocalPool {
    fn pop(&mut self) -> Option<PooledPipe> {
        let p = self.0.pop()?;
        POOL_IDLE_TOTAL.fetch_sub(1, Ordering::Relaxed);
        Some(p)
    }

    /// Keep `pipe` if both bounds allow it, else hand it back (to be closed).
    fn push(&mut self, pipe: PooledPipe) -> Option<PooledPipe> {
        if self.0.len() >= POOL_MAX_IDLE {
            return Some(pipe);
        }
        // Reserve one place of the process-wide bound (only a count: Relaxed is enough).
        let mut n = POOL_IDLE_TOTAL.load(Ordering::Relaxed);
        loop {
            if n >= POOL_MAX_IDLE_TOTAL {
                return Some(pipe);
            }
            match POOL_IDLE_TOTAL.compare_exchange_weak(
                n,
                n + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(now) => n = now,
            }
        }
        self.0.push(pipe);
        None
    }

    fn take_all(&mut self) -> Vec<PooledPipe> {
        POOL_IDLE_TOTAL.fetch_sub(self.0.len(), Ordering::Relaxed);
        std::mem::take(&mut self.0)
    }
}

impl Drop for LocalPool {
    /// Thread exit: the pipes close, and leave the process-wide count.
    fn drop(&mut self) {
        drop(self.take_all());
    }
}

thread_local! {
    static POOL: RefCell<LocalPool> = const { RefCell::new(LocalPool(Vec::new())) };
}

/// The pipes of the current thread (one pool per thread, so per core under the per-core
/// launcher), bounded to [`POOL_MAX_IDLE`] idle pipes per thread and [`POOL_MAX_IDLE_TOTAL`] per
/// process. A transfer takes one, or creates a fresh one (`pipe2(O_CLOEXEC)`, [`PIPE_SIZE`] best
/// effort) when the pool is empty, and gives it back only drained (see the module docs). The
/// number of pipes in use is not bounded: each running transfer has its own.
#[derive(Debug, Clone, Copy)]
pub struct PipePool;

impl PipePool {
    /// Idle pipes in the current thread's pool.
    pub fn idle() -> usize {
        POOL.try_with(|p| p.borrow().0.len()).unwrap_or(0)
    }

    /// Close every idle pipe of the current thread's pool.
    pub fn clear() {
        let pipes = POOL
            .try_with(|p| p.borrow_mut().take_all())
            .unwrap_or_default();
        drop(pipes);
    }

    fn take() -> io::Result<PooledPipe> {
        match POOL.try_with(|p| p.borrow_mut().pop()) {
            Ok(Some(pipe)) => Ok(pipe),
            _ => PooledPipe::new(),
        }
    }

    /// Give back a pipe that a completed transfer drained. Closed instead if anything is left
    /// in it (it never should be: the count of the transfer says empty), if the check fails, if
    /// it is smaller than [`PIPE_SIZE`], or if a pool bound is reached or the pool is gone
    /// (thread exit).
    fn put(pipe: PooledPipe) {
        if !pipe.full || !matches!(pipe.queued(), Ok(0)) {
            return;
        }
        let _ = POOL.try_with(move |p| {
            // A rejected pipe is closed after the borrow: dropping a `Pipe` never reaches the
            // pool again, but keep the drop outside the borrow anyway.
            let rejected = p.borrow_mut().push(pipe);
            drop(rejected);
        });
    }
}

/// The fd a [`SpliceSink`] lets the splice write into: an engine handle that the splice op
/// keeps open until its completion, even if the stream itself is dropped first.
pub struct SpliceFd(SharedFd);

impl SpliceFd {
    /// Take ownership of `fd` (e.g. a `dup` of a socket owned elsewhere). It is closed when the
    /// transfer that uses it is done with it and no splice op holds it any more.
    pub fn from_owned(fd: OwnedFd) -> Self {
        SpliceFd(SharedFd::new_without_register(fd.into_raw_fd()))
    }

    /// The engine handle of a stream of this crate.
    pub(crate) fn from_shared(fd: &SharedFd) -> Self {
        SpliceFd(fd.clone())
    }
}

impl fmt::Debug for SpliceFd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SpliceFd").field(&self.0.raw_fd()).finish()
    }
}

/// A stream socket that [`splice_file_to`] can write into: non-blocking for the readiness path
/// (see the [module docs](self) for a blocking one).
///
/// The transfer calls, in a loop: [`poll_splice_ready`](Self::poll_splice_ready), then a splice
/// into [`splice_target`](Self::splice_target); on `EAGAIN`
/// [`splice_would_block`](Self::splice_would_block), on `n` bytes moved
/// [`spliced`](Self::spliced).
///
/// The caller must not write to the stream while a transfer runs, and must have finished
/// (flushed) its earlier writes: the spliced bytes follow whatever the socket already holds.
pub trait SpliceSink {
    /// The socket to splice into, asked once per transfer (before its first drain).
    fn splice_target(&mut self) -> io::Result<SpliceFd>;

    /// `Ready(Ok)` when a splice may be tried now: the cached write readiness is set (the next
    /// [`splice_would_block`](Self::splice_would_block) clears it), and for kTLS a queued
    /// KeyUpdate went out and the record limit allows data. `Ready(Err)` fails the transfer.
    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>>;

    /// A splice into the socket said `EAGAIN` (nothing moved). Clear the cached write readiness
    /// unless the socket is writable now, so the next
    /// [`poll_splice_ready`](Self::poll_splice_ready) waits for the kernel's next event without
    /// missing one that came in between: implement it as
    /// `try_io(Interest::WRITABLE, || probe_writable(fd))` (the probe is a `poll(2)` with no
    /// timeout; `try_io` clears only the readiness it observed before the probe).
    fn splice_would_block(&mut self);

    /// The kernel took `n` more bytes from the pipe (for kTLS: record accounting).
    fn spliced(&mut self, n: usize) {
        let _ = n;
    }
}

/// `Ok` if `fd` polls writable (or in error, so the next splice reports it) right now,
/// `WouldBlock` otherwise: one `poll(2)` with a zero timeout, for
/// [`SpliceSink::splice_would_block`].
pub fn probe_writable(fd: BorrowedFd<'_>) -> io::Result<()> {
    let mut pfd = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: `pfd` is one valid `pollfd` that `poll` may write `revents` into; `fd` is open
    // for the duration of the call (it is borrowed).
    let r = unsafe { libc::poll(&mut pfd, 1, 0) };
    if r < 0 {
        let e = io::Error::last_os_error();
        // Interrupted: report "writable" so the splice is simply tried again.
        return if e.kind() == io::ErrorKind::Interrupted {
            Ok(())
        } else {
            Err(e)
        };
    }
    if r > 0 && pfd.revents & (libc::POLLOUT | libc::POLLERR | libc::POLLHUP) != 0 {
        Ok(())
    } else {
        Err(io::ErrorKind::WouldBlock.into())
    }
}

impl SpliceSink for crate::net::TcpStream {
    fn splice_target(&mut self) -> io::Result<SpliceFd> {
        Ok(SpliceFd::from_shared(self.as_writer_fd().as_ref()))
    }

    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_write_ready(cx).map_ok(|_| ())
    }

    fn splice_would_block(&mut self) {
        let fd = self.as_raw_fd();
        let _ = self.try_io(Interest::WRITABLE, || {
            if fd < 0 {
                // Direct-only (`accept_direct`): no fd to probe. Clearing is still safe: the
                // poll the next wait arms reports the socket's current state.
                return Err(io::ErrorKind::WouldBlock.into());
            }
            // SAFETY: `fd` is not negative, so it is this stream's own socket fd, open while
            // `self` lives (an fd of a stream is only closed when the stream is dropped); the
            // borrow ends with the call.
            probe_writable(unsafe { BorrowedFd::borrow_raw(fd) })
        });
    }
}

impl<S: SpliceSink + ?Sized> SpliceSink for &mut S {
    fn splice_target(&mut self) -> io::Result<SpliceFd> {
        (**self).splice_target()
    }

    fn poll_splice_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (**self).poll_splice_ready(cx)
    }

    fn splice_would_block(&mut self) {
        (**self).splice_would_block()
    }

    fn spliced(&mut self, n: usize) {
        (**self).spliced(n)
    }
}

/// One splice in flight, as a `Send` handle: the ring op (which is not `Send`) runs in a small
/// task on the current runtime, as in `net/tcp/bytes_zc.rs` and the owned fs mode. Dropping the
/// handle aborts that task: its op is dropped on the runtime's thread, so the driver keeps the
/// op's data (its own handles to both fds) until the completion arrives, and with feature
/// `async-cancel` cancels it.
struct SpliceOp(JoinHandle<io::Result<u32>>);

impl SpliceOp {
    /// Submit `IORING_OP_SPLICE` of `len` bytes from `fd_in` at `off_in` (`-1`: none) to
    /// `fd_out` (no offset). Needs a runtime on this thread.
    fn start(fd_in: &SharedFd, off_in: i64, fd_out: &SharedFd, len: u32) -> io::Result<Self> {
        if !crate::in_runtime() {
            return Err(io::Error::other(
                "splice_file_to outside a runtime (no io_uring on this thread)",
            ));
        }
        let op = Op::splice_at(fd_in, off_in, fd_out, -1, len)?;
        Ok(SpliceOp(crate::spawn(op.splice())))
    }
}

impl Future for SpliceOp {
    type Output = io::Result<u32>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u32>> {
        Pin::new(&mut self.0).poll(cx).map(|res| {
            res.unwrap_or_else(|e| {
                // Only a dropped runtime cancels the task before its op ended: the result
                // (bytes moved or not) is unknown.
                Err(io::Error::other(format!(
                    "splice task ended without a result: {e}"
                )))
            })
        })
    }
}

impl Drop for SpliceOp {
    fn drop(&mut self) {
        // A finished task keeps its output, which the handle drops; a running one is cancelled.
        self.0.abort();
    }
}

enum State {
    /// No splice in flight.
    Idle,
    /// file → pipe, of at most the pipe's capacity.
    Filling(SpliceOp),
    /// pipe → socket, of all the bytes in the pipe.
    Draining(SpliceOp),
    /// Completed (`Ok` returned) or failed (an error returned); the pipe is gone.
    Done { failed: bool },
}

/// A file range on its way to a socket: [`splice_file_to`] as a state machine. Poll it with
/// [`poll_send`](Self::poll_send), always with the same sink, until `Ready`.
///
/// Dropping it part way cancels the splice in flight and closes its pipe (see the module docs).
pub struct SpliceFileTo {
    file: SharedFd,
    /// Next file offset to fill from.
    offset: u64,
    /// Bytes not yet moved into the pipe.
    to_fill: u64,
    /// Bytes in the pipe, not yet sent.
    in_pipe: u32,
    sent: u64,
    pipe: Option<PooledPipe>,
    sock: Option<SpliceFd>,
    state: State,
}

impl fmt::Debug for SpliceFileTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &self.state {
            State::Idle => "idle",
            State::Filling(_) => "filling",
            State::Draining(_) => "draining",
            State::Done { failed: false } => "done",
            State::Done { failed: true } => "failed",
        };
        f.debug_struct("SpliceFileTo")
            .field("offset", &self.offset)
            .field("to_fill", &self.to_fill)
            .field("in_pipe", &self.in_pipe)
            .field("sent", &self.sent)
            .field("state", &state)
            .finish()
    }
}

impl SpliceFileTo {
    /// Prepare to send `len` bytes of `file` from `offset`. Nothing is submitted, and no pipe
    /// taken, before the first [`poll_send`](Self::poll_send). The transfer holds its own
    /// handle to the file.
    pub fn new(file: &File, offset: u64, len: u64) -> Self {
        SpliceFileTo {
            file: file.splice_shared_fd().clone(),
            offset,
            to_fill: len,
            in_pipe: 0,
            sent: 0,
            pipe: None,
            sock: None,
            state: State::Idle,
        }
    }

    /// Bytes the socket has taken so far.
    pub fn sent(&self) -> u64 {
        self.sent
    }

    /// Bytes still to send (`len - sent`).
    pub fn remaining(&self) -> u64 {
        self.to_fill + u64::from(self.in_pipe)
    }

    /// Drive the transfer: `Ready(Ok(()))` once all `len` bytes are in the socket, `Ready(Err)`
    /// on the first error (the transfer is then over; later polls repeat a generic error).
    /// Always pass the same sink.
    pub fn poll_send<S: SpliceSink + ?Sized>(
        &mut self,
        cx: &mut Context<'_>,
        sink: &mut S,
    ) -> Poll<io::Result<()>> {
        match self.poll_inner(cx, sink) {
            Poll::Ready(Err(e)) => {
                self.fail();
                Poll::Ready(Err(e))
            }
            other => other,
        }
    }

    /// Fail: forget the pipe (closed: its content is unknown).
    fn fail(&mut self) {
        self.state = State::Done { failed: true };
        self.pipe = None;
        self.sock = None;
    }

    fn poll_inner<S: SpliceSink + ?Sized>(
        &mut self,
        cx: &mut Context<'_>,
        sink: &mut S,
    ) -> Poll<io::Result<()>> {
        loop {
            match &mut self.state {
                State::Done { failed } => {
                    return Poll::Ready(if *failed {
                        Err(io::Error::other(
                            "splice_file_to: the transfer already failed",
                        ))
                    } else {
                        Ok(())
                    });
                }
                State::Filling(op) => {
                    let res = ready!(Pin::new(op).poll(cx));
                    self.state = State::Idle;
                    match res {
                        Ok(n) => {
                            if n == 0 {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    format!(
                                        "splice_file_to: the file ends at {} with {} bytes \
                                         still to send (truncated?)",
                                        self.offset, self.to_fill
                                    ),
                                )));
                            }
                            let n64 = u64::from(n);
                            if n64 > self.to_fill {
                                return Poll::Ready(Err(io::Error::other(
                                    "splice_file_to: the kernel moved more than asked",
                                )));
                            }
                            self.in_pipe = n;
                            self.to_fill -= n64;
                            self.offset += n64;
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                State::Draining(op) => {
                    let res = ready!(Pin::new(op).poll(cx));
                    self.state = State::Idle;
                    match res {
                        Ok(n) => {
                            if n == 0 || n > self.in_pipe {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::WriteZero,
                                    format!(
                                        "splice_file_to: the splice into the socket moved {n} \
                                         of {} bytes",
                                        self.in_pipe
                                    ),
                                )));
                            }
                            self.in_pipe -= n;
                            self.sent += u64::from(n);
                            sink.spliced(n as usize);
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            sink.splice_would_block()
                        }
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                        Err(e) => return Poll::Ready(Err(e)),
                    }
                }
                State::Idle => {
                    if self.in_pipe > 0 {
                        ready!(sink.poll_splice_ready(cx))?;
                        if self.sock.is_none() {
                            self.sock = Some(sink.splice_target()?);
                        }
                        let (Some(pipe), Some(sock)) = (&self.pipe, &self.sock) else {
                            unreachable!("a filled pipe and the socket are set")
                        };
                        let op = SpliceOp::start(&pipe.rx.fd, -1, &sock.0, self.in_pipe)?;
                        self.state = State::Draining(op);
                    } else if self.to_fill > 0 {
                        let off = i64::try_from(self.offset)
                            .ok()
                            .filter(|o| o.checked_add_unsigned(self.to_fill).is_some())
                            .ok_or_else(|| {
                                io::Error::new(
                                    io::ErrorKind::InvalidInput,
                                    "splice_file_to: offset + len larger than i64::MAX",
                                )
                            })?;
                        if self.pipe.is_none() {
                            self.pipe = Some(PipePool::take()?);
                        }
                        let pipe = self.pipe.as_ref().expect("set above");
                        let chunk = self.to_fill.min(u64::from(pipe.cap)) as u32;
                        let op = SpliceOp::start(&self.file, off, &pipe.tx.fd, chunk)?;
                        self.state = State::Filling(op);
                    } else {
                        // Drained to empty with nothing in flight: the pipe may be reused.
                        if let Some(pipe) = self.pipe.take() {
                            PipePool::put(pipe);
                        }
                        self.sock = None;
                        self.state = State::Done { failed: false };
                    }
                }
            }
        }
    }
}

/// Send `len` bytes of `file`, starting at `offset`, into `sink` with no copy of the payload
/// (page cache → pipe → socket, `IORING_OP_SPLICE`); see the [module docs](self).
///
/// `len == 0` sends nothing and takes no pipe.
///
/// # Errors
/// - [`UnexpectedEof`](io::ErrorKind::UnexpectedEof): the file ends before `offset + len`
///   (truncated); the bytes before it may have been sent.
/// - [`InvalidInput`](io::ErrorKind::InvalidInput): `offset + len` above `i64::MAX`.
/// - the socket's error, e.g. `BrokenPipe` (`EPIPE`) or `ConnectionReset` once the peer is gone,
///   and the kTLS stream's errors (write side closed, record limit reached on TLS 1.2).
///
/// # Cancel safety
/// Dropping the future stops the transfer at an unknown point (some bytes may be in the socket)
/// and closes its pipe; the stream must then be closed too.
pub async fn splice_file_to<S: SpliceSink + ?Sized>(
    file: &File,
    offset: u64,
    len: u64,
    sink: &mut S,
) -> io::Result<()> {
    let mut t = SpliceFileTo::new(file, offset, len);
    std::future::poll_fn(|cx| t.poll_send(cx, sink)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "sync")]
    fn assert_send<T: Send>() {}

    #[cfg(feature = "sync")]
    #[test]
    fn splice_state_machine_is_send() {
        assert_send::<SpliceFileTo>();
        assert_send::<SpliceFd>();
    }

    /// A fresh pipe gets the asked capacity (1 MiB, within the default pipe-max-size) or at
    /// least one page, and starts empty.
    #[test]
    fn splice_pipe_pool_new_pipe_capacity() {
        let p = PooledPipe::new().unwrap();
        assert!(p.cap as usize >= 4096, "cap {}", p.cap);
        assert!(p.cap as usize <= PIPE_SIZE.max(4096));
        assert_eq!(p.queued().unwrap(), 0);
        for fd in [p.rx.as_raw_fd(), p.tx.as_raw_fd()] {
            // SAFETY: F_GETFD takes no pointer; `fd` is open while `p` lives.
            let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
            assert_ne!(flags & libc::FD_CLOEXEC, 0);
        }
    }

    /// The pool tests share the process-wide idle count: one at a time.
    static POOL_TESTS: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// A pipe that got the full `PIPE_SIZE` (the default limits grant it to a test process).
    fn full_pipe() -> PooledPipe {
        let p = PooledPipe::new().unwrap();
        assert!(p.full, "F_SETPIPE_SZ {PIPE_SIZE} refused (cap {})", p.cap);
        p
    }

    /// Only empty, full-size pipes are kept, at most `POOL_MAX_IDLE` of them; `take` reuses
    /// before it creates.
    #[test]
    fn splice_pipe_pool_bounded_and_only_empty() {
        let _serial = POOL_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        std::thread::spawn(|| {
            assert_eq!(PipePool::idle(), 0);
            let pipes: Vec<_> = (0..POOL_MAX_IDLE + 3).map(|_| full_pipe()).collect();
            for p in pipes {
                PipePool::put(p);
            }
            assert_eq!(PipePool::idle(), POOL_MAX_IDLE);

            // A pipe with bytes in it is closed, not pooled.
            PipePool::clear();
            let p = full_pipe();
            // SAFETY: writes 3 bytes from a valid buffer to the open write end.
            let w = unsafe { libc::write(p.tx.as_raw_fd(), b"abc".as_ptr().cast(), 3) };
            assert_eq!(w, 3);
            PipePool::put(p);
            assert_eq!(PipePool::idle(), 0);

            // A pipe smaller than PIPE_SIZE (past pipe-user-pages-soft) is closed, not pooled.
            let mut p = full_pipe();
            p.full = false;
            PipePool::put(p);
            assert_eq!(PipePool::idle(), 0);

            // Reuse: the same pipe comes back out.
            let p = full_pipe();
            let fd = p.rx.as_raw_fd();
            PipePool::put(p);
            assert_eq!(PipePool::take().unwrap().rx.as_raw_fd(), fd);
            assert_eq!(PipePool::idle(), 0);
        })
        .join()
        .unwrap();
        assert_eq!(POOL_IDLE_TOTAL.load(Ordering::Relaxed), 0);
    }

    /// All the threads' pools together keep at most `POOL_MAX_IDLE_TOTAL` pipes, and a thread
    /// that exits gives its share back.
    #[test]
    fn splice_pipe_pool_process_bound() {
        let _serial = POOL_TESTS.lock().unwrap_or_else(|e| e.into_inner());
        let threads = POOL_MAX_IDLE_TOTAL / POOL_MAX_IDLE + 2;
        let (kept_tx, kept_rx) = std::sync::mpsc::channel();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = std::sync::Arc::new(std::sync::Mutex::new(go_rx));
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                let kept_tx = kept_tx.clone();
                let go_rx = go_rx.clone();
                std::thread::spawn(move || {
                    for _ in 0..POOL_MAX_IDLE {
                        PipePool::put(full_pipe());
                    }
                    kept_tx.send(PipePool::idle()).unwrap();
                    // Keep the pool until every thread has filled its own.
                    let _ = go_rx.lock().unwrap().recv();
                })
            })
            .collect();
        let kept: usize = (0..threads).map(|_| kept_rx.recv().unwrap()).sum();
        assert_eq!(kept, POOL_MAX_IDLE_TOTAL);
        assert_eq!(POOL_IDLE_TOTAL.load(Ordering::Relaxed), POOL_MAX_IDLE_TOTAL);
        for _ in 0..threads {
            go_tx.send(()).unwrap();
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(POOL_IDLE_TOTAL.load(Ordering::Relaxed), 0);
    }
}
