//! tokio's `PollEvented` and `Registration`, over the engine's readiness (`monoio::io::AsyncFd`).
//!
//! The vendored `net` code (tokio 1.54.1 `src/net`) reaches the kernel only through this file and
//! `net/sys.rs`: an IO object `E` (a non-blocking std socket, `net::sys`) inside a
//! `monoio::io::AsyncFd<E>`, which feeds readiness from one multishot `IORING_OP_POLL_ADD` per
//! direction. Every read and write is a direct, non-blocking syscall from the polling thread into the
//! caller's memory (`recv`/`read` into `ReadBuf::unfilled_mut()`, `writev` over the caller's
//! `IoSlice`s): **no io_uring op is ever submitted against a borrowed buffer**, so dropping a future
//! at any point leaves nothing in flight that holds caller memory (the polls hold no buffer).
//!
//! Readiness rules (kept from tokio's `Registration`):
//! - a `WouldBlock` clears exactly the readiness the poll returned ([`ReadyEvent`] keeps the engine
//!   `Ready` and with it the tick of its observation, so an event folded in since is never lost);
//! - one waker per direction for the `poll_*` paths (last poller wins), every waiter for
//!   [`Registration::readiness`];
//! - one unit of coop budget per ready poll (the engine's `poll_*_ready` and `async_io` take it).
//!
//! Differences from tokio: nothing is registered at construction (the first wait, or a `try_io` that finds
//! nothing ready or gets `WouldBlock`, arms the poll on the current monoio runtime's ring, which
//! reports the current state at once), and
//! `Interest::PRIORITY` is `ErrorKind::Unsupported` (see `io/engine.rs`). As in tokio a fresh
//! registration has empty readiness (`AsyncFd::new_unassumed`); only `assume_ready` (accepted and
//! connected sockets, `pair()`) makes the first syscall be tried before an event.

use std::fmt;
use std::io;
use std::ops::Deref;
use std::os::fd::AsRawFd;
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::task::{ready, Context, Poll};

use crate::io::engine::{to_engine_interest, to_engine_ready};
use crate::io::{interest::Interest, ready::Ready, ReadBuf};

/// The readiness a poll observed: the shim's `Ready` for the vendored code (`event.ready`) and the
/// engine's `Ready`, which carries the observation tick, to clear with.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ReadyEvent {
    pub(crate) ready: Ready,
    engine: monoio::io::Ready,
}

impl ReadyEvent {
    fn new(engine: monoio::io::Ready) -> Self {
        ReadyEvent {
            ready: Ready::from(engine),
            engine,
        }
    }
}

/// The readiness of one IO object (tokio's `Registration`): a transparent view of the
/// `monoio::io::AsyncFd` that owns it, so `PollEvented::registration` can hand out `&Registration`.
#[repr(transparent)]
pub(crate) struct Registration<E: AsRawFd> {
    fd: monoio::io::AsyncFd<E>,
}

impl<E: AsRawFd> Registration<E> {
    /// Clear what `event` reported (after `WouldBlock`). Skipped by the engine if an event arrived
    /// after `event` was observed; `READ_CLOSED`/`WRITE_CLOSED` are sticky.
    pub(crate) fn clear_readiness(&self, event: ReadyEvent) {
        self.fd.clear_readiness(event.engine);
    }

    /// tokio sets `ready` after a non-blocking `connect`/`pair`/`accept` so the first syscall is
    /// tried before the driver's first event (all paths, `readable()` and `async_io` included).
    pub(crate) fn assume_ready(&self, ready: Ready) {
        self.fd.assume_ready(to_engine_ready(ready));
    }

    /// Poll read readiness (`READABLE`, `READ_CLOSED`, `ERROR`). Last poller wins.
    pub(crate) fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<ReadyEvent>> {
        let guard = ready!(self.fd.poll_read_ready(cx))?;
        Poll::Ready(Ok(ReadyEvent::new(guard.ready())))
    }

    /// Poll write readiness (`WRITABLE`, `WRITE_CLOSED`, `ERROR`). Last poller wins.
    pub(crate) fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<ReadyEvent>> {
        let guard = ready!(self.fd.poll_write_ready(cx))?;
        Poll::Ready(Ok(ReadyEvent::new(guard.ready())))
    }

    /// Poll read readiness and run `f` (a non-blocking syscall) until it does not say `WouldBlock`.
    pub(crate) fn poll_read_io<R>(
        &self,
        cx: &mut Context<'_>,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        loop {
            let ev = ready!(self.poll_read_ready(cx))?;
            match f() {
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => self.clear_readiness(ev),
                res => return Poll::Ready(res),
            }
        }
    }

    /// The write twin of [`poll_read_io`](Self::poll_read_io).
    pub(crate) fn poll_write_io<R>(
        &self,
        cx: &mut Context<'_>,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> Poll<io::Result<R>> {
        loop {
            let ev = ready!(self.poll_write_ready(cx))?;
            match f() {
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => self.clear_readiness(ev),
                res => return Poll::Ready(res),
            }
        }
    }

    /// One attempt guarded by the cached readiness: `WouldBlock` without calling `f` when nothing of
    /// `interest` is ready; on `f`'s `WouldBlock` the readiness seen is cleared.
    pub(crate) fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.fd.try_io(interest, |_| f())
    }

    /// Wait until a bit of `interest` is set. Every waiter is woken; cancel safe.
    pub(crate) async fn readiness(&self, interest: Interest) -> io::Result<ReadyEvent> {
        let interest = to_engine_interest(interest)?;
        let guard = self.fd.ready(interest).await?;
        Ok(ReadyEvent::new(guard.ready()))
    }

    /// Wait for `interest`, run `f`, and on `WouldBlock` clear and wait again.
    pub(crate) async fn async_io<R>(
        &self,
        interest: Interest,
        mut f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.fd.async_io(interest, |_| f()).await
    }
}

/// An IO object `E` with its readiness (tokio's `PollEvented<E>`). `E` is a non-blocking socket of
/// `net::sys`; dropping a `PollEvented` cancels the polls before `E` (and its fd) is dropped.
pub(crate) struct PollEvented<E: AsRawFd> {
    registration: Registration<E>,
}

impl<E: AsRawFd> PollEvented<E> {
    /// Wrap `io` (which must be in non-blocking mode). Never fails: nothing is registered until the
    /// first wait. Kept as `io::Result` for tokio's shape.
    pub(crate) fn new(io: E) -> io::Result<Self> {
        Ok(PollEvented {
            registration: Registration {
                fd: monoio::io::AsyncFd::new_unassumed(io)?,
            },
        })
    }

    /// As [`new`](Self::new): the polls are armed per direction on the first wait, so `interest`
    /// restricts nothing.
    pub(crate) fn new_with_interest(io: E, interest: Interest) -> io::Result<Self> {
        let _ = interest;
        Self::new(io)
    }

    pub(crate) fn registration(&self) -> &Registration<E> {
        &self.registration
    }

    /// Cancel the polls and hand `E` back (its fd may then be closed or used elsewhere).
    pub(crate) fn into_inner(self) -> io::Result<E> {
        Ok(self.registration.fd.into_inner())
    }

    /// Read into the unfilled part of `buf` with one direct syscall per readiness.
    ///
    /// # Safety
    ///
    /// `&E`'s `Read` impl must only write to the slice it is given (never read it, it may be
    /// uninitialized) and report the count it wrote: true of the `net::sys` sockets, whose `read` is
    /// a single `recv(2)`/`read(2)`.
    pub(crate) unsafe fn poll_read<'a>(
        &'a self,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>>
    where
        &'a E: io::Read + 'a,
    {
        use std::io::Read;

        loop {
            let evt = ready!(self.registration.poll_read_ready(cx))?;

            // SAFETY: the caller guarantees `E`'s read only writes into the slice (the kernel
            // stores bytes, it never reads them), so viewing the uninitialized tail as `[u8]` for
            // the duration of the syscall is what tokio does with mio; nothing reads it as `u8`.
            let b = unsafe {
                &mut *(buf.unfilled_mut() as *mut [std::mem::MaybeUninit<u8>] as *mut [u8])
            };
            let len = b.len();

            match (&**self).read(b) {
                Ok(n) => {
                    // A short read drained the socket buffer (the poll is edge-triggered like
                    // epoll): clear, so the next read waits for the next event. The tick keeps an
                    // event that arrived meanwhile.
                    if 0 < n && n < len {
                        self.registration.clear_readiness(evt);
                    }
                    // SAFETY: the syscall initialized the first `n` bytes of the unfilled part.
                    unsafe { buf.assume_init(n) };
                    buf.advance(n);
                    return Poll::Ready(Ok(()));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.registration.clear_readiness(evt);
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    /// One direct non-blocking `write`/`send` of `buf` per readiness.
    pub(crate) fn poll_write<'a>(
        &'a self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>>
    where
        &'a E: io::Write + 'a,
    {
        use std::io::Write;

        loop {
            let evt = ready!(self.registration.poll_write_ready(cx))?;

            match (&**self).write(buf) {
                Ok(n) => {
                    // A short write filled the socket buffer: clear, wait for the next event.
                    if 0 < n && n < buf.len() {
                        self.registration.clear_readiness(evt);
                    }
                    return Poll::Ready(Ok(n));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    self.registration.clear_readiness(evt);
                }
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    /// One direct non-blocking `writev(2)` over the caller's slices per readiness: no flattening,
    /// no copy, no ring op.
    pub(crate) fn poll_write_vectored<'a>(
        &'a self,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>>
    where
        &'a E: io::Write + 'a,
    {
        use std::io::Write;
        self.registration
            .poll_write_io(cx, || (&**self).write_vectored(bufs))
    }
}

impl<E: AsRawFd> UnwindSafe for PollEvented<E> {}

impl<E: AsRawFd> RefUnwindSafe for PollEvented<E> {}

impl<E: AsRawFd> Deref for PollEvented<E> {
    type Target = E;

    fn deref(&self) -> &E {
        self.registration.fd.get_ref()
    }
}

impl<E: AsRawFd + fmt::Debug> fmt::Debug for PollEvented<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PollEvented")
            .field("io", self.registration.fd.get_ref())
            .finish()
    }
}
