//! Readiness of a file descriptor the caller owns (tokio's `AsyncFd`).

#[cfg(not(feature = "sync"))]
use std::marker::PhantomData;
use std::{
    error::Error,
    fmt, io,
    os::fd::{AsRawFd, RawFd},
    task::{Context, Poll},
};

use super::{Interest, Ready};
use crate::driver::readiness::{Direction, FdSource, ScheduledIo};

/// Readiness of a file descriptor owned by `T` (an eventfd, a timerfd, a socket of another
/// crate, …), shaped like tokio's `tokio::io::unix::AsyncFd`.
///
/// Wait for readiness ([`readable`](Self::readable), [`poll_read_ready`](Self::poll_read_ready),
/// …), make the syscall yourself on your own memory, and on `WouldBlock` clear the readiness
/// through the guard ([`AsyncFdReadyGuard::clear_ready`], or [`AsyncFdReadyGuard::try_io`],
/// which does it). Readiness is fed by one multishot `IORING_OP_POLL_ADD` per direction, armed
/// on the first wait of that direction and kept for the life of the `AsyncFd`; no io_uring op
/// ever touches the caller's memory. See `driver/readiness.rs` for the model (the same as the
/// sockets' `poll_read_ready`).
///
/// - Nothing is registered at construction, so the constructors cannot fail and work outside
///   a runtime; the first wait arms the poll on the current runtime's ring and panics outside
///   a monoio runtime.
/// - The fd is read once, at construction (`T::as_raw_fd`): it must stay open and the same
///   while the `AsyncFd` lives (tokio's rule). Dropping the `AsyncFd` or
///   [`into_inner`](Self::into_inner) releases the polls before `T` is dropped or returned:
///   their cancel is queued on their ring (pushed to its SQ, or posted to its thread), and
///   the kernel holds its own file reference until that ring runs it, so the peer may see the
///   close a ring round later. The fd may be closed and its number reused at once: the cancel
///   names the op, not the fd.
/// - A fresh `AsyncFd` reports `READABLE | WRITABLE` to
///   [`poll_read_ready`](Self::poll_read_ready) / [`poll_write_ready`](Self::poll_write_ready)
///   (the first syscall is tried at once), while [`ready`](Self::ready),
///   [`readable`](Self::readable) and [`writable`](Self::writable) wait for what the kernel
///   reports, as in tokio.
/// - There is no `PRIORITY` interest (see [`Ready::ALL`]).
///
/// With the `sync` feature it is `Send`/`Sync` exactly when `T` is, and may be polled on
/// another runtime thread (the direction's poll moves to that ring). Without `sync` it is
/// `!Send`.
pub struct AsyncFd<T: AsRawFd> {
    io: ScheduledIo,
    fd: RawFd,
    // `None` only after `into_inner` took it.
    inner: Option<T>,
    #[cfg(not(feature = "sync"))]
    _local: PhantomData<*const ()>,
}

/// The readiness an `AsyncFd` reported, borrowed from it; see [`AsyncFd::readable`].
///
/// Clear it ([`clear_ready`](Self::clear_ready)) once the syscall said `WouldBlock`, or the
/// next wait returns at once. The guard clears with the readiness it was handed, which carries
/// when it was observed: an event the kernel reported since is never erased.
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyGuard<'a, T: AsRawFd> {
    async_fd: &'a AsyncFd<T>,
    event: Option<Ready>,
}

/// [`AsyncFdReadyGuard`] with mutable access to the `AsyncFd`; see [`AsyncFd::readable_mut`].
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyMutGuard<'a, T: AsRawFd> {
    async_fd: &'a mut AsyncFd<T>,
    event: Option<Ready>,
}

impl<T: AsRawFd> AsyncFd<T> {
    /// Wrap `inner` for readiness waits in both directions. Never fails (kept as
    /// `io::Result` for tokio's shape); see the type docs.
    #[inline]
    pub fn new(inner: T) -> io::Result<Self> {
        Ok(Self::build(inner))
    }

    /// Like [`new`](Self::new). The polls are armed lazily, per direction waited on, so
    /// `interest` restricts nothing; it is accepted for tokio's shape.
    #[inline]
    pub fn with_interest(inner: T, interest: Interest) -> io::Result<Self> {
        let _ = interest;
        Ok(Self::build(inner))
    }

    /// Like [`new`](Self::new), handing `inner` back on error (which does not happen).
    #[inline]
    pub fn try_new(inner: T) -> Result<Self, AsyncFdTryNewError<T>> {
        Ok(Self::build(inner))
    }

    /// Like [`with_interest`](Self::with_interest), handing `inner` back on error (which
    /// does not happen).
    #[inline]
    pub fn try_with_interest(inner: T, interest: Interest) -> Result<Self, AsyncFdTryNewError<T>> {
        let _ = interest;
        Ok(Self::build(inner))
    }

    /// Like [`new`](Self::new), but the readiness starts empty, as in tokio: nothing is
    /// assumed, so [`poll_read_ready`](Self::poll_read_ready) and
    /// [`poll_write_ready`](Self::poll_write_ready) too wait for what the kernel reports
    /// (the poll reports the current state at once when armed). For fds where a first
    /// syscall would give a wrong answer (a FIFO with no writer reads EOF). Use
    /// [`assume_ready`](Self::assume_ready) to try the first syscall of a connected socket.
    #[inline]
    pub fn new_unassumed(inner: T) -> io::Result<Self> {
        let mut fd = Self::build(inner);
        fd.io = ScheduledIo::new_empty();
        Ok(fd)
    }

    /// Set `ready` as real readiness (tokio's `assume_ready`), e.g. `READABLE | WRITABLE` on a
    /// just-connected socket so its first syscall is tried before the kernel's first event.
    /// A wrong guess costs one `WouldBlock`, which clears it. `readable()`/`writable()` see
    /// these bits too. Meant to be called right after construction: it does not wake a
    /// task already waiting.
    #[inline]
    pub fn assume_ready(&self, ready: Ready) {
        self.io.assume_ready(ready);
    }

    fn build(inner: T) -> Self {
        Self {
            io: ScheduledIo::new(),
            fd: inner.as_raw_fd(),
            inner: Some(inner),
            #[cfg(not(feature = "sync"))]
            _local: PhantomData,
        }
    }

    /// The wrapped value.
    #[inline]
    pub fn get_ref(&self) -> &T {
        self.inner.as_ref().expect("AsyncFd inner taken")
    }

    /// The wrapped value, mutably. Do not close or replace its fd.
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.as_mut().expect("AsyncFd inner taken")
    }

    /// Cancel the polls and hand the wrapped value back; its fd may then be closed.
    pub fn into_inner(mut self) -> T {
        self.io.shutdown();
        self.inner.take().expect("AsyncFd inner taken")
    }

    /// Wait until the fd is readable (`READABLE`, `READ_CLOSED` or `ERROR`). Returns at once
    /// on a fresh `AsyncFd`. One waker per direction: of two tasks polling this, the last one
    /// is woken. Takes one unit of the task's coop budget when ready.
    ///
    /// # Panics
    /// Panics outside a monoio runtime.
    pub fn poll_read_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.poll_dir(Direction::Read, cx))?;
        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// [`poll_read_ready`](Self::poll_read_ready) with a mutable guard.
    pub fn poll_read_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.poll_dir(Direction::Read, cx))?;
        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// Wait until the fd is writable (`WRITABLE`, `WRITE_CLOSED` or `ERROR`); see
    /// [`poll_read_ready`](Self::poll_read_ready).
    pub fn poll_write_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.poll_dir(Direction::Write, cx))?;
        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// [`poll_write_ready`](Self::poll_write_ready) with a mutable guard.
    pub fn poll_write_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.poll_dir(Direction::Write, cx))?;
        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    #[inline]
    fn poll_dir(&self, dir: Direction, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.io.poll_ready(self.fd.fd_ref(), dir, cx)
    }

    /// Wait until any bit of `interest` is set, as the kernel reports it. Every pending wait
    /// is woken by an event; dropping the future at any point is fine (cancel safe).
    ///
    /// # Panics
    /// Panics outside a monoio runtime.
    pub async fn ready(&self, interest: Interest) -> io::Result<AsyncFdReadyGuard<'_, T>> {
        let event = self.io.readiness(&self.fd, interest).await?;
        Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// [`ready`](Self::ready) with a mutable guard.
    pub async fn ready_mut(
        &mut self,
        interest: Interest,
    ) -> io::Result<AsyncFdReadyMutGuard<'_, T>> {
        let event = self.io.readiness(&self.fd, interest).await?;
        Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// `ready(Interest::READABLE)`.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn readable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::READABLE).await
    }

    /// `ready_mut(Interest::READABLE)`.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn readable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::READABLE).await
    }

    /// `ready(Interest::WRITABLE)`.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn writable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::WRITABLE).await
    }

    /// `ready_mut(Interest::WRITABLE)`.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn writable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::WRITABLE).await
    }

    /// Wait for `interest` and call `f`; on its `WouldBlock`, clear the readiness and wait
    /// again. Returns `f`'s first other result.
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        mut f: impl FnMut(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.io
            .async_io(&self.fd, interest, || f(self.get_ref()))
            .await
    }

    /// [`async_io`](Self::async_io) with mutable access to the wrapped value.
    pub async fn async_io_mut<R>(
        &mut self,
        interest: Interest,
        mut f: impl FnMut(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        let Self { io, fd, inner, .. } = self;
        let inner = inner.as_mut().expect("AsyncFd inner taken");
        io.async_io(&*fd, interest, || f(inner)).await
    }

    /// `WouldBlock` without calling `f` if no bit of `interest` is cached as ready; otherwise
    /// `f`, and on its `WouldBlock` clear the readiness seen. Never waits.
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        self.io.try_io(&self.fd, interest, || f(self.get_ref()))
    }

    /// [`try_io`](Self::try_io) with mutable access to the wrapped value.
    pub fn try_io_mut<R>(
        &mut self,
        interest: Interest,
        f: impl FnOnce(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        let Self { io, fd, inner, .. } = self;
        let inner = inner.as_mut().expect("AsyncFd inner taken");
        io.try_io(&*fd, interest, || f(inner))
    }

    /// Clear readiness bits after a `WouldBlock`, outside a guard (the sockets'
    /// `clear_readiness`). Pass the `Ready` a guard reported ([`AsyncFdReadyGuard::ready`]):
    /// it carries when it was observed, and the clear is skipped if the kernel reported an
    /// event since. `READ_CLOSED`/`WRITE_CLOSED` are sticky. A `Ready` built from the
    /// constants clears unconditionally.
    #[inline]
    pub fn clear_readiness(&self, ready: Ready) {
        self.io.clear(ready);
    }
}

impl<T: AsRawFd> AsRawFd for AsyncFd<T> {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

impl<T: fmt::Debug + AsRawFd> fmt::Debug for AsyncFd<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncFd")
            .field("inner", &self.inner)
            .finish()
    }
}

impl<T: AsRawFd> Drop for AsyncFd<T> {
    fn drop(&mut self) {
        // The polls go first: `inner` (and with it, perhaps, the fd) is dropped after this.
        self.io.shutdown();
    }
}

/// Clear the bits of `ready` from `event` (with its tick), and keep the rest.
#[inline]
fn clear_matching<T: AsRawFd>(fd: &AsyncFd<T>, event: &mut Option<Ready>, ready: Ready) {
    if let Some(ev) = event.take() {
        fd.clear_readiness(ev & ready);
        let left = ev - ready;
        if !left.is_empty() {
            *event = Some(left);
        }
    }
}

impl<'a, T: AsRawFd> AsyncFdReadyGuard<'a, T> {
    /// Clear the readiness this guard reported (after `WouldBlock`): the next wait waits for
    /// the kernel. An event reported since this guard's poll is kept.
    pub fn clear_ready(&mut self) {
        if let Some(ev) = self.event.take() {
            self.async_fd.clear_readiness(ev);
        }
    }

    /// Clear only the bits of `ready` (`READ_CLOSED`/`WRITE_CLOSED` are sticky and stay).
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        clear_matching(self.async_fd, &mut self.event, ready);
    }

    /// Keep the readiness (the default when the guard is dropped).
    pub fn retain_ready(&mut self) {}

    /// The readiness this guard reported (empty once cleared). It keeps when it was
    /// observed, for [`AsyncFd::clear_readiness`].
    pub fn ready(&self) -> Ready {
        self.event.unwrap_or(Ready::EMPTY)
    }

    /// Call `f`; on `WouldBlock`, clear the readiness and return `Err(TryIoError)`.
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&'a AsyncFd<T>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        match f(self.async_fd) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            res => Ok(res),
        }
    }

    /// The `AsyncFd`.
    pub fn get_ref(&self) -> &'a AsyncFd<T> {
        self.async_fd
    }

    /// The wrapped value.
    pub fn get_inner(&self) -> &'a T {
        self.async_fd.get_ref()
    }
}

impl<T: AsRawFd> AsyncFdReadyMutGuard<'_, T> {
    /// See [`AsyncFdReadyGuard::clear_ready`].
    pub fn clear_ready(&mut self) {
        if let Some(ev) = self.event.take() {
            self.async_fd.clear_readiness(ev);
        }
    }

    /// See [`AsyncFdReadyGuard::clear_ready_matching`].
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        clear_matching(self.async_fd, &mut self.event, ready);
    }

    /// Keep the readiness (the default when the guard is dropped).
    pub fn retain_ready(&mut self) {}

    /// The readiness this guard reported (empty once cleared). It keeps when it was
    /// observed, for [`AsyncFd::clear_readiness`].
    pub fn ready(&self) -> Ready {
        self.event.unwrap_or(Ready::EMPTY)
    }

    /// Call `f`; on `WouldBlock`, clear the readiness and return `Err(TryIoError)`.
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&mut AsyncFd<T>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        match f(self.async_fd) {
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            res => Ok(res),
        }
    }

    /// The `AsyncFd`.
    pub fn get_ref(&self) -> &AsyncFd<T> {
        self.async_fd
    }

    /// The `AsyncFd`, mutably.
    pub fn get_mut(&mut self) -> &mut AsyncFd<T> {
        self.async_fd
    }

    /// The wrapped value.
    pub fn get_inner(&self) -> &T {
        self.async_fd.get_ref()
    }

    /// The wrapped value, mutably.
    pub fn get_inner_mut(&mut self) -> &mut T {
        self.async_fd.get_mut()
    }
}

impl<T: fmt::Debug + AsRawFd> fmt::Debug for AsyncFdReadyGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

impl<T: fmt::Debug + AsRawFd> fmt::Debug for AsyncFdReadyMutGuard<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MutReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

/// The guard's `try_io` closure returned `WouldBlock`; the readiness was cleared.
#[derive(Debug)]
pub struct TryIoError(());

/// [`AsyncFd::try_new`] failed; holds the value back. (Construction cannot fail here; the
/// type keeps tokio's shape.)
pub struct AsyncFdTryNewError<T> {
    inner: T,
    cause: io::Error,
}

impl<T> AsyncFdTryNewError<T> {
    /// The value and the cause.
    pub fn into_parts(self) -> (T, io::Error) {
        (self.inner, self.cause)
    }
}

impl<T> fmt::Display for AsyncFdTryNewError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, f)
    }
}

impl<T> fmt::Debug for AsyncFdTryNewError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.cause, f)
    }
}

impl<T> Error for AsyncFdTryNewError<T> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<T> From<AsyncFdTryNewError<T>> for io::Error {
    fn from(value: AsyncFdTryNewError<T>) -> Self {
        value.cause
    }
}
