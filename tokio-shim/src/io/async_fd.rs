//! `tokio::io::unix::AsyncFd` over the engine's `monoio::io::AsyncFd` (shim code, not a copy of
//! tokio's `io/async_fd.rs`; the public signatures are tokio 1.54.1's).
//!
//! Differences from tokio:
//! - Nothing is registered at construction: the constructors work outside a runtime (tokio's
//!   panic), and the first readiness wait arms an io_uring poll on the current runtime's ring
//!   (it panics there if there is none). Registration errors cannot happen.
//! - `Interest::PRIORITY` is `ErrorKind::Unsupported` (constructors, `ready`, `async_io`,
//!   `try_io`): io_uring poll completions carry the socket's wakeup key, and every data wakeup has
//!   `POLLPRI`, so priority readiness cannot be told apart from normal data.
//! - The interest given at construction restricts nothing: each direction's poll is armed on
//!   its first wait.
//! - `READABLE` and `WRITABLE` waits (and `poll_read_ready`/`poll_write_ready`) also end on
//!   `ERROR`, so a guard can report `is_error()`; tokio needs `Interest::ERROR` for that.
//! - A fresh `AsyncFd` reports `READABLE | WRITABLE` to `poll_read_ready`/`poll_write_ready`
//!   and `try_io` (the first syscall is tried at once); `ready`/`readable`/`writable` wait for
//!   the kernel, as tokio.
//! - There is no background reactor: events are folded into the cache when a task waits, or
//!   by `try_io` when it finds nothing ready. A `try_io` that finds nothing ready or gets
//!   `WouldBlock` also arms the direction's poll, so a later `try_io` sees the kernel's next
//!   event without any task waiting (as tokio's reactor would, #1317). An event the ring has
//!   not delivered yet (no runtime turn since) is not seen until it is.
//! - A waiter woken after another task already cleared the readiness waits for the next event
//!   instead of returning an empty guard.
//!
//! The guards keep the engine `Ready` their poll returned (it carries when it was observed) and
//! clear with it, so a clear never erases an event reported since; see `io/engine.rs`.

use std::error::Error;
use std::fmt;
use std::io;
use std::os::unix::io::{AsRawFd, RawFd};
use std::task::{ready, Context, Poll};

use crate::io::engine::{to_engine_interest, to_engine_ready};
use crate::io::{Interest, Ready};

/// Associates an IO object backed by a Unix file descriptor with the runtime's readiness
/// (tokio's `AsyncFd`).
///
/// Wait for readiness with [`readable`](Self::readable) / [`writable`](Self::writable) /
/// [`poll_read_ready`](Self::poll_read_ready) …, do the IO yourself, and on `WouldBlock` clear the
/// readiness through the guard ([`AsyncFdReadyGuard::clear_ready`] or
/// [`AsyncFdReadyGuard::try_io`]). The fd must stay open while the `AsyncFd` lives; dropping it,
/// or [`into_inner`](Self::into_inner), cancels the polls before `T` is dropped or returned.
///
/// Unlike tokio, creating one outside a runtime does not panic (nothing is registered until the
/// first wait); the first wait panics outside a runtime. `Interest::PRIORITY` is not supported
/// (`ErrorKind::Unsupported`).
pub struct AsyncFd<T: AsRawFd> {
    inner: monoio::io::AsyncFd<T>,
}

/// Represents an IO-ready event detected on a particular file descriptor that has not yet been
/// acknowledged. See [`AsyncFd::readable`].
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyGuard<'a, T: AsRawFd> {
    async_fd: &'a AsyncFd<T>,
    event: Option<monoio::io::Ready>,
}

/// Represents an IO-ready event detected on a particular file descriptor that has not yet been
/// acknowledged, with mutable access to the `AsyncFd`. See [`AsyncFd::readable_mut`].
#[must_use = "You must explicitly choose whether to clear the readiness state by calling a method on ReadyGuard"]
pub struct AsyncFdReadyMutGuard<'a, T: AsRawFd> {
    async_fd: &'a mut AsyncFd<T>,
    event: Option<monoio::io::Ready>,
}

impl<T: AsRawFd> AsyncFd<T> {
    /// Creates an `AsyncFd` for `inner`, for read and write readiness.
    ///
    /// # Safety
    ///
    /// As tokio's: the file descriptor of `inner` must stay open and refer to the same file until
    /// the `AsyncFd` is dropped or [`into_inner`](Self::into_inner) is called.
    #[inline]
    #[track_caller]
    pub unsafe fn register(inner: T) -> Result<Self, AsyncFdRegisterError<T>> {
        Self::build(inner, Interest::READABLE | Interest::WRITABLE)
    }

    /// Creates an `AsyncFd` for `inner` with the given interest (`PRIORITY`: `Unsupported`, with
    /// `inner` handed back).
    ///
    /// # Safety
    ///
    /// See [`register`](Self::register).
    #[inline]
    #[track_caller]
    pub unsafe fn register_with_interest(
        inner: T,
        interest: Interest,
    ) -> Result<Self, AsyncFdRegisterError<T>> {
        Self::build(inner, interest)
    }

    fn build(inner: T, interest: Interest) -> Result<Self, AsyncFdRegisterError<T>> {
        let interest = match to_engine_interest(interest) {
            Ok(i) => i,
            Err(cause) => return Err(AsyncFdRegisterError { inner, cause }),
        };
        match monoio::io::AsyncFd::try_with_interest(inner, interest) {
            Ok(inner) => Ok(AsyncFd { inner }),
            Err(e) => {
                let (inner, cause) = e.into_parts();
                Err(AsyncFdRegisterError { inner, cause })
            }
        }
    }

    /// Returns a shared reference to the backing object of this `AsyncFd`.
    #[inline]
    pub fn get_ref(&self) -> &T {
        self.inner.get_ref()
    }

    /// Returns a mutable reference to the backing object of this `AsyncFd`.
    #[inline]
    pub fn get_mut(&mut self) -> &mut T {
        self.inner.get_mut()
    }

    /// Deregisters this file descriptor (cancels its polls) and returns ownership of the backing
    /// object.
    pub fn into_inner(self) -> T {
        self.inner.into_inner()
    }

    /// Polls for read readiness. One waker per direction: of two tasks polling this, only the
    /// last one is woken.
    pub fn poll_read_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.inner.poll_read_ready(cx))?.ready();
        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// Polls for read readiness, with a mutable guard.
    pub fn poll_read_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.inner.poll_read_ready(cx))?.ready();
        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// Polls for write readiness. One waker per direction, as for
    /// [`poll_read_ready`](Self::poll_read_ready).
    pub fn poll_write_ready<'a>(
        &'a self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyGuard<'a, T>>> {
        let event = ready!(self.inner.poll_write_ready(cx))?.ready();
        Poll::Ready(Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// Polls for write readiness, with a mutable guard.
    pub fn poll_write_ready_mut<'a>(
        &'a mut self,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<AsyncFdReadyMutGuard<'a, T>>> {
        let event = ready!(self.inner.poll_write_ready(cx))?.ready();
        Poll::Ready(Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        }))
    }

    /// Waits for any of the requested ready states. Cancel safe; every waiting task is woken.
    pub async fn ready(&self, interest: Interest) -> io::Result<AsyncFdReadyGuard<'_, T>> {
        let interest = to_engine_interest(interest)?;
        let event = self.inner.ready(interest).await?.ready();
        Ok(AsyncFdReadyGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// Waits for any of the requested ready states, with a mutable guard.
    pub async fn ready_mut(
        &mut self,
        interest: Interest,
    ) -> io::Result<AsyncFdReadyMutGuard<'_, T>> {
        let interest = to_engine_interest(interest)?;
        // gk: the engine's `ready_mut` borrows only the readiness state across the wait, so the
        // future is `Send` for `T: Send` (as tokio's), not only for `T: Sync`.
        let event = self.inner.ready_mut(interest).await?.ready();
        Ok(AsyncFdReadyMutGuard {
            async_fd: self,
            event: Some(event),
        })
    }

    /// Waits for the file descriptor to become readable.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn readable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::READABLE).await
    }

    /// Waits for the file descriptor to become readable, with a mutable guard.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn readable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::READABLE).await
    }

    /// Waits for the file descriptor to become writable.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn writable<'a>(&'a self) -> io::Result<AsyncFdReadyGuard<'a, T>> {
        self.ready(Interest::WRITABLE).await
    }

    /// Waits for the file descriptor to become writable, with a mutable guard.
    #[allow(clippy::needless_lifetimes)] // The lifetime improves rustdoc rendering.
    pub async fn writable_mut<'a>(&'a mut self) -> io::Result<AsyncFdReadyMutGuard<'a, T>> {
        self.ready_mut(Interest::WRITABLE).await
    }

    /// Reads or writes from the file descriptor using a user-provided IO operation: waits for
    /// `interest`, calls `f`, and on `WouldBlock` clears the readiness and waits again.
    pub async fn async_io<R>(
        &self,
        interest: Interest,
        f: impl FnMut(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.inner.async_io(interest, f).await
    }

    /// [`async_io`](Self::async_io) with mutable access to the backing object.
    pub async fn async_io_mut<R>(
        &mut self,
        interest: Interest,
        f: impl FnMut(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.inner.async_io_mut(interest, f).await
    }

    /// Tries to read or write using a user-provided IO operation: `WouldBlock` without calling
    /// `f` if `interest` is not ready; on `f`'s `WouldBlock`, the readiness is cleared.
    pub fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce(&T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.inner.try_io(interest, f)
    }

    /// [`try_io`](Self::try_io) with mutable access to the backing object.
    pub fn try_io_mut<R>(
        &mut self,
        interest: Interest,
        f: impl FnOnce(&mut T) -> io::Result<R>,
    ) -> io::Result<R> {
        let interest = to_engine_interest(interest)?;
        self.inner.try_io_mut(interest, f)
    }

    /// Creates an `AsyncFd` for read and write readiness. Never fails here (tokio: panics
    /// outside a runtime; here the first wait does).
    #[inline]
    #[track_caller]
    #[deprecated(
        note = "unsound due to lack of I/O safety; use `AsyncFd::register` instead (see https://github.com/tokio-rs/tokio/pull/8587)"
    )]
    pub fn new(inner: T) -> io::Result<Self> {
        Ok(Self::build(inner, Interest::READABLE | Interest::WRITABLE)?)
    }

    /// Creates an `AsyncFd` with the given interest (`PRIORITY`: `Unsupported`).
    #[inline]
    #[track_caller]
    #[deprecated(
        note = "unsound due to lack of I/O safety; use `AsyncFd::register_with_interest` instead (see https://github.com/tokio-rs/tokio/pull/8587)"
    )]
    pub fn with_interest(inner: T, interest: Interest) -> io::Result<Self> {
        Ok(Self::build(inner, interest)?)
    }

    /// Like `new`, handing `inner` back on error.
    #[inline]
    #[track_caller]
    #[deprecated(
        note = "unsound due to lack of I/O safety; use `AsyncFd::register` instead (see https://github.com/tokio-rs/tokio/pull/8587)"
    )]
    pub fn try_new(inner: T) -> Result<Self, AsyncFdRegisterError<T>> {
        Self::build(inner, Interest::READABLE | Interest::WRITABLE)
    }

    /// Like `with_interest`, handing `inner` back on error (`PRIORITY`: `Unsupported`).
    #[inline]
    #[track_caller]
    #[deprecated(
        note = "unsound due to lack of I/O safety; use `AsyncFd::register_with_interest` instead (see https://github.com/tokio-rs/tokio/pull/8587)"
    )]
    pub fn try_with_interest(
        inner: T,
        interest: Interest,
    ) -> Result<Self, AsyncFdRegisterError<T>> {
        Self::build(inner, interest)
    }
}

impl<T: AsRawFd> AsRawFd for AsyncFd<T> {
    fn as_raw_fd(&self) -> RawFd {
        self.inner.as_raw_fd()
    }
}

impl<T: AsRawFd> std::os::unix::io::AsFd for AsyncFd<T> {
    fn as_fd(&self) -> std::os::unix::io::BorrowedFd<'_> {
        // SAFETY: the fd is the one `T` had at construction, which the contract of `register`
        // (tokio's, the same for the deprecated safe constructors) keeps open and unchanged while
        // the `AsyncFd` lives; the `BorrowedFd` cannot outlive `&self`. As tokio's impl.
        unsafe { std::os::unix::io::BorrowedFd::borrow_raw(self.as_raw_fd()) }
    }
}

impl<T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFd<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AsyncFd")
            .field("inner", self.inner.get_ref())
            .finish()
    }
}

/// Clear the bits of `ready` from `event`, keeping its tick; the rest stays in the guard.
fn clear_matching<T: AsRawFd>(
    fd: &AsyncFd<T>,
    event: &mut Option<monoio::io::Ready>,
    ready: Ready,
) {
    if let Some(ev) = event.take() {
        let mask = to_engine_ready(ready);
        fd.inner.clear_readiness(ev & mask);
        let left = ev - mask;
        if !left.is_empty() {
            *event = Some(left);
        }
    }
}

fn guard_ready(event: Option<monoio::io::Ready>) -> Ready {
    event.map_or(Ready::EMPTY, Ready::from)
}

impl<'a, Inner: AsRawFd> AsyncFdReadyGuard<'a, Inner> {
    /// Indicates to tokio that the file descriptor is no longer ready. All internal readiness
    /// flags will be cleared, and tokio will wait for the next edge-triggered readiness
    /// notification from the OS.
    pub fn clear_ready(&mut self) {
        if let Some(ev) = self.event.take() {
            self.async_fd.inner.clear_readiness(ev);
        }
    }

    /// Indicates to tokio that the file descriptor no longer has a specific readiness
    /// (`READ_CLOSED`/`WRITE_CLOSED` stay set; `PRIORITY` never is).
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        clear_matching(self.async_fd, &mut self.event, ready);
    }

    /// This method should be invoked when you intentionally want to keep the ready flag
    /// asserted. While this function is itself a no-op, it satisfies the `#[must_use]`
    /// constraint on the guard.
    pub fn retain_ready(&mut self) {}

    /// Get the [`Ready`] value associated with this guard.
    pub fn ready(&self) -> Ready {
        guard_ready(self.event)
    }

    /// Performs the provided IO operation; on `WouldBlock`, clears the readiness and returns
    /// `Err(TryIoError)`.
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&'a AsyncFd<Inner>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        let result = f(self.async_fd);
        match result {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            result => Ok(result),
        }
    }

    /// Returns a shared reference to the inner [`AsyncFd`].
    pub fn get_ref(&self) -> &'a AsyncFd<Inner> {
        self.async_fd
    }

    /// Returns a shared reference to the backing object of the inner [`AsyncFd`].
    pub fn get_inner(&self) -> &'a Inner {
        self.get_ref().get_ref()
    }
}

impl<'a, Inner: AsRawFd> AsyncFdReadyMutGuard<'a, Inner> {
    /// See [`AsyncFdReadyGuard::clear_ready`].
    pub fn clear_ready(&mut self) {
        if let Some(ev) = self.event.take() {
            self.async_fd.inner.clear_readiness(ev);
        }
    }

    /// See [`AsyncFdReadyGuard::clear_ready_matching`].
    pub fn clear_ready_matching(&mut self, ready: Ready) {
        clear_matching(self.async_fd, &mut self.event, ready);
    }

    /// See [`AsyncFdReadyGuard::retain_ready`].
    pub fn retain_ready(&mut self) {}

    /// Get the [`Ready`] value associated with this guard.
    pub fn ready(&self) -> Ready {
        guard_ready(self.event)
    }

    /// Performs the provided IO operation; on `WouldBlock`, clears the readiness and returns
    /// `Err(TryIoError)`.
    pub fn try_io<R>(
        &mut self,
        f: impl FnOnce(&mut AsyncFd<Inner>) -> io::Result<R>,
    ) -> Result<io::Result<R>, TryIoError> {
        let result = f(self.async_fd);
        match result {
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                self.clear_ready();
                Err(TryIoError(()))
            }
            result => Ok(result),
        }
    }

    /// Returns a shared reference to the inner [`AsyncFd`].
    pub fn get_ref(&self) -> &AsyncFd<Inner> {
        self.async_fd
    }

    /// Returns a mutable reference to the inner [`AsyncFd`].
    pub fn get_mut(&mut self) -> &mut AsyncFd<Inner> {
        self.async_fd
    }

    /// Returns a shared reference to the backing object of the inner [`AsyncFd`].
    pub fn get_inner(&self) -> &Inner {
        self.get_ref().get_ref()
    }

    /// Returns a mutable reference to the backing object of the inner [`AsyncFd`].
    pub fn get_inner_mut(&mut self) -> &mut Inner {
        self.get_mut().get_mut()
    }
}

impl<'a, T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFdReadyGuard<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

impl<'a, T: std::fmt::Debug + AsRawFd> std::fmt::Debug for AsyncFdReadyMutGuard<'a, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MutReadyGuard")
            .field("async_fd", &self.async_fd)
            .finish()
    }
}

/// The error type returned by [`try_io`].
///
/// This error indicates that the IO resource returned a [`WouldBlock`] error.
///
/// [`WouldBlock`]: std::io::ErrorKind::WouldBlock
/// [`try_io`]: method@AsyncFdReadyGuard::try_io
#[derive(Debug)]
pub struct TryIoError(());

/// Error returned by [`register`](AsyncFd::register) / `try_new` and friends: holds the IO
/// object back. Here only for `Interest::PRIORITY` (`ErrorKind::Unsupported`).
pub struct AsyncFdRegisterError<T> {
    inner: T,
    cause: io::Error,
}

/// The old name of [`AsyncFdRegisterError`].
#[doc(hidden)]
#[deprecated(note = "use `AsyncFdRegisterError` instead")]
pub type AsyncFdTryNewError<T> = AsyncFdRegisterError<T>;

impl<T> AsyncFdRegisterError<T> {
    /// Returns the original object passed to the constructor and the underlying error.
    pub fn into_parts(self) -> (T, io::Error) {
        (self.inner, self.cause)
    }
}

impl<T> fmt::Display for AsyncFdRegisterError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.cause, f)
    }
}

impl<T> fmt::Debug for AsyncFdRegisterError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.cause, f)
    }
}

impl<T> Error for AsyncFdRegisterError<T> {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.cause)
    }
}

impl<T> From<AsyncFdRegisterError<T>> for io::Error {
    fn from(value: AsyncFdRegisterError<T>) -> Self {
        value.cause
    }
}
