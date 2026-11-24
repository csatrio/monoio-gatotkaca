//! Owned zero-copy TCP sends (Z1, feature `gk` + `net`): the engine's
//! `monoio::net::TcpStream::write_bytes_zc` (E23, `IORING_OP_SEND_ZC`) for [`TcpStream`].
//!
//! Two ways in:
//! - [`TcpStreamZcExt::write_bytes_zc`]: send an owned `Bytes` directly.
//! - The **lend side channel** ([`ZcLender`]): code that hands a large `Bytes` to a writer that only
//!   passes borrowed `IoSlice`s down (tungstenite behind hyper's `Upgraded`) first lends a clone of
//!   it to the stream. When `poll_write`/`poll_write_vectored` of the stream then gets a slice that
//!   lies entirely inside a lent `Bytes`, it sends that range zero-copy from the lent clone.
//!
//! # Invariants
//! 1. **Owned only.** `SEND_ZC` is only ever submitted on a `Bytes::slice` of a lent (owned) clone,
//!    never on the caller's borrowed slice. A slice qualifies only if `[ptr, ptr + len)` lies inside
//!    `[e.ptr, e.ptr + e.len)` of a lent entry `e` that the registry holds: the clone keeps that
//!    memory alive and unchanged, so the range *is* the caller's bytes. Everything else goes through
//!    the readiness `writev` exactly as before (no copy anywhere), so the bytes before a lent slice
//!    (a WebSocket header) are written first, in order.
//! 2. **Buffer lifetime.** The op owns its `Bytes` until the notification CQE (engine E23): dropping
//!    the stream, the caller's future, or the runtime never frees memory the kernel still reads.
//!    Dropping the stream cancels a send that has no result yet (one waiting for socket buffer
//!    space would otherwise keep the socket open through its duplicate fd). A send that has its
//!    result no longer holds the socket (engine: the op gives up its fd at the send result), so
//!    dropping the stream closes it at once, like tokio: the kernel sends the queued bytes and
//!    then the FIN (an `SO_LINGER(0)` close resets and drops them, as for any queued bytes), and
//!    the buffer stays alive until the notification, which comes once the peer acknowledged the
//!    bytes or the kernel gave the connection up. A peer that stops reading thus never keeps a
//!    dropped stream's socket open (#1464). After the first zero-copy send the stream holds a
//!    second fd (the duplicate the ring ops use) for its life.
//! 3. **AsyncWrite contract.** A submitted send is recorded as in flight. `poll_write` returns
//!    `Pending` until its send result; the next `poll_write`/`poll_write_vectored` (which must offer
//!    the same bytes first, as every retrying writer does) reports that result and never submits it
//!    again. `poll_flush` and `poll_shutdown` wait for the result first (keeping it for that report),
//!    so a FIN never overtakes the send. A caller that drops its write future leaves the op recorded
//!    in the stream: the next write completes it first. A caller that offers other bytes after
//!    `Pending` gets an error (the lent bytes went out; the stream no longer matches its view); an
//!    empty write meanwhile returns `Ok(0)`. A send that fails with an OS error (from the CQE or
//!    the submission) sent nothing, so the retry goes through `writev` instead (which reports the
//!    real error, if any); `EOPNOTSUPP`/`EINVAL` also stop lending on that stream (silent
//!    fallback). A send whose result is unknown (an error without an OS error code: the runtime
//!    that ran it was dropped before its first CQE) may have queued some or all of its bytes, so
//!    the retry gets that error and nothing is resent.
//! 4. **Bounded registry.** At most [`MAX_LENT`] entries; the oldest is evicted. An entry is removed
//!    once its last byte was sent zero-copy, or once its tail is too short for zero-copy (it then goes
//!    out through `writev`), and all of them when the stream is dropped. A lender whose stream is gone
//!    does nothing. [`ZcLender::unlend`] withdraws a lent buffer that no write has used yet (its
//!    writer refused the message before writing any of it); an entry a write has looked up stays,
//!    and in any case a send in flight owns its own clone of the bytes (invariant 2).
//! 5. **Hot path.** Without lent entries and with nothing in flight a write costs one check of a
//!    plain field and, if a lender was ever made, one atomic load: no lock, no allocation.
//!
//! Only [`TcpStream`]'s own `AsyncWrite` methods see the in-flight send. Mixing `try_write`, the
//! split halves or `into_std` with a write that returned `Pending` can reorder bytes (the send is
//! already submitted); retrying writers (hyper, tungstenite) never do that.
//!
//! Zero-copy is used from [`ZC_MIN_LEN`] (16 KiB, fixed). kTLS streams are another type
//! (`gk::ktls::KtlsStream`) and never get here; a stream wrapped in TLS in user space only writes
//! ciphertext, which is never inside a lent buffer, so it takes the plain path.

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::io::{self, IoSlice};
use std::os::fd::{AsFd, BorrowedFd};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::task::{ready, Context, Poll};

use bytes::Bytes;
use monoio::net::tcp::WriteBytesZc;

use crate::net::TcpStream;

/// Size from which a write is sent zero-copy (16 KiB; the engine's `ZC_MIN_LEN`).
pub const ZC_MIN_LEN: usize = monoio::net::ZC_MIN_LEN;

/// Most lent buffers a stream keeps; lending one more evicts the oldest.
pub const MAX_LENT: usize = 8;

/// Longest single zero-copy send, 4 MiB (the engine's `MAX_ZC_LEN`: the SQE length is a `u32`, and
/// the kernel charges a send's whole length against `RLIMIT_MEMLOCK`). A longer write sends at
/// most this much and reports the short count.
pub const MAX_ZC_LEN: usize = monoio::net::MAX_ZC_LEN;

/// Zero-copy sends on a [`TcpStream`].
pub trait TcpStreamZcExt {
    /// Sends `buf` with `IORING_OP_SEND_ZC`; resolves to the bytes sent, which may be fewer than
    /// `buf` holds (at most [`MAX_ZC_LEN`] per call: send the rest with `buf.slice(n..)`). `buf`
    /// is kept until the kernel released it (the notification CQE), even if this future is
    /// dropped. The future is `Send`.
    ///
    /// Await it before writing to the stream any other way: the send is submitted when this is
    /// called, and another write before its result could overtake it. Outside a runtime (or if the
    /// socket cannot be duplicated for the ring) it resolves to an error. An error without an OS
    /// error code (`raw_os_error()` is `None`, e.g. the runtime that ran the send was dropped)
    /// leaves it unknown how much was sent: do not resend those bytes.
    fn write_bytes_zc(
        &self,
        buf: Bytes,
    ) -> impl Future<Output = io::Result<usize>> + Send + 'static;

    /// A handle to lend buffers to this stream (see the [module docs](self)). Cheap to clone,
    /// `Send + Sync`; it does not keep the stream alive.
    fn zc_lender(&self) -> ZcLender;
}

impl TcpStreamZcExt for TcpStream {
    fn write_bytes_zc(
        &self,
        buf: Bytes,
    ) -> impl Future<Output = io::Result<usize>> + Send + 'static {
        let res = self.zc.shared().start(self.as_fd(), buf);
        async move {
            match res {
                Ok(f) => f.await,
                Err(e) => Err(e),
            }
        }
    }

    fn zc_lender(&self) -> ZcLender {
        ZcLender(Arc::downgrade(self.zc.shared()))
    }
}

/// Lends owned buffers to one [`TcpStream`] so that its writes of their bytes go out zero-copy (see
/// the [module docs](self)).
#[derive(Clone)]
pub struct ZcLender(Weak<Shared>);

impl ZcLender {
    /// Lends a clone of `buf` if it is at least [`ZC_MIN_LEN`] long and the stream still exists;
    /// returns whether it did. Lend right before handing `buf` to the writer.
    pub fn lend(&self, buf: &Bytes) -> bool {
        if buf.len() < ZC_MIN_LEN {
            return false;
        }
        match self.0.upgrade() {
            Some(shared) => {
                shared.lent.lend(buf.clone());
                true
            }
            None => false,
        }
    }

    /// Withdraws a lend of `buf` (the same memory and length as lent) that no write of the stream
    /// has used yet; returns whether it did. Call it when the writer refused `buf` without writing
    /// any of it (tungstenite's `start_send` returning an error), so the registry does not hold
    /// the buffer until it is evicted. An entry a write already looked up is left alone: the rest of
    /// that message still goes out from it, and a zero-copy send in flight keeps its own clone of
    /// the bytes until the kernel released them, whatever the registry does. Of several equal
    /// lends, the newest unused one is withdrawn.
    pub fn unlend(&self, buf: &Bytes) -> bool {
        if buf.len() < ZC_MIN_LEN {
            return false;
        }
        match self.0.upgrade() {
            Some(shared) => shared.lent.unlend(buf.as_ptr() as usize, buf.len()),
            None => false,
        }
    }

    /// Whether the stream still exists.
    pub fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }
}

impl fmt::Debug for ZcLender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZcLender")
            .field("alive", &self.is_alive())
            .finish()
    }
}

/// Zero-copy send counters of the current thread's ring (feature `gk-metrics`).
#[cfg(feature = "gk-metrics")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZcStats {
    /// `SEND_ZC`/`SENDMSG_ZC` submitted.
    pub sends: u64,
    /// Notification CQEs: buffers the kernel released.
    pub notifs: u64,
}

/// The counters of this thread's ring; `None` outside a runtime.
#[cfg(feature = "gk-metrics")]
pub fn zc_stats() -> Option<ZcStats> {
    monoio::in_runtime().then(|| {
        let s = monoio::driver_stats();
        ZcStats {
            sends: s.zc_sends,
            notifs: s.zc_notifs,
        }
    })
}

// ===== the registry =====

/// The lent buffers of one stream. `count` mirrors `entries.len()` so that writers can skip the
/// lock when nothing is lent; it is only a hint (a stale value costs one lock or one missed
/// zero-copy), never a soundness condition: the entries themselves are only read under the lock.
pub(crate) struct Lent {
    count: AtomicUsize,
    entries: Mutex<VecDeque<Entry>>,
    /// Zero-copy does not work on this socket (`EOPNOTSUPP`/`EINVAL` from `SEND_ZC`, or no
    /// duplicate fd): lending is refused from now on.
    disabled: AtomicBool,
}

/// One lent buffer.
struct Entry {
    bytes: Bytes,
    /// A write found a range in it (it may be in flight or partly sent): `unlend` leaves it.
    used: bool,
}

/// Where a run of bytes lies in the lent buffers.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Found {
    /// Not inside any lent buffer.
    None,
    /// Inside a lent buffer: the owned clone of exactly those bytes, and whether they end where
    /// the buffer ends.
    Owned { bytes: Bytes, to_end: bool },
}

impl Lent {
    pub(crate) fn new() -> Self {
        Lent {
            count: AtomicUsize::new(0),
            entries: Mutex::new(VecDeque::new()),
            disabled: AtomicBool::new(false),
        }
    }

    fn lock(&self) -> MutexGuard<'_, VecDeque<Entry>> {
        // Nothing panics under the lock; the deque stays consistent.
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether anything is lent (a hint; see the type docs).
    #[inline]
    pub(crate) fn any(&self) -> bool {
        self.count.load(Ordering::Acquire) != 0
    }

    /// Refuses lending from now on and drops what is lent.
    pub(crate) fn disable(&self) {
        self.disabled.store(true, Ordering::Release);
        let dropped = {
            let mut e = self.lock();
            self.count.store(0, Ordering::Release);
            std::mem::take(&mut *e)
        };
        drop(dropped);
    }

    pub(crate) fn lend(&self, buf: Bytes) {
        if self.disabled.load(Ordering::Acquire) {
            return;
        }
        let evicted = {
            let mut e = self.lock();
            // Checked again under the lock: `disable` empties the deque under it.
            if self.disabled.load(Ordering::Relaxed) {
                return;
            }
            let evicted = if e.len() >= MAX_LENT {
                e.pop_front().map(|e| e.bytes)
            } else {
                None
            };
            e.push_back(Entry {
                bytes: buf,
                used: false,
            });
            self.count.store(e.len(), Ordering::Release);
            evicted
        };
        // Dropped outside the lock (it may free a large buffer).
        drop(evicted);
    }

    /// The owned clone of `[ptr, ptr + len)` if a lent buffer holds all of it. `len > 0`.
    fn find_in(entries: &VecDeque<Entry>, ptr: usize, len: usize) -> Option<(usize, Bytes, bool)> {
        let end = ptr.checked_add(len)?;
        entries.iter().enumerate().find_map(|(i, e)| {
            let e = &e.bytes;
            let start = e.as_ptr() as usize;
            let e_end = start + e.len();
            (start <= ptr && end <= e_end).then(|| {
                // In range: `ptr - start + len <= e.len()`.
                (i, e.slice(ptr - start..end - start), end == e_end)
            })
        })
    }

    /// Looks up `[ptr, ptr + len)`. If it lies in a lent buffer but is shorter than
    /// [`ZC_MIN_LEN`] and reaches that buffer's end, the buffer is dropped from the registry: the
    /// rest of it goes out through `writev`, and a later write of it only gets shorter.
    pub(crate) fn find(&self, ptr: usize, len: usize) -> Found {
        if len == 0 {
            return Found::None;
        }
        let removed;
        let found = {
            let mut e = self.lock();
            match Self::find_in(&e, ptr, len) {
                None => return Found::None,
                Some((i, bytes, to_end)) if len < ZC_MIN_LEN => {
                    removed = if to_end { e.remove(i) } else { None };
                    self.count.store(e.len(), Ordering::Release);
                    drop(bytes);
                    Found::None
                }
                Some((i, bytes, to_end)) => {
                    removed = None;
                    e[i].used = true;
                    Found::Owned { bytes, to_end }
                }
            }
        };
        drop(removed);
        found
    }

    /// Drops the lent buffer that ends at `end` (its last byte was sent zero-copy).
    pub(crate) fn remove_ending_at(&self, end: usize) {
        let removed = {
            let mut e = self.lock();
            let i = e.iter().position(|e| {
                e.bytes.as_ptr() as usize + e.bytes.len() == end && !e.bytes.is_empty()
            });
            let removed = i.and_then(|i| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        drop(removed);
    }

    /// Drops the lent buffer that holds `[ptr, ptr + len)` (its bytes go out through `writev`
    /// from now on).
    pub(crate) fn remove_containing(&self, ptr: usize, len: usize) {
        let removed = {
            let mut e = self.lock();
            let removed = Self::find_in(&e, ptr, len).and_then(|(i, _, _)| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        drop(removed);
    }

    /// Drops the newest lent buffer that is exactly `[ptr, ptr + len)` and that no write has used;
    /// whether there was one.
    pub(crate) fn unlend(&self, ptr: usize, len: usize) -> bool {
        let removed = {
            let mut e = self.lock();
            let i = e
                .iter()
                .rposition(|e| !e.used && e.bytes.as_ptr() as usize == ptr && e.bytes.len() == len);
            let removed = i.and_then(|i| e.remove(i));
            self.count.store(e.len(), Ordering::Release);
            removed
        };
        let did = removed.is_some();
        // Dropped outside the lock (it may free a large buffer).
        drop(removed);
        did
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().len()
    }
}

// ===== per-stream state =====

/// What a stream shares with its lenders and its zero-copy sends.
pub(crate) struct Shared {
    lent: Lent,
    /// A duplicate of the socket's fd as an engine stream, made on the first zero-copy send. Each
    /// send's op holds its own reference, so the socket stays open until the op ends even if the
    /// tokio stream (and its fd) is gone.
    engine: OnceLock<monoio::net::TcpStream>,
}

impl Shared {
    fn engine(&self, fd: BorrowedFd<'_>) -> io::Result<&monoio::net::TcpStream> {
        if let Some(e) = self.engine.get() {
            return Ok(e);
        }
        let e = fd
            .try_clone_to_owned()
            .and_then(|dup| monoio::net::TcpStream::from_std(std::net::TcpStream::from(dup)))
            .inspect_err(|_| self.lent.disable())?;
        // A racing first send may have set it; ours is then dropped (closes the extra dup).
        let _ = self.engine.set(e);
        Ok(self.engine.get().expect("set above"))
    }

    /// Submits a zero-copy send of `buf` (needs a runtime on this thread).
    fn start(&self, fd: BorrowedFd<'_>, buf: Bytes) -> io::Result<WriteBytesZc> {
        if !monoio::in_runtime() {
            return Err(io::Error::other(
                "zero-copy send outside a runtime (no io_uring on this thread)",
            ));
        }
        Ok(self.engine(fd)?.write_bytes_zc(buf))
    }
}

/// A zero-copy send of a lent range that `poll_write` submitted and has not reported yet.
struct InFlight {
    /// The caller's bytes it covers: `[ptr, ptr + len)`.
    ptr: usize,
    len: usize,
    /// The lent buffer ends at `ptr + len`; drop it from the registry once all was sent.
    to_end: bool,
    state: InFlightState,
}

enum InFlightState {
    Running(WriteBytesZc),
    Done(io::Result<usize>),
}

impl InFlight {
    /// Waits for the send result (kept until it is taken).
    fn poll_done(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let InFlightState::Running(f) = &mut self.state {
            let res = ready!(Pin::new(f).poll(cx));
            self.state = InFlightState::Done(res);
        }
        Poll::Ready(())
    }
}

/// The zero-copy part of a [`TcpStream`] (the `gk` field).
pub(crate) struct ZcState {
    shared: OnceLock<Arc<Shared>>,
    /// Only touched through `&mut` (`AsyncWrite` takes `Pin<&mut Self>`): no lock.
    inflight: Option<InFlight>,
}

impl ZcState {
    pub(crate) const fn new() -> Self {
        ZcState {
            shared: OnceLock::new(),
            inflight: None,
        }
    }

    fn shared(&self) -> &Arc<Shared> {
        self.shared.get_or_init(|| {
            Arc::new(Shared {
                lent: Lent::new(),
                engine: OnceLock::new(),
            })
        })
    }

    /// Whether a write takes the plain path at once (invariant 5).
    #[inline]
    pub(crate) fn idle(&self) -> bool {
        self.inflight.is_none() && self.shared.get().is_none_or(|s| !s.lent.any())
    }

    /// `poll_flush`/`poll_shutdown`: wait until the send in flight has its result.
    pub(crate) fn poll_settled(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        match &mut self.inflight {
            Some(f) => f.poll_done(cx),
            None => Poll::Ready(()),
        }
    }

    /// `poll_write_vectored` with zero-copy for lent ranges; `plain` is the readiness `writev`.
    /// Call only when not [`idle`](Self::idle) (it is correct either way).
    pub(crate) fn poll_write_vectored(
        &mut self,
        fd: BorrowedFd<'_>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
        plain: impl FnOnce(&mut Context<'_>, &[IoSlice<'_>]) -> Poll<io::Result<usize>>,
    ) -> Poll<io::Result<usize>> {
        let first = bufs.iter().position(|b| !b.is_empty());

        // 1. A send in flight is reported first, and only to a caller retrying the same bytes.
        if let Some(f) = &mut self.inflight {
            if first.is_none() {
                // An empty write writes nothing; the send stays recorded for the retry.
                return Poll::Ready(Ok(0));
            }
            ready!(f.poll_done(cx));
            let f = self.inflight.take().expect("checked above");
            let InFlightState::Done(res) = f.state else {
                unreachable!("poll_done returned Ready")
            };
            let same =
                first.is_some_and(|i| bufs[i].as_ptr() as usize == f.ptr && bufs[i].len() >= f.len);
            if let (Ok(n), Some(shared)) = (&res, self.shared.get()) {
                if f.to_end && *n == f.len {
                    shared.lent.remove_ending_at(f.ptr + f.len);
                }
            }
            if !same {
                return Poll::Ready(Err(io::Error::other(
                    "write retried with other bytes while a zero-copy send of the earlier ones was in flight",
                )));
            }
            let e = match res {
                Ok(n) => return Poll::Ready(Ok(n)),
                Err(e) => e,
            };
            // Either way the range leaves the registry, so neither a `Pending` from `writev` nor
            // a caller retrying after the error is followed by a second `SEND_ZC` of it.
            let failure = Failure::of(&e);
            if let Some(shared) = self.shared.get() {
                if failure == Failure::Unsupported {
                    shared.lent.disable();
                } else {
                    shared.lent.remove_containing(f.ptr, f.len);
                }
            }
            return match failure {
                // A send that fails with an OS error sent nothing (a partial send reports its
                // count instead), so the same bytes go through the plain path, which gives the
                // real error if the socket is broken.
                Failure::Unsupported | Failure::NothingSent => plain(cx, bufs),
                // The result is unknown (bytes may be queued): resending could duplicate them.
                Failure::Unknown => Poll::Ready(Err(e)),
            };
        }

        let Some(first) = first else {
            return plain(cx, bufs);
        };
        let Some(shared) = self.shared.get().filter(|s| s.lent.any()) else {
            return plain(cx, bufs);
        };

        // 2. The first slice that lies in a lent buffer and is long enough.
        let mut hit = None;
        for (i, b) in bufs.iter().enumerate().skip(first) {
            if let Found::Owned { bytes, to_end } = shared.lent.find(b.as_ptr() as usize, b.len()) {
                hit = Some((i, bytes, to_end));
                break;
            }
        }
        let Some((i, bytes, to_end)) = hit else {
            return plain(cx, bufs);
        };
        if i > first {
            // The bytes before it (e.g. a frame header) go out first, through `writev`. The owned
            // clone made by `find` is dropped; the next call finds it again.
            return plain(cx, &bufs[..i]);
        }

        // 3. Submit it and record it as in flight before the first poll. Longer slices than
        //    `MAX_ZC_LEN` are sent in parts of at most that (a short count each).
        let (ptr, mut len) = (bufs[i].as_ptr() as usize, bufs[i].len());
        let (bytes, to_end) = if len > MAX_ZC_LEN {
            len = MAX_ZC_LEN;
            (bytes.slice(..MAX_ZC_LEN), false)
        } else {
            (bytes, to_end)
        };
        let fut = match shared.start(fd, bytes) {
            Ok(f) => f,
            // No ring here (or no dup fd): plain path, nothing was submitted.
            Err(_) => return plain(cx, bufs),
        };
        self.inflight = Some(InFlight {
            ptr,
            len,
            to_end,
            state: InFlightState::Running(fut),
        });
        self.poll_write_vectored(fd, cx, bufs, plain)
    }
}

/// What a failed zero-copy send means for the bytes it covered (invariant 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    /// `EOPNOTSUPP`/`EINVAL` from the kernel: nothing was sent, and the socket cannot do
    /// zero-copy (stop lending).
    Unsupported,
    /// Another OS error, from the CQE or the submission: nothing was sent.
    NothingSent,
    /// No OS error code (the engine's "the runtime was dropped ..."): the kernel may have queued
    /// some or all of the bytes.
    Unknown,
}

impl Failure {
    fn of(e: &io::Error) -> Self {
        match e.raw_os_error() {
            Some(libc::EOPNOTSUPP | libc::EINVAL) => Failure::Unsupported,
            Some(_) => Failure::NothingSent,
            None => Failure::Unknown,
        }
    }
}

impl Drop for ZcState {
    fn drop(&mut self) {
        // A send still waiting (e.g. for socket buffer space) would hold the socket open through
        // its duplicate fd, so no FIN or RST, for as long as the peer does not read: cancel it. Its
        // buffer stays alive until the kernel released it (engine E23).
        if let Some(InFlight {
            state: InFlightState::Running(f),
            ..
        }) = &self.inflight
        {
            f.cancel();
        }
    }
}

// Like `PollEvented` (and tokio's `TcpStream`): a panic while the state is in use leaves nothing
// half-updated that a caught unwind could observe. The registry tolerates a poisoned lock, and
// `inflight` is replaced as a whole.
impl std::panic::UnwindSafe for ZcState {}
impl std::panic::RefUnwindSafe for ZcState {}

impl fmt::Debug for ZcState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZcState")
            .field("lender", &self.shared.get().is_some())
            .field("inflight", &self.inflight.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    //! The registry alone (no io_uring): run under miri too (`scripts/check/loom-miri.sh`).
    use super::*;

    fn big(n: usize, v: u8) -> Bytes {
        Bytes::from(vec![v; n])
    }

    #[test]
    fn range_inside_only() {
        let l = Lent::new();
        let b = big(64 * 1024, 7);
        l.lend(b.clone());
        let p = b.as_ptr() as usize;
        // whole
        assert_eq!(
            l.find(p, b.len()),
            Found::Owned {
                bytes: b.clone(),
                to_end: true
            }
        );
        // inside, not to the end
        match l.find(p + 100, ZC_MIN_LEN) {
            Found::Owned { bytes, to_end } => {
                assert_eq!(bytes.as_ptr() as usize, p + 100);
                assert_eq!(bytes.len(), ZC_MIN_LEN);
                assert!(!to_end);
            }
            other => panic!("{other:?}"),
        }
        // one byte past the end, or one before the start: not inside
        assert_eq!(l.find(p + 1, b.len()), Found::None);
        assert_eq!(l.find(p.wrapping_sub(1), ZC_MIN_LEN), Found::None);
        // other memory
        let other = big(64 * 1024, 1);
        assert_eq!(l.find(other.as_ptr() as usize, other.len()), Found::None);
        assert_eq!(l.find(usize::MAX - 3, 10), Found::None);
        assert_eq!(l.len(), 1);
    }

    #[test]
    fn short_tail_drops_the_entry() {
        let l = Lent::new();
        let b = big(64 * 1024, 7);
        l.lend(b.clone());
        let p = b.as_ptr() as usize;
        // short, not at the end: kept
        assert_eq!(l.find(p, 100), Found::None);
        assert!(l.any());
        // short tail: dropped
        assert_eq!(l.find(p + b.len() - 100, 100), Found::None);
        assert!(!l.any());
        assert_eq!(l.len(), 0);
    }

    #[test]
    fn bounded_and_removed_when_sent() {
        let l = Lent::new();
        let bufs: Vec<Bytes> = (0..MAX_LENT + 3)
            .map(|i| big(ZC_MIN_LEN, i as u8))
            .collect();
        for b in &bufs {
            l.lend(b.clone());
        }
        assert_eq!(l.len(), MAX_LENT);
        // the oldest three were evicted
        for b in &bufs[..3] {
            assert_eq!(l.find(b.as_ptr() as usize, b.len()), Found::None);
        }
        let last = &bufs[MAX_LENT + 2];
        l.remove_ending_at(last.as_ptr() as usize + last.len());
        assert_eq!(l.len(), MAX_LENT - 1);
        assert_eq!(l.find(last.as_ptr() as usize, last.len()), Found::None);
    }

    #[test]
    fn lender_of_a_dropped_stream_does_nothing() {
        let shared = Arc::new(Shared {
            lent: Lent::new(),
            engine: OnceLock::new(),
        });
        let lender = ZcLender(Arc::downgrade(&shared));
        let b = big(ZC_MIN_LEN, 3);
        assert!(lender.lend(&b));
        assert!(!lender.lend(&big(ZC_MIN_LEN - 1, 3)));
        drop(shared);
        assert!(!lender.lend(&b));
        assert!(!lender.is_alive());
        // the dropped registry released its clone
        assert!(b.is_unique());
    }

    #[test]
    fn unlend_removes_only_an_unused_exact_entry() {
        let l = Lent::new();
        let a = big(64 * 1024, 1);
        let b = big(64 * 1024, 2);
        l.lend(a.clone());
        l.lend(b.clone());
        let (pa, pb) = (a.as_ptr() as usize, b.as_ptr() as usize);
        // not the exact lent range: nothing withdrawn
        assert!(!l.unlend(pa, a.len() - 1));
        assert!(!l.unlend(pa + 1, a.len() - 1));
        assert_eq!(l.len(), 2);
        // unused: withdrawn, the registry's clone is released, the other entry stays
        assert!(l.unlend(pa, a.len()));
        assert!(a.is_unique());
        assert!(!l.unlend(pa, a.len()));
        assert_eq!(l.len(), 1);
        assert_eq!(l.find(pa, a.len()), Found::None);
        // used by a write (a send may be in flight on it): left alone
        assert!(matches!(l.find(pb, ZC_MIN_LEN), Found::Owned { .. }));
        assert!(!l.unlend(pb, b.len()));
        assert_eq!(l.len(), 1);
        assert!(!b.is_unique());
        l.remove_ending_at(pb + b.len());
        assert!(!l.any());
        assert!(b.is_unique());
    }

    #[test]
    fn unlend_of_a_duplicate_keeps_the_used_one() {
        let l = Lent::new();
        let a = big(64 * 1024, 4);
        let p = a.as_ptr() as usize;
        l.lend(a.clone());
        // a write uses the first lend, then the same bytes are lent again and refused
        assert!(matches!(l.find(p, a.len()), Found::Owned { .. }));
        l.lend(a.clone());
        assert!(l.unlend(p, a.len()));
        assert_eq!(l.len(), 1);
        assert!(!l.unlend(p, a.len()), "the used entry was withdrawn");
        assert!(matches!(l.find(p, a.len()), Found::Owned { .. }));
    }

    #[test]
    fn unlend_through_the_lender() {
        let shared = Arc::new(Shared {
            lent: Lent::new(),
            engine: OnceLock::new(),
        });
        let lender = ZcLender(Arc::downgrade(&shared));
        let b = big(ZC_MIN_LEN, 5);
        assert!(lender.lend(&b));
        assert_eq!(shared.lent.len(), 1);
        assert!(lender.unlend(&b));
        assert!(!shared.lent.any());
        assert!(b.is_unique());
        // short buffers are never lent, so never withdrawn
        assert!(!lender.unlend(&big(ZC_MIN_LEN - 1, 5)));
        assert!(lender.lend(&b));
        drop(shared);
        assert!(!lender.unlend(&b));
        assert!(b.is_unique());
    }

    #[test]
    fn only_os_errors_fall_back() {
        let os = |c| io::Error::from_raw_os_error(c);
        assert_eq!(Failure::of(&os(libc::EOPNOTSUPP)), Failure::Unsupported);
        assert_eq!(Failure::of(&os(libc::EINVAL)), Failure::Unsupported);
        assert_eq!(Failure::of(&os(libc::ECONNRESET)), Failure::NothingSent);
        assert_eq!(Failure::of(&os(libc::ECANCELED)), Failure::NothingSent);
        // The engine's synthetic errors carry no OS code: the bytes may be on the wire.
        let dropped =
            io::Error::other("the runtime was dropped before the zero-copy send completed");
        assert_eq!(Failure::of(&dropped), Failure::Unknown);
        assert_eq!(
            Failure::of(&io::Error::new(io::ErrorKind::BrokenPipe, "x")),
            Failure::Unknown
        );
    }

    #[test]
    fn concurrent_lend_and_find() {
        let l = Arc::new(Lent::new());
        let bufs: Arc<Vec<Bytes>> = Arc::new((0..4).map(|i| big(ZC_MIN_LEN, i)).collect());
        let threads: Vec<_> = (0..2)
            .map(|t| {
                let (l, bufs) = (l.clone(), bufs.clone());
                std::thread::spawn(move || {
                    for i in 0..4 {
                        let b = &bufs[(i + t) % 4];
                        if t == 0 {
                            l.lend(b.clone());
                        } else if let Found::Owned { bytes, .. } =
                            l.find(b.as_ptr() as usize, b.len())
                        {
                            // the clone is the same memory and content
                            assert_eq!(bytes.as_ptr(), b.as_ptr());
                            assert_eq!(&bytes[..], &b[..]);
                            l.remove_ending_at(b.as_ptr() as usize + b.len());
                        }
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert!(l.len() <= MAX_LENT);
        assert_eq!(l.any(), l.len() != 0);
    }
}
