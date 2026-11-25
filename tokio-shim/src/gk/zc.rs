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
//!    memory alive and unchanged, so the range *is* the caller's bytes (for a registered buffer,
//!    the handle upgraded from the entry's weak one does, and a buffer whose holders are gone
//!    matches nothing, so memory it gave back and that was read again is never taken for it; see
//!    "Registered buffers"). Everything else goes through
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
//! 4. **Bounded registry.** At most [`MAX_LENT`] plain entries ([`ZcLender::lend`]); lending one
//!    more evicts the oldest plain one. Registered entries ([`ZcLender::lend_fixed`]) are bounded
//!    apart, by their pool (see "Registered buffers"); neither kind evicts the other. An entry is removed
//!    once its last byte was sent zero-copy, or once its tail is too short for zero-copy (it then goes
//!    out through `writev`), and all of them when the stream is dropped (a registered one also once
//!    its buffer's holders are gone, see below). A lender whose stream is gone does nothing.
//!    [`ZcLender::unlend`] withdraws a lent buffer that no write has used yet (its writer refused
//!    the message before writing any of it); an entry a write has looked up stays, and in any case
//!    a send in flight owns its own clone of the bytes (invariant 2).
//! 5. **Hot path.** Without lent entries and with nothing in flight a write costs one check of a
//!    plain field and, if a lender was ever made, one atomic load: no lock, no allocation.
//!
//! Only [`TcpStream`]'s own `AsyncWrite` methods see the in-flight send. Mixing `try_write`, the
//! split halves or `into_std` with a write that returned `Pending` can reorder bytes (the send is
//! already submitted); retrying writers (hyper, tungstenite) never do that.
//!
//! Zero-copy is used from [`ZC_MIN_LEN`] (16 KiB, fixed). kTLS streams are another type
//! (`gk::ktls::KtlsStream`) and never get here; a stream wrapped in TLS in user space only writes
//! ciphertext, which is never inside a lent buffer, so it takes the plain path. (The kernel refuses
//! `SEND_ZC` on a kTLS socket anyway: `EOPNOTSUPP`, the TLS ULP clears `SOCK_SUPPORT_ZC`.)
//!
//! # Registered buffers (static-file tier T1, STIER-FIXED)
//! [`ZcLender::lend_fixed`] lends a [`FixedBytes`] that lives in a registered buffer
//! ([`gk::fixed::read_fixed_at`](super::fixed::read_fixed_at)). The rules above hold, with these
//! differences:
//! - A slice inside it qualifies from [`FIXED_ZC_MIN_LEN`] (256 B, the h2 DATA chain threshold):
//!   a registered buffer costs no page pinning per send, and an HTTP/2 writer splits a chunk into
//!   frames of any size (`max_frame_size`, the flow-control window).
//! - The slice goes out with `SEND_ZC` on a registered view of exactly its range
//!   (`FrozenFixedBuf::slice`, no copy) and the buffer's `buf_index`, when the write runs on the
//!   thread that read the buffer (always, for a per-core server); elsewhere with `SEND_ZC` on the
//!   owned `Bytes` slice. Either op holds the buffer (out of its pool) until its notification CQE.
//! - Ranges may be written in any order: the entry counts the bytes sent, zero-copy or (a slice
//!   shorter than [`FIXED_ZC_MIN_LEN`]) through `writev` from the lent memory itself, and leaves
//!   the registry once all of them were (or, as before, when a short tail reaching its end goes out
//!   through `writev`, when it is evicted, withdrawn or its stream is dropped).
//! - The registry holds no clone of a registered buffer, only a weak handle (upgraded while a
//!   write looks a range up): the buffer goes back to its pool once every holder is gone (the
//!   writer's clones of the bytes and every send of a range of it, until its notification CQE;
//!   `gk::fixed`, invariant 2), whatever the registry still lists. A lent chunk the writer drops
//!   before all of it passed the stream (an HTTP/2 stream reset mid-chunk, or a tail it copies
//!   into its own buffer) thus never keeps its buffer out of the pool (#1497); its entry no
//!   longer matches anything and is swept at the next lend or lookup.
//! - A send recorded in flight keeps a weak handle of its buffer too. Once that buffer is dead,
//!   the pool may give its memory to a new read: a retry at the same address then offers other
//!   bytes (contract 3, an error), and the send's count is not charged to a newer entry there.
//! - The registry keeps up to as many live registered entries as the buffer's pool has buffers
//!   (32 by default; at least [`MAX_LENT`]) before it evicts the oldest registered one, and sweeps
//!   dead ones first: each live one holds a pool buffer, so a writer that lends one chunk per
//!   buffer never loses a live lend. hyper's h2 body pipe lends the next chunk of every stream
//!   before it waits for capacity, so a connection with 5 or more streams held more than
//!   `MAX_LENT` live lends, and the evicted chunk being sent went out through `writev`
//!   (STIER-ZC-FIXED-BOUND). Evicting drops only a weak handle: it never frees a buffer.
//! - An iovec that only partly overlaps a lent buffer is not inside it: it goes through `writev`.

use std::fmt;
use std::future::Future;
use std::io::{self, IoSlice};
use std::os::fd::{AsFd, BorrowedFd};
use std::pin::Pin;
use std::sync::{Arc, OnceLock, Weak};
use std::task::{ready, Context, Poll};

use bytes::Bytes;
use monoio::net::tcp::WriteBytesZc;
use monoio::uring::FrozenFixedBuf;

use self::lent::{FixedSource, Found, Lent};
use super::fixed::FixedBytes;
use crate::net::TcpStream;

mod lent;

pub use self::lent::{FIXED_ZC_MIN_LEN, MAX_LENT, ZC_MIN_LEN};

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

    /// Lends `buf` so that writes of its bytes go out zero-copy from its registered buffer (see
    /// the [module docs](self#registered-buffers-static-file-tier-t1-stier-fixed)); returns whether
    /// it did. A registered one is lent from [`FIXED_ZC_MIN_LEN`] bytes on; a plain one (the read
    /// did not get a registered buffer) is lent like [`lend`](Self::lend). Lend exactly the bytes
    /// the writer will write, right before handing them to it. The registry keeps no clone of a
    /// registered buffer: it goes back to its pool once `buf`'s clones and the sends of it are
    /// gone, also if part of it was never written (withdraw a lend that is not written with
    /// [`unlend`](Self::unlend)`(buf.bytes())` to free its registry slot at once).
    pub fn lend_fixed(&self, buf: &FixedBytes) -> bool {
        let Some(home) = buf.home() else {
            return self.lend(buf.bytes());
        };
        if buf.len() < FIXED_ZC_MIN_LEN {
            return false;
        }
        match self.0.upgrade() {
            Some(shared) => {
                let source: Weak<dyn FixedSource> = Arc::downgrade(home) as Weak<_>;
                shared.lent.lend_fixed(
                    buf.bytes().as_ptr() as usize,
                    buf.len(),
                    source,
                    home.pool_capacity,
                );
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
    /// lends, the newest unused one is withdrawn. Works for both kinds of lend (for
    /// [`lend_fixed`](Self::lend_fixed), pass `buf.bytes()`).
    pub fn unlend(&self, buf: &Bytes) -> bool {
        if buf.is_empty() {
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
        Self::need_runtime()?;
        Ok(self.engine(fd)?.write_bytes_zc(buf))
    }

    /// Submits a zero-copy send of a registered view (needs a runtime on this thread).
    fn start_fixed(&self, fd: BorrowedFd<'_>, buf: FrozenFixedBuf) -> io::Result<WriteBytesZc> {
        Self::need_runtime()?;
        Ok(self.engine(fd)?.write_fixed_zc(buf))
    }

    fn need_runtime() -> io::Result<()> {
        if monoio::in_runtime() {
            Ok(())
        } else {
            Err(io::Error::other(
                "zero-copy send outside a runtime (no io_uring on this thread)",
            ))
        }
    }
}

/// A zero-copy send of a lent range that `poll_write` submitted and has not reported yet.
struct InFlight {
    /// The caller's bytes it covers: `[ptr, ptr + len)`.
    ptr: usize,
    len: usize,
    /// The lent buffer ends at `ptr + len`; drop it from the registry once all was sent.
    to_end: bool,
    /// The range is in a registered lent buffer (its entry counts the bytes sent instead): that
    /// buffer, weakly. A retry offers the same bytes only while it is alive: once the caller's
    /// clones are gone (and the send's notification came) the pool may hand the memory to a new
    /// read, whose bytes at the same address are other bytes.
    fixed: Option<Weak<dyn FixedSource>>,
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
            // Once the lent buffer is dead its entry is dead too (swept at the next lend), and an
            // entry or a caller's bytes at its address belong to another buffer from the pool.
            let fixed_alive = f.fixed.as_ref().map(|w| w.strong_count() > 0);
            let same = first
                .is_some_and(|i| bufs[i].as_ptr() as usize == f.ptr && bufs[i].len() >= f.len)
                && fixed_alive != Some(false);
            if let (Ok(n), Some(shared)) = (&res, self.shared.get()) {
                if fixed_alive == Some(true) {
                    shared.lent.sent_fixed(f.ptr, *n);
                } else if fixed_alive == Some(false) {
                    // Nothing to count: a newer entry at this address must not be charged.
                } else if f.to_end && *n == f.len {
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

        // 2. The first slice that lies in a lent buffer and is long enough. Shorter slices of a
        //    registered one go through `writev` from the lent memory, and count as sent.
        let mut hit = None;
        let mut short = false;
        for (i, b) in bufs.iter().enumerate().skip(first) {
            match shared.lent.find(b.as_ptr() as usize, b.len()) {
                Found::None => {}
                Found::Short => short = true,
                found => {
                    hit = Some((i, found));
                    break;
                }
            }
        }
        let Some((i, found)) = hit else {
            return plain_counted(&shared.lent, short, cx, bufs, plain);
        };
        if i > first {
            // The bytes before it (e.g. a frame header) go out first, through `writev`. What
            // `find` returned is dropped; the next call finds it again.
            drop(found);
            return plain_counted(&shared.lent, short, cx, &bufs[..i], plain);
        }

        // 3. Submit it and record it as in flight before the first poll. Longer slices than
        //    `MAX_ZC_LEN` are sent in parts of at most that (a short count each).
        let (ptr, mut len) = (bufs[i].as_ptr() as usize, bufs[i].len());
        let truncated = len > MAX_ZC_LEN;
        if truncated {
            len = MAX_ZC_LEN;
        }
        let (started, to_end, fixed) = match found {
            Found::Owned { bytes, to_end } => {
                let bytes = if truncated {
                    bytes.slice(..MAX_ZC_LEN)
                } else {
                    bytes
                };
                (Some(shared.start(fd, bytes)), to_end && !truncated, None)
            }
            // A registered buffer goes out with its `buf_index` from a view of exactly this
            // range (on the thread that read it), else as an owned `Bytes` of it; either op holds
            // the buffer until the notification (the registry holds none).
            Found::Fixed { source } => {
                let weak = Arc::downgrade(&source.0);
                let started = match source.0.range_here(ptr, len) {
                    Some(view) => Some(shared.start_fixed(fd, view)),
                    None => source
                        .0
                        .owned(ptr, len)
                        .map(|bytes| shared.start(fd, bytes)),
                };
                (started, false, Some(weak))
            }
            Found::None | Found::Short => unreachable!("only hits are kept"),
        };
        let fut = match started {
            Some(Ok(f)) => f,
            // No ring here (or no dup fd): plain path, nothing was submitted.
            _ => return plain_counted(&shared.lent, fixed.is_some(), cx, bufs, plain),
        };
        self.inflight = Some(InFlight {
            ptr,
            len,
            to_end,
            fixed,
            state: InFlightState::Running(fut),
        });
        self.poll_write_vectored(fd, cx, bufs, plain)
    }
}

/// `plain` of `bufs`; if `count` (a lookup met a registered lent buffer), what it wrote of
/// registered lent buffers is counted as sent ([`Lent::sent_plain`]).
fn plain_counted(
    lent: &Lent,
    count: bool,
    cx: &mut Context<'_>,
    bufs: &[IoSlice<'_>],
    plain: impl FnOnce(&mut Context<'_>, &[IoSlice<'_>]) -> Poll<io::Result<usize>>,
) -> Poll<io::Result<usize>> {
    let res = plain(cx, bufs);
    if let (true, Poll::Ready(Ok(n))) = (count, &res) {
        lent.sent_plain(bufs, *n);
    }
    res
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
    use super::lent::test_buf::{TestBuf, TestPool, TEST_POOL_CAPACITY};
    use super::lent::Source;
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
                to_end: true,
            }
        );
        // inside, not to the end
        match l.find(p + 100, ZC_MIN_LEN) {
            Found::Owned { bytes, to_end, .. } => {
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

    // Registered buffers: `TestBuf` stands for one (no ring), its `Arc` for the writer's clones
    // of the bytes, and `TestPool::in_use` for the pool's count of buffers held.

    /// A found registered range: the buffer it holds while it lives.
    fn fixed_hit(l: &Lent, ptr: usize, len: usize) -> Source {
        match l.find(ptr, len) {
            Found::Fixed { source } => source,
            other => panic!("[{ptr:#x}, +{len}) not found: {other:?}"),
        }
    }

    #[test]
    fn fixed_threshold_and_source() {
        let pool = TestPool::new();
        let l = Lent::new();
        let b = pool.buf(64 * 1024, 9);
        TestBuf::lend_to(&b, &l);
        let p = b.ptr();
        // From 256 B on (a plain lend needs 16 KiB), with its buffer.
        let s = fixed_hit(&l, p + 1000, FIXED_ZC_MIN_LEN);
        let as_dyn: Arc<dyn FixedSource> = b.clone();
        assert_eq!(s, Source(as_dyn));
        // The owned fallback (another thread than the buffer's home) is exactly the range.
        let owned = s.0.clone().owned(p + 1000, FIXED_ZC_MIN_LEN).unwrap();
        assert_eq!(owned.as_ptr() as usize, p + 1000);
        assert_eq!(owned.len(), FIXED_ZC_MIN_LEN);
        assert!(s.0.clone().owned(p + 1000, 64 * 1024).is_none());
        drop((s, owned));
        // Shorter, not at the end: `Short` (it goes through `writev`), still lent.
        assert_eq!(l.find(p + 1000, FIXED_ZC_MIN_LEN - 1), Found::Short);
        assert_eq!(l.len(), 1);
        // A short tail reaching the end drops the entry, as for a plain lend.
        assert_eq!(l.find(p + b.len() - 10, 10), Found::None);
        assert_eq!(l.len(), 0);
        assert_eq!(pool.in_use(), 1);
        drop(b);
        assert_eq!(pool.in_use(), 0);
    }

    #[test]
    fn fixed_slices_out_of_order() {
        let pool = TestPool::new();
        let l = Lent::new();
        let b = pool.buf(48 * 1024, 3);
        TestBuf::lend_to(&b, &l);
        let p = b.ptr();
        let third = b.len() / 3;
        // The last slice first: the entry stays (a plain lend would leave at its end).
        for (k, i) in [2, 0, 1].into_iter().enumerate() {
            let (ptr, len) = (p + i * third, third);
            drop(fixed_hit(&l, ptr, len));
            // Sent in two parts (a short count, then the rest).
            l.sent_fixed(ptr, 100);
            l.sent_fixed(ptr + 100, len - 100);
            assert_eq!(l.len(), usize::from(k < 2), "after slice {i}");
        }
        assert!(!l.any());
        // The registry held no clone: the writer's is the last.
        assert_eq!(Arc::strong_count(&b), 1);
    }

    #[test]
    fn fixed_partial_overlap_is_not_found() {
        let pool = TestPool::new();
        let l = Lent::new();
        let b = pool.buf(32 * 1024, 4);
        TestBuf::lend_to(&b, &l);
        let p = b.ptr();
        // Starts before, or ends after, the lent bytes: not inside, never sent from them.
        assert_eq!(l.find(p - 1, 1024), Found::None);
        assert_eq!(l.find(p + b.len() - 1024, 1025), Found::None);
        assert_eq!(l.find(p - 10, b.len() + 20), Found::None);
        // And nothing is counted for it.
        l.sent_fixed(p - 1, 1024);
        assert_eq!(l.len(), 1);
        assert!(!l.unlend(p, b.len() - 1));
        assert!(l.unlend(p, b.len()));
        assert!(!l.any());
    }

    #[test]
    fn fixed_unlend_and_lender() {
        let shared = Arc::new(Shared {
            lent: Lent::new(),
            engine: OnceLock::new(),
        });
        let lender = ZcLender(Arc::downgrade(&shared));
        // A plain `FixedBytes` is lent like a plain `Bytes`: 16 KiB at least.
        let small = FixedBytes::from(big(FIXED_ZC_MIN_LEN, 1));
        assert!(!lender.lend_fixed(&small));
        let plain = FixedBytes::from(big(ZC_MIN_LEN, 1));
        assert!(lender.lend_fixed(&plain));
        assert!(lender.unlend(plain.bytes()));
        assert!(plain.bytes().is_unique());
        // A registered one from 256 B, withdrawn by `unlend` while unused.
        let pool = TestPool::new();
        let b = pool.buf(FIXED_ZC_MIN_LEN, 2);
        TestBuf::lend_to(&b, &shared.lent);
        let same = b.clone().owned(b.ptr(), b.len()).unwrap();
        assert!(lender.unlend(&same));
        assert!(!lender.unlend(&same));
        assert!(!shared.lent.any());
    }

    /// #1497, scenario 1: an HTTP/2 stream is reset after part of a lent chunk was written
    /// (h2's `clear_queue` drops the rest). The buffer is back in the pool once the send of the
    /// written part released it, although the entry never counted all its bytes; the stale entry
    /// matches nothing and is swept at the next lookup.
    #[test]
    fn fixed_reset_mid_chunk_returns_the_buffer() {
        let pool = TestPool::new();
        let l = Lent::new();
        let chunk = pool.buf(64 * 1024, 5);
        TestBuf::lend_to(&chunk, &l);
        let p = chunk.ptr();
        // Frame 1 goes out zero-copy: the send holds the buffer until its notification.
        let send = fixed_hit(&l, p, 16 * 1024);
        l.sent_fixed(p, 16 * 1024);
        // RST_STREAM: the writer drops the chunk.
        drop(chunk);
        assert_eq!(pool.in_use(), 1, "released while a send holds it");
        assert_eq!(l.len(), 1);
        // The notification.
        drop(send);
        assert_eq!(
            pool.in_use(),
            0,
            "the reset chunk kept its buffer out of the pool"
        );
        // The registry lists it until a lookup or lend sweeps it; it matches nothing.
        assert!(l.any());
        assert_eq!(l.find(p + 16 * 1024, 16 * 1024), Found::None);
        assert_eq!(l.len(), 0);
        assert!(!l.any());
    }

    /// #1497, scenario 2: the default 65,535-byte window against a 65,536-byte chunk: all but the
    /// last byte go out zero-copy, the 1-byte tail is copied by the writer (h2-zc copies DATA
    /// frames under 256 B) and never passes the stream; the writer then drops the chunk. The
    /// buffer is back in the pool at once. Lending 32 such chunks in a row (a full default pool)
    /// on 4 streams leaves none held.
    #[test]
    fn fixed_copied_tail_returns_the_buffer() {
        let pool = TestPool::new();
        let streams: Vec<Lent> = (0..4).map(|_| Lent::new()).collect();
        for round in 0..8 {
            for l in &streams {
                let chunk = pool.buf(65_536, round);
                TestBuf::lend_to(&chunk, l);
                let p = chunk.ptr();
                for off in (0..65_535).step_by(16_384) {
                    let len = (65_535 - off).min(16_384);
                    drop(fixed_hit(l, p + off, len));
                    l.sent_fixed(p + off, len);
                }
                drop(chunk);
                assert_eq!(pool.in_use(), 0, "round {round}: the chunk kept its buffer");
            }
        }
        // Each registry still lists its last chunk (an idle connection), holding nothing.
        assert!(streams.iter().all(|l| l.len() == 1));
    }

    /// Item 1 of #1497: a run shorter than `FIXED_ZC_MIN_LEN` that `writev` sends from the lent
    /// memory itself counts against the entry, so a chunk whose last bytes go out that way
    /// leaves the registry (the next write of it goes plain), in either order; only the bytes
    /// `writev` reports written count.
    #[test]
    fn fixed_short_runs_by_writev_count() {
        for tail_first in [false, true] {
            let pool = TestPool::new();
            let l = Lent::new();
            let chunk = pool.buf(4096, 6);
            TestBuf::lend_to(&chunk, &l);
            let p = chunk.ptr();
            let mem = chunk.mem();
            let short = |off: usize, len: usize, wrote: usize| {
                assert_eq!(l.find(p + off, len), Found::Short);
                // A header iovec outside the chunk, then the short run.
                let header = [0u8; 9];
                l.sent_plain(
                    &[IoSlice::new(&header), IoSlice::new(&mem[off..off + len])],
                    header.len() + wrote,
                );
            };
            if tail_first {
                // [4000, 4095) short, then the head zero-copy, then the last byte.
                short(4000, 95, 95);
                l.sent_fixed(p, 4000);
                assert_eq!(l.len(), 1);
            } else {
                l.sent_fixed(p, 4000);
                // `writev` wrote only 50 of the 95.
                short(4000, 95, 50);
                assert_eq!(l.len(), 1);
                short(4050, 45, 45);
                assert_eq!(l.len(), 1);
            }
            // The last byte reaches the end: as before, the entry leaves.
            assert_eq!(l.find(p + 4095, 1), Found::None);
            assert_eq!(l.len(), 0, "tail_first {tail_first}");
            // A short head run (not reaching the end) completes it: counted alone.
            TestBuf::lend_to(&chunk, &l);
            l.sent_fixed(p + 96, 4000);
            short(0, 96, 96);
            assert_eq!(
                l.len(),
                0,
                "a fully sent chunk is still lent (tail_first {tail_first})"
            );
            drop(chunk);
            assert_eq!(pool.in_use(), 0);
        }
    }

    /// A buffer that went back to the pool and was read again into the same memory: the stale
    /// entry never matches the new bytes; a new lend of them does.
    #[test]
    fn fixed_stale_entry_never_matches_reused_memory() {
        let pool = TestPool::new();
        let l = Lent::new();
        let old = pool.buf(8192, 7);
        let p = old.ptr();
        TestBuf::lend_to(&old, &l);
        // Simulate reuse: a dead handle with the same range as a live, unlent buffer.
        let new = pool.buf(8192, 8);
        let dead: Weak<dyn FixedSource> = {
            let gone = pool.buf(8192, 9);
            TestBuf::weak(&gone)
        };
        l.lend_fixed(new.ptr(), new.len(), dead, TEST_POOL_CAPACITY);
        assert_eq!(l.find(new.ptr(), 1024), Found::None, "a dead entry matched");
        let as_dyn: Arc<dyn FixedSource> = new.clone();
        TestBuf::lend_to(&new, &l);
        assert_eq!(fixed_hit(&l, new.ptr(), 1024), Source(as_dyn));
        // Lends sweep dead entries too.
        drop(old);
        l.lend(big(ZC_MIN_LEN, 1));
        assert_eq!(l.len(), 2);
        assert_eq!(l.find(p, 1024), Found::None);
    }

    /// STIER-ZC-FIXED-BOUND: more than `MAX_LENT` live registered lends (hyper's h2 body pipe
    /// lends the next chunk of every stream before it waits for capacity) all stay findable; plain
    /// lends next to them keep their own bound of `MAX_LENT`, and evict only plain ones.
    #[test]
    fn fixed_lends_bounded_by_the_pool_not_max_lent() {
        let pool = TestPool::new();
        let l = Lent::new();
        let n = 3 * MAX_LENT / 2;
        let chunks: Vec<_> = (0..n).map(|i| pool.buf(1024, i as u8)).collect();
        let plain: Vec<Bytes> = (0..MAX_LENT + 2)
            .map(|i| big(ZC_MIN_LEN, i as u8))
            .collect();
        for (i, c) in chunks.iter().enumerate() {
            TestBuf::lend_to(c, &l);
            if let Some(b) = plain.get(i) {
                l.lend(b.clone());
            }
        }
        assert_eq!(l.len(), n + MAX_LENT);
        for (i, c) in chunks.iter().enumerate() {
            let as_dyn: Arc<dyn FixedSource> = c.clone();
            assert_eq!(
                fixed_hit(&l, c.ptr(), c.len()),
                Source(as_dyn),
                "live chunk {i} of {n} was evicted"
            );
        }
        // The two oldest plain ones were evicted, for plain lends only.
        for b in &plain[..2] {
            assert_eq!(l.find(b.as_ptr() as usize, b.len()), Found::None);
        }
        for b in &plain[2..] {
            assert!(matches!(
                l.find(b.as_ptr() as usize, b.len()),
                Found::Owned { to_end: true, .. }
            ));
        }
        drop(chunks);
        assert_eq!(pool.in_use(), 0);
    }

    /// The registered bound is the pool's capacity (at least `MAX_LENT`): one lend past it evicts
    /// the oldest registered entry, never a plain one; dead entries are swept first and do not
    /// count.
    #[test]
    fn fixed_bound_is_the_pool_capacity() {
        for cap in [MAX_LENT / 2, TEST_POOL_CAPACITY] {
            let bound = cap.max(MAX_LENT);
            let pool = TestPool::new();
            let l = Lent::new();
            let p = big(ZC_MIN_LEN, 1);
            l.lend(p.clone());
            let lend = |c: &Arc<TestBuf>| l.lend_fixed(c.ptr(), c.len(), TestBuf::weak(c), cap);
            // A full registry of dead entries (their chunks were dropped) holds no slot.
            for i in 0..bound {
                lend(&pool.buf(512, i as u8));
            }
            assert_eq!(pool.in_use(), 0);
            let chunks: Vec<_> = (0..bound + 2).map(|i| pool.buf(512, i as u8)).collect();
            for c in &chunks {
                lend(c);
            }
            assert_eq!(l.len(), bound + 1, "cap {cap}");
            for c in &chunks[..2] {
                assert_eq!(l.find(c.ptr(), c.len()), Found::None, "cap {cap}");
            }
            for c in &chunks[2..] {
                drop(fixed_hit(&l, c.ptr(), c.len()));
            }
            assert!(matches!(
                l.find(p.as_ptr() as usize, p.len()),
                Found::Owned { to_end: true, .. }
            ));
        }
    }

    /// Dead registered entries are swept before the bound is checked: with the registry full,
    /// half of its chunks dropped (a reset stream) and as many new ones lent, no live lend is
    /// evicted (counting the dead ones would evict the oldest live half).
    #[test]
    fn fixed_dead_entries_do_not_count_against_the_bound() {
        let pool = TestPool::new();
        let l = Lent::new();
        let mut old: Vec<_> = (0..TEST_POOL_CAPACITY)
            .map(|i| pool.buf(512, i as u8))
            .collect();
        for c in &old {
            TestBuf::lend_to(c, &l);
        }
        assert_eq!(l.len(), TEST_POOL_CAPACITY);
        // The newest half dies; the oldest half is still being written.
        old.truncate(TEST_POOL_CAPACITY / 2);
        let new: Vec<_> = (0..TEST_POOL_CAPACITY / 2)
            .map(|i| pool.buf(512, i as u8))
            .collect();
        for c in &new {
            TestBuf::lend_to(c, &l);
        }
        assert_eq!(l.len(), TEST_POOL_CAPACITY);
        for (i, c) in old.iter().chain(&new).enumerate() {
            assert!(
                matches!(l.find(c.ptr(), c.len()), Found::Fixed { .. }),
                "live lend {i} was evicted"
            );
        }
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
