#[cfg(not(feature = "sync"))]
use std::marker::PhantomData;
use std::{
    io,
    mem::MaybeUninit,
    ops::Deref,
    os::unix::io::{AsRawFd, FromRawFd, RawFd},
    sync::{atomic::Ordering::Relaxed, OnceLock},
    task::{Context, Poll, Waker},
};

// loom's types under `--cfg loom`, for the model tests in `shared_fd::loom_tests`.
#[cfg(loom)]
use loom::sync::{
    atomic::{AtomicBool, AtomicU32},
    Arc, Mutex,
};
#[cfg(not(loom))]
use std::sync::{
    atomic::{AtomicBool, AtomicU32},
    Arc, Mutex,
};

use super::{
    fixed_files::{FileTable, FixedSlot},
    op::{close::Close, Op},
    readiness::{Direction, FdSource, Readiness, ScheduledIo},
    ring,
};
use crate::io::{Interest, Ready};

/// How an SQE names a file: by fd, or by slot of the ring's fixed file table
/// (`IOSQE_FIXED_FILE`, see `driver/fixed_files.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FdRef {
    Raw(RawFd),
    Fixed(u32),
}

/// Build an SQE for the file of a [`SharedFd`]: binds `$t` to `types::Fd` or `types::Fixed`
/// (the `io_uring` crate then sets `IOSQE_FIXED_FILE`) and evaluates `$body` with it. Without a
/// fixed slot this is exactly the old `types::Fd(fd.raw_fd())`.
///
/// ```ignore
/// sqe_fd!(self.fd, |fd| opcode::Read::new(fd, ptr, len).build())
/// ```
macro_rules! sqe_fd {
    ($shared:expr, |$t:ident| $body:expr) => {
        match $crate::driver::shared_fd::SharedFd::fd_ref(&$shared) {
            $crate::driver::shared_fd::FdRef::Raw(raw) => {
                let $t = ::io_uring::types::Fd(raw);
                $body
            }
            $crate::driver::shared_fd::FdRef::Fixed(slot) => {
                let $t = ::io_uring::types::Fixed(slot);
                $body
            }
        }
    };
}
pub(crate) use sqe_fd;

/// The shared state of an open file: one per file, shared by every handle (`TcpStream`, its
/// halves, the data of each op in flight on it).
///
/// `Send + Sync` with the `sync` feature: a file may move to another runtime thread, and two
/// threads may use it at once. What it keeps on a ring stays on that ring (the readiness polls,
/// a fixed slot): it is held detached (ring id + plain data) and released on its ring, from
/// whichever thread drops the last handle (see `driver::ring`). Without `sync` there is no way
/// to reach another thread's ring, so the handles stay `!Send`.
#[derive(Clone, Debug)]
pub(crate) struct SharedFd {
    inner: Arc<Inner>,
    #[cfg(not(feature = "sync"))]
    _local: PhantomData<*const ()>,
}

// `repr(C)`: the fd, the two counters and the flag sit together at the start, right behind the
// `Arc` counts that every op clone and drop already writes. Counting an op touches no other
// cache line.
#[repr(C)]
struct Inner {
    // Open file descriptor, `-1` for a direct-only file (it lives only in the fixed table).
    fd: RawFd,

    // Ring ops in flight that send on / receive from this socket: the number of live
    // [`InFlight`] guards. Not zero: a direct `send(2)` / `recv(2)` could overtake them.
    tx_in_flight: AtomicU32,
    rx_in_flight: AtomicU32,

    // The per-stream switch of `set_eager_send`: `AsyncWriteRent::write` tries a direct send
    // first. Here (and not in the stream) so that split halves see it.
    eager_send: AtomicBool,

    // The fd was closed or handed out (`close`, `try_unwrap`): the drop has nothing to close.
    // Only touched with exclusive access.
    released: bool,

    // The fixed table slot, if registered. Set once; ops built after that use it (on the slot's
    // ring; ops on other rings name the fd).
    fixed: OnceLock<FixedSlot>,

    // `close()` calls that gave up their handle while others were alive: told by the drop of
    // the last one, once the close is pushed.
    close_waiters: Mutex<Vec<Arc<CloseSignal>>>,

    // Cached readiness and the multishot polls behind `poll_read_ready` / `poll_write_ready`.
    // Shut down (polls released) before the fd is closed or handed out.
    io: ScheduledIo,
}

impl std::fmt::Debug for Inner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inner")
            .field("fd", &self.fd)
            .field("fixed", &self.fixed.get().map(|f| f.slot))
            .finish()
    }
}

/// Wakes a `close()` that waits for the last handle of its file to go.
#[derive(Default)]
struct CloseSignal(Mutex<(bool, Option<Waker>)>);

impl CloseSignal {
    fn notify(&self) {
        let waker = {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.0 = true;
            state.1.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn poll_wait(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.0 {
            return Poll::Ready(());
        }
        match &mut state.1 {
            Some(w) if w.will_wake(cx.waker()) => {}
            w => *w = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}

impl AsRawFd for SharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.raw_fd()
    }
}

/// The error of raw-fd APIs on a direct-only file.
pub(crate) fn direct_only_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::Unsupported,
        "direct-only file (io_uring fixed file table): it has no file descriptor",
    )
}

impl SharedFd {
    pub(crate) fn new(fd: RawFd) -> io::Result<SharedFd> {
        Ok(Self::new_without_register(fd))
    }

    pub(crate) fn new_without_register(fd: RawFd) -> SharedFd {
        Self::with_parts(fd, OnceLock::new())
    }

    /// A direct-only file: it exists only in the fixed table slot, there is no fd.
    pub(crate) fn new_direct(fixed: FixedSlot) -> SharedFd {
        Self::with_parts(-1, OnceLock::from(fixed))
    }

    fn with_parts(fd: RawFd, fixed: OnceLock<FixedSlot>) -> SharedFd {
        SharedFd {
            inner: Arc::new(Inner {
                fd,
                tx_in_flight: AtomicU32::new(0),
                rx_in_flight: AtomicU32::new(0),
                eager_send: AtomicBool::new(false),
                released: false,
                fixed,
                close_waiters: Mutex::new(Vec::new()),
                io: ScheduledIo::new(),
            }),
            #[cfg(not(feature = "sync"))]
            _local: PhantomData,
        }
    }

    /// Returns the RawFd (`-1` for a direct-only file).
    pub(crate) fn raw_fd(&self) -> RawFd {
        self.inner.fd
    }

    /// How SQEs name this file. See [`sqe_fd!`].
    #[inline]
    ///
    /// A fixed slot is only valid on its own ring: on any other ring (the file moved to another
    /// runtime thread) ops name the fd, and a direct-only file has none there (`-1`: the op
    /// fails with `EBADF`).
    pub(crate) fn fd_ref(&self) -> FdRef {
        match self.inner.fixed.get() {
            None => FdRef::Raw(self.inner.fd),
            Some(f) if f.ring == ring::current_ring() => FdRef::Fixed(f.slot),
            Some(_) => FdRef::Raw(self.inner.fd),
        }
    }

    /// The fixed table slot, if any and if its table may be used here: its ring is the current
    /// one, or, outside of a runtime, a ring of this thread (see [`ring::usable_here`]).
    pub(crate) fn fixed_slot(&self) -> Option<u32> {
        self.inner
            .fixed
            .get()
            .filter(|f| ring::usable_here(f.ring))
            .map(|f| f.slot)
    }

    /// Whether the file has no fd (it lives only in the fixed table).
    pub(crate) fn is_direct(&self) -> bool {
        self.inner.fd < 0 && self.inner.fixed.get().is_some()
    }

    /// Whether a direct `send(2)` may go out now: the socket has an fd (not direct-only) and no
    /// ring send is in flight on it (see [`InFlight`]).
    #[inline]
    pub(crate) fn can_send_now(&self) -> bool {
        self.inner.tx_in_flight.load(Relaxed) == 0 && self.inner.fd >= 0
    }

    /// The receive twin of [`can_send_now`](Self::can_send_now).
    #[inline]
    pub(crate) fn can_recv_now(&self) -> bool {
        self.inner.rx_in_flight.load(Relaxed) == 0 && self.inner.fd >= 0
    }

    /// One `send(2)` with `MSG_DONTWAIT | MSG_NOSIGNAL | flags`, without the checks of
    /// [`try_send`](Self::try_send): the caller made sure of [`can_send_now`]. `EINTR` is
    /// retried; a full socket buffer gives `WouldBlock`.
    ///
    /// [`can_send_now`]: Self::can_send_now
    #[inline]
    pub(crate) fn send_now(&self, buf: &[u8], flags: libc::c_int) -> io::Result<usize> {
        #[allow(deprecated)]
        let flags = flags | libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
        loop {
            // SAFETY: `buf` is valid for `buf.len()` bytes; the kernel only reads it.
            let n = unsafe { libc::send(self.inner.fd, buf.as_ptr().cast(), buf.len(), flags) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    /// `TcpStream::try_send` / `UnixStream::try_send`: one non-blocking `send(2)` on the calling
    /// thread. `WouldBlock` when the socket buffer is full, when a ring send is in flight
    /// (ordering) or when the socket has no fd.
    #[inline]
    pub(crate) fn try_send(&self, buf: &[u8]) -> io::Result<usize> {
        if !self.can_send_now() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let seen = self.inner.io.ready_now(Interest::WRITABLE);
        let res = self.send_now(buf, 0);
        self.clear_on_would_block(res, seen)
    }

    /// One non-blocking `sendmsg(2)` of the `iov_len` iovecs at `iov` (`MSG_DONTWAIT |
    /// MSG_NOSIGNAL`), without the checks of [`try_send_vectored`](Self::try_send_vectored).
    ///
    /// # Safety
    /// `iov` must point to `iov_len` valid iovecs whose memory is readable.
    pub(crate) unsafe fn send_vectored_now(
        &self,
        iov: *const libc::iovec,
        iov_len: usize,
    ) -> io::Result<usize> {
        // The kernel rejects more (`EMSGSIZE`); sending fewer is a short send.
        const IOV_MAX: usize = 1024;
        #[allow(deprecated)]
        const FLAGS: libc::c_int = libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL;
        // SAFETY: an all-zero msghdr is valid (no name, no control).
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = iov as *mut libc::iovec;
        msg.msg_iovlen = iov_len.min(IOV_MAX) as _;
        loop {
            // SAFETY: `msg` points to the caller's iovecs; the kernel only reads them.
            let n = unsafe { libc::sendmsg(self.inner.fd, &msg, FLAGS) };
            if n >= 0 {
                return Ok(n as usize);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    /// `try_send` for several buffers (`sendmsg`). Same `WouldBlock` rules.
    #[inline]
    pub(crate) fn try_send_vectored(&self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        if !self.can_send_now() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let seen = self.inner.io.ready_now(Interest::WRITABLE);
        // SAFETY: `IoSlice` is ABI-compatible with `iovec` on Unix, and borrows its memory.
        let res = unsafe { self.send_vectored_now(bufs.as_ptr().cast(), bufs.len()) };
        self.clear_on_would_block(res, seen)
    }

    /// After a direct syscall: on `WouldBlock` clear the readiness seen before it (tokio's
    /// `try_io`), so a readiness wait after a `try_*` really waits. The call is made even when
    /// nothing was cached (the eager send/receive paths never poll readiness).
    #[inline]
    fn clear_on_would_block<R>(&self, res: io::Result<R>, seen: Ready) -> io::Result<R> {
        if let Err(e) = &res {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.inner.io.clear(seen);
            }
        }
        res
    }

    /// `TcpStream::try_recv` / `UnixStream::try_recv`: one non-blocking `recv(2)` on the calling
    /// thread. `WouldBlock` when no data is queued, when a ring receive is in flight (the two
    /// would race for the same bytes) or when the socket has no fd.
    #[inline]
    pub(crate) fn try_recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: an initialized slice is a valid `MaybeUninit` slice, and `recv` only writes
        // initialized bytes into it.
        self.try_recv_uninit(unsafe { &mut *(buf as *mut [u8] as *mut [MaybeUninit<u8>]) })
    }

    /// [`try_recv`](Self::try_recv) into memory that may be uninitialized (a `ReadBuf`'s
    /// unfilled part). `Ok(n)`: the first `n` bytes of `buf` are initialized now.
    #[inline]
    pub(crate) fn try_recv_uninit(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        if !self.can_recv_now() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let seen = self.inner.io.ready_now(Interest::READABLE);
        let res = self.recv_uninit_now(buf);
        self.clear_on_would_block(res, seen)
    }

    /// One non-blocking `recv(2)` into `buf`, without the checks.
    #[inline]
    fn recv_uninit_now(&self, buf: &mut [MaybeUninit<u8>]) -> io::Result<usize> {
        loop {
            // SAFETY: `buf` is valid for writes of `buf.len()` bytes; the kernel never reads
            // it, so uninitialized memory is fine.
            let n = unsafe {
                libc::recv(
                    self.inner.fd,
                    buf.as_mut_ptr().cast(),
                    buf.len(),
                    libc::MSG_DONTWAIT,
                )
            };
            if n >= 0 {
                return Ok(n as usize);
            }
            let e = io::Error::last_os_error();
            if e.kind() != io::ErrorKind::Interrupted {
                return Err(e);
            }
        }
    }

    /// Readiness of the read direction (`READABLE`, `READ_CLOSED`, `ERROR`); see
    /// `driver/readiness.rs`. Must be polled inside a runtime; on another runtime than before,
    /// the direction's poll moves to it. A `Ready` spends one unit of the coop budget; with the
    /// budget spent this wakes the task and returns `Pending` (as tokio's `poll_read_ready`).
    #[inline]
    pub(crate) fn poll_read_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.inner.io.poll_ready(self.fd_ref(), Direction::Read, cx)
    }

    /// Readiness of the write direction (`WRITABLE`, `WRITE_CLOSED`, `ERROR`); coop budget as
    /// [`poll_read_ready`](Self::poll_read_ready).
    #[inline]
    pub(crate) fn poll_write_ready(&self, cx: &mut Context<'_>) -> Poll<io::Result<Ready>> {
        self.inner
            .io
            .poll_ready(self.fd_ref(), Direction::Write, cx)
    }

    /// Clear readiness bits after a `WouldBlock` (closed bits are sticky; skipped if an event
    /// arrived after `ready` was observed).
    #[inline]
    pub(crate) fn clear_readiness(&self, ready: Ready) {
        self.inner.io.clear(ready);
    }

    /// Wait until a bit of `interest` is set (tokio's `ready`); every waiter is woken.
    #[inline]
    pub(crate) fn ready(&self, interest: Interest) -> Readiness<'_, SharedFd> {
        self.inner.io.readiness(self, interest)
    }

    /// tokio's `try_io`: `WouldBlock` without calling `f` if `interest` is not cached as
    /// ready; on `f`'s `WouldBlock`, clear what was seen and arm the direction's poll (see
    /// [`ScheduledIo::try_io`]).
    #[inline]
    pub(crate) fn try_io<R>(
        &self,
        interest: Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.inner.io.try_io(self, interest, f)
    }

    /// tokio's `async_io`: wait for `interest`, call `f`, retry on `WouldBlock`.
    #[inline]
    pub(crate) async fn async_io<R>(
        &self,
        interest: Interest,
        f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.inner.io.async_io(self, interest, f).await
    }

    /// The `set_eager_send` switch of the stream.
    #[inline]
    pub(crate) fn eager_send(&self) -> bool {
        self.inner.eager_send.load(Relaxed)
    }

    /// See [`eager_send`](Self::eager_send).
    #[inline]
    pub(crate) fn set_eager_send(&self, on: bool) {
        self.inner.eager_send.store(on, Relaxed);
    }

    /// Put the fd into a free slot of the current ring's fixed file table; ops built from now
    /// on use the slot (on this ring). The fd stays open. A no-op if the file already has a
    /// slot.
    pub(crate) fn register_fixed(&self) -> io::Result<()> {
        if self.inner.fixed.get().is_some() {
            return Ok(());
        }
        let table = FileTable::current_or_err()?;
        let slot = table.alloc()?;
        if let Err(e) = table.update_sync(slot, self.inner.fd) {
            table.release(slot);
            return Err(e);
        }
        if let Err(ours) = self.inner.fixed.set(FixedSlot::new(&table, slot)) {
            // Another thread registered the file meanwhile: give our slot back.
            table.clear_and_release(ours.slot);
        }
        Ok(())
    }

    /// Take the fd out without closing it (`into_raw_fd`), if this is the only handle.
    ///
    /// The readiness polls are released and a fixed slot leaves its table first (both on their
    /// ring; if a poll was armed, the slot through a ring close ordered after it, see the
    /// body). A direct-only file has no fd: `Err`. Never panics: the public `try_into_raw_fd`
    /// methods are this, and `into_raw_fd` panics on its `Err`.
    ///
    /// The fd handed out is never closed by the engine: `released` stops the close of
    /// `Inner`'s drop, no op data holds a handle (it would keep the count above 1), and what the
    /// readiness polls keep names the file by fd/slot only and is cancelled by `user_data`,
    /// never closed.
    ///
    /// An armed poll is gone from the kernel when this returns, where the poll's ring can be
    /// entered from here (issue #141). Until then its POLL_ADD, if still queued, would look the
    /// fd number up only when submitted (a reused number: the new file), and once submitted it
    /// holds its own reference to the file (the caller's `close` would not close the socket:
    /// no FIN). Where the poll's ring is:
    /// - the current ring (inside `block_on`): the queued POLL_ADD, its `AsyncCancel` and the
    ///   slot's close are submitted here (`ring::flush_current`), with GETEVENTS so that the
    ///   kernel also runs the task work that ends the cancelled poll (a submit alone does not
    ///   on a `DEFER_TASKRUN` ring, see `UringInner::flush_idle`). On return the poll has
    ///   dropped its file and its final CQE is in the CQ (reaped at the next tick);
    /// - another ring of this thread (the hand-over runs outside of its `block_on`): the same,
    ///   done by `ring::run_on` when the poll is released (`shutdown`);
    /// - another thread's ring: the release is posted there and the cancel is pushed and
    ///   submitted at that runtime's next round; nothing waits for it (that thread may be
    ///   blocked on this one). Until then the queued POLL_ADD names the fd number and an armed
    ///   poll keeps the socket open;
    /// - a ring that is gone: its unsubmitted SQEs never reach the kernel; the kernel ends
    ///   its armed polls when the ring's fd is closed (a stray reference to the ring can
    ///   delay that, see `DetachedMulti`).
    ///
    /// Not guaranteed on this thread's rings either when: the enter fails (e.g. `EBUSY`: the
    /// SQEs then wait for the next park); the cancel could not be pushed at all (SQ still full
    /// after flushing, counted in `cancels_lost`: the poll stays armed); the ring uses
    /// `SQPOLL` (the SQEs are handed to the SQ thread, which submits them on its own time).
    ///
    /// With `sync` the check and the take are one atomic step, `Arc::try_unwrap`: a
    /// compare-exchange of the count from 1 to 0, then an acquire fence, so every other
    /// handle's last use happens before we own `Inner`. The count cannot rise meanwhile: the
    /// caller owns `self`, and a new handle is only ever cloned from an existing one, so with
    /// a count of 1 there is none to clone from. The other handles (data of ops dropped in
    /// flight, possibly reaped on another thread) can only go away; until the last one has, this
    /// returns `Err(self)` unchanged.
    pub(crate) fn try_unwrap(self) -> Result<RawFd, Self> {
        if self.is_direct() {
            return Err(self);
        }
        let SharedFd { inner, .. } = self;
        match Arc::try_unwrap(inner) {
            Ok(mut inner) => {
                let armed = inner.io.shutdown();
                if let Some(fixed) = inner.fixed.take() {
                    // Every op whose data holds a handle is gone (we hold the only one), but a
                    // readiness poll names the slot without one (`FdRef::Fixed`). If one was
                    // still armed, its POLL_ADD may still sit unsubmitted in the SQ, so the slot
                    // is not cleared synchronously: an `IORING_OP_CLOSE` on it is pushed to its
                    // ring behind that POLL_ADD and the poll's `AsyncCancel` (`shutdown` above),
                    // and the slot goes back to the free list only on the close's CQE. The
                    // kernel takes the SQEs in order, so every SQE that names the slot has its
                    // file before the slot is emptied or reused. The close only drops the
                    // table's reference: the fd handed out stays open. (If the close cannot be
                    // pushed, `Close::fixed` clears the slot synchronously. That happens when
                    // the SQ stayed full after being submitted, so the POLL_ADD normally went in
                    // already; only if the submit itself failed can it still be queued, and then
                    // it finds the slot empty (`EBADF`) or reused until its `AsyncCancel`, right
                    // behind it, ends it.) With no poll armed nothing names the slot: it is
                    // cleared and given back at once (on its ring).
                    if armed {
                        drop(close_fixed(fixed));
                    } else {
                        fixed.release(true);
                    }
                }
                if armed {
                    // The poll's cancel (and the slot's close) take effect now, not at the next
                    // park: see the doc comment (issue #141).
                    ring::flush_current();
                }
                inner.released = true;
                Ok(inner.fd)
            }
            Err(inner) => Err(Self {
                inner,
                #[cfg(not(feature = "sync"))]
                _local: PhantomData,
            }),
        }
    }

    /// Close the file and wait until it is closed.
    ///
    /// With other handles alive (e.g. the data of an op that was dropped in flight), the fd
    /// cannot be closed yet: this gives up its own handle and waits until the last one is
    /// dropped, which pushes the close (it then returns once the close is pushed, not
    /// completed).
    pub(crate) async fn close(self) {
        let mut this = self;
        if let Some(inner) = Arc::get_mut(&mut this.inner) {
            inner.released = true;
            let op = inner.start_close();
            drop(this);
            if let Some(op) = op {
                // Nothing to do if the close failed.
                let _ = op.await;
            }
            return;
        }
        let signal = Arc::new(CloseSignal::default());
        this.inner
            .close_waiters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(signal.clone());
        drop(this);
        std::future::poll_fn(|cx| signal.poll_wait(cx)).await;
    }
}

/// The [`SharedFd`] in the data of a ring op that sends on (`TX = true`, [`TxFd`]) or receives
/// from (`TX = false`, [`RxFd`]) a socket. While it lives, the op counts as "in flight" in the
/// socket's `tx_in_flight` / `rx_in_flight`. `try_send`, `try_recv` and `send_eager` check that
/// counter before they bypass the ring: a direct syscall must not overtake bytes that a ring
/// op still has to move.
///
/// It is as large as a `SharedFd` (the counter is found through it), so no op data grows.
///
/// # The counter is never early
///
/// "Early" would be: the counter says zero while the kernel may still move bytes for a ring
/// op. That cannot happen, because the guard is part of the op data, and the op data outlives
/// the op in the kernel:
///
/// - **Raised** in [`InFlight::new`], when the op data is built, before its SQE is pushed. An
///   op that sits in the SQ, not yet seen by the kernel, counts already.
/// - **Lowered** in `Drop`, when the op data is dropped. Op data is dropped only after the
///   op's final CQE:
///   - the future completes: `Op::poll` takes the data out once `poll_op` returned the CQE's
///     result, and the `BufOp::complete` / `result()` that hands the buffer back drops the
///     rest of the data (this guard);
///   - the future is dropped in flight: `Ref::drop_op` moves the data into the op slot
///     (`Lifecycle::Ignored`, or `IgnoredMore` for a zero-copy send), where it is dropped
///     when the final CQE arrives;
///   - a zero-copy send that was dropped, or whose result an early-result future
///     (`SendZcFuture`) handed out, gives up its guard earlier, at its send result (the first
///     CQE, `OpAble::take_fd_guard`), and keeps only its buffer until the notification: the
///     bytes are in the socket's send queue by then, so this is not early either (a zero-copy
///     future awaited to its end keeps the guard until the notification);
///   - a linked chain (`ChainOp`) keeps its data until the last CQE of the chain, a multishot
///     op (`MultishotOp`) until the CQE without `F_MORE`;
///   - the submit fails (the SQ stayed full): the kernel never saw the op, and the
///     constructor's `map_err` drops the data at once.
/// - The guard is raised and lowered on the thread of the op's ring, and the counters live in
///   the `Arc` that the guard itself keeps alive. Another thread reads them with `Relaxed`
///   loads: an op another thread started before it told this one (a channel, a lock) is
///   seen; two threads using one socket at the same time get no order from the counters, as
///   two threads writing one socket never do.
///
/// The counter can be **late**: between the CQE being posted and the task that owns the future
/// being polled (for a dropped op: the driver's next tick) it still says "in flight". Then
/// `try_send` returns `WouldBlock` and `send_eager` uses the ring: slower, never out of order.
///
/// Not counted: SQEs the user builds (`uring::submit`, chains, the CQE hook). They carry no op
/// data of this crate.
pub(crate) struct InFlight<const TX: bool>(SharedFd);

/// Guard of an op that sends on a socket. See [`InFlight`].
pub(crate) type TxFd = InFlight<true>;
/// Guard of an op that receives from a socket. See [`InFlight`].
pub(crate) type RxFd = InFlight<false>;

impl<const TX: bool> InFlight<TX> {
    /// Count one more op in flight on `fd`, until the returned guard is dropped.
    #[inline]
    pub(crate) fn new(fd: SharedFd) -> Self {
        fd.begin_op::<TX>();
        Self(fd)
    }
}

impl<const TX: bool> Drop for InFlight<TX> {
    #[inline]
    fn drop(&mut self) {
        self.0.end_op::<TX>();
    }
}

impl SharedFd {
    #[inline]
    fn in_flight<const TX: bool>(&self) -> &AtomicU32 {
        if TX {
            &self.inner.tx_in_flight
        } else {
            &self.inner.rx_in_flight
        }
    }

    /// Count one more ring send (`TX`) or receive in flight. Use the [`InFlight`] guard; this
    /// is for op data that cannot hold one (it must call [`end_op`](Self::end_op) exactly
    /// once, from its own `Drop`).
    #[inline]
    pub(crate) fn begin_op<const TX: bool>(&self) {
        self.in_flight::<TX>().fetch_add(1, Relaxed);
    }

    /// See [`begin_op`](Self::begin_op).
    #[inline]
    pub(crate) fn end_op<const TX: bool>(&self) {
        self.in_flight::<TX>().fetch_sub(1, Relaxed);
    }
}

impl<const TX: bool> Deref for InFlight<TX> {
    type Target = SharedFd;

    #[inline]
    fn deref(&self) -> &SharedFd {
        &self.0
    }
}

impl Inner {
    /// Release what the file keeps on rings and push the close ops; returns the one to wait for
    /// (`None`: closed synchronously, or the close runs on another thread's ring).
    ///
    /// Only called once no op uses the file any more (sole owner, or drop).
    fn start_close(&mut self) -> Option<Op<Close>> {
        // The readiness polls first: their cancels go out ahead of the close, so the kernel drops
        // its file references and the close really releases the socket. On a ring of this
        // thread that is not being driven (dropped outside of `block_on`) the cancel is
        // submitted at once (`ring::run_on`). On another thread's ring it waits for that
        // runtime's next round (see `driver/readiness.rs`, "Lifetime"); the fd is closed here
        // anyway.
        self.io.shutdown();

        // A fixed slot: `Close` on the slot, pushed to the ring the slot belongs to. The slot is
        // freed when that close completes (the op data's drop).
        let fixed_op = self.fixed.take().and_then(close_fixed);
        if self.fd < 0 {
            return fixed_op;
        }
        // The fd itself (registered mode keeps it open next to the slot), on the current ring:
        // an fd is the process's, any ring may close it. Dropping the slot's op is fine:
        // closes are never cancelled and the driver keeps the data until the CQE.
        drop(fixed_op);
        match Op::close(self.fd) {
            Ok(op) => Some(op),
            Err(_) => {
                // No ring here (a plain thread): close it right away.
                let _ = unsafe { std::fs::File::from_raw_fd(self.fd) };
                None
            }
        }
    }
}

/// Close a fixed slot on its ring: here if the ring is alive on this thread (the op is
/// returned; on a ring that is not the current one it is submitted at once, see
/// [`ring::flush_idle`]), else posted to the ring's thread (`None`). Nothing to do if the ring
/// is gone.
fn close_fixed(fixed: FixedSlot) -> Option<Op<Close>> {
    if let Some(table) = FileTable::of_ring(fixed.ring) {
        let ring = fixed.ring;
        let op = Close::fixed(table, fixed);
        ring::flush_idle(ring);
        return op;
    }
    let FixedSlot { ring, slot } = fixed;
    ring::run_on(ring, move |_| {
        if let Some(table) = FileTable::of_ring(ring) {
            drop(Close::fixed(table, FixedSlot { ring, slot }));
        }
    });
    None
}

impl Drop for Inner {
    fn drop(&mut self) {
        if !self.released {
            drop(self.start_close());
        }
        for waiter in self
            .close_waiters
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
        {
            waiter.notify();
        }
    }
}

impl FdSource for SharedFd {
    #[inline]
    fn fd_ref(&self) -> FdRef {
        SharedFd::fd_ref(self)
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::os::fd::IntoRawFd;

    use super::*;

    fn devnull() -> SharedFd {
        // `SharedFd` closes its fd when dropped.
        let file = std::fs::File::open("/dev/null").unwrap();
        SharedFd::new_without_register(file.into_raw_fd())
    }

    #[test]
    fn guards_count_per_direction() {
        let fd = devnull();
        assert!(fd.can_send_now() && fd.can_recv_now());

        let tx1 = TxFd::new(fd.clone());
        let tx2 = TxFd::new(fd.clone());
        assert!(!fd.can_send_now() && fd.can_recv_now());
        drop(tx1);
        assert!(!fd.can_send_now(), "one send is still in flight");
        let rx = RxFd::new(fd.clone());
        assert!(!fd.can_send_now() && !fd.can_recv_now());
        drop(tx2);
        assert!(fd.can_send_now() && !fd.can_recv_now());
        // The guard is the op's handle of the file.
        assert_eq!(rx.raw_fd(), fd.raw_fd());
        drop(rx);
        assert!(fd.can_send_now() && fd.can_recv_now());
    }

    #[test]
    fn guard_is_a_shared_fd() {
        assert_eq!(std::mem::size_of::<TxFd>(), std::mem::size_of::<SharedFd>());
        // The counters and the switch are in the first 16 bytes of the shared state, next to
        // the `Arc` counts.
        let fd = devnull();
        let base = &*fd.inner as *const Inner as usize;
        for field in [
            &fd.inner.tx_in_flight as *const _ as usize,
            &fd.inner.rx_in_flight as *const _ as usize,
            &fd.inner.eager_send as *const _ as usize,
        ] {
            assert!(field - base < 16);
        }
    }

    #[test]
    fn clones_share_the_eager_switch() {
        let fd = devnull();
        let other = fd.clone();
        assert!(!other.eager_send());
        fd.set_eager_send(true);
        assert!(other.eager_send());
    }

    /// Handles and op guards on four threads at once; the last handle, dropped on a thread
    /// without a ring, closes the fd. Run under miri for the data-race check of the counters
    /// and the shared state (`cargo +nightly miri test --features sync --lib driver::shared_fd`).
    #[cfg(feature = "sync")]
    #[test]
    fn handles_and_guards_on_many_threads() {
        let fd = devnull();
        let rounds = if cfg!(miri) { 20 } else { 1_000 };
        let threads: Vec<_> = (0..4)
            .map(|i| {
                let fd = fd.clone();
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        let tx = (i % 2 == 0).then(|| TxFd::new(fd.clone()));
                        let rx = (i % 2 == 1).then(|| RxFd::new(fd.clone()));
                        fd.set_eager_send(i % 2 == 0);
                        let _ = (fd.can_send_now(), fd.can_recv_now(), fd.eager_send());
                        drop((tx, rx));
                    }
                    fd
                })
            })
            .collect();
        let back: Vec<SharedFd> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        assert!(
            fd.can_send_now() && fd.can_recv_now(),
            "every guard is gone"
        );
        drop(fd);
        // The last handle goes on another plain thread and closes the fd there (that it is
        // closed exactly once is checked with real sockets in `tests/send_handles.rs`; tests
        // here run in parallel and reuse fd numbers).
        std::thread::spawn(move || drop(back)).join().unwrap();
    }

    #[test]
    fn nothing_direct_without_an_fd() {
        // A direct-only file has fd -1; the checks only look at the fd.
        let fd = SharedFd::new_without_register(-1);
        assert!(!fd.can_send_now() && !fd.can_recv_now());
        assert_eq!(
            fd.try_send(b"x").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let mut buf = [0u8; 1];
        assert_eq!(
            fd.try_recv(&mut buf).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        // Nothing to close.
        std::mem::forget(fd);
    }
}

#[cfg(all(test, loom))]
mod loom_tests;
