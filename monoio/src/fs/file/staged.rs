//! Borrowed mode of [`File`](super::File): tokio-style cursor IO (`poll_read`, `poll_write`,
//! `start_seek`, ...) on caller memory, through a staging buffer the file owns.
//!
//! The kernel never sees the caller's memory. A read goes into the staging buffer and is copied
//! out; a write is copied in and submitted, and `poll_write` returns before it completes (like
//! tokio's `File`). That is the one staging copy per read or write that CURRENT-STATE §5 accepts
//! for borrowed mode.
//!
//! How an op runs: the ring op (the SQE is pushed at once) moves into a small task on the
//! current runtime. The task owns the staging buffer and the op, and posts `(Operation, buffer)`
//! into a [`Completion`], which wakes every waiter. The `File` only holds the `Completion`, so it
//! stays `Send` with an op in flight, and dropping it never frees a buffer the kernel still
//! writes to: the task (and, if the task is dropped, the op slot) keeps it.
//!
//! Invariants:
//! - at most one staged op per file (`State::Busy`); every call that uses or moves the cursor
//!   first waits for it, so the kernel file position changes in call order;
//! - logical position = kernel file position - unread staged bytes; every call other than a
//!   read first gives the unread bytes back with `lseek(SEEK_CUR, -n)`;
//! - a `Completion` is completed exactly once: by its task, by the task's drop guard, or, when
//!   the op's runtime is gone while the op was in flight, by a dead-ring probe the waiter sends
//!   (`Completion::poll_take`), so no waiter hangs;
//! - a runtime dropped with a staged op in flight: a write is marked to finish
//!   (`Op::finish_on_shutdown`), so the driver's drain lets it reach the file (up to its
//!   shutdown deadline) before it drops the task; a read is cancelled. Either way the task's
//!   drop guard then completes the `Completion` with the dead-runtime error, so a waiter sees
//!   an error even for a write that landed, and the rest of a short write is not retried.
//!   `poll_flush` before the runtime ends to learn the result. A rent `read`/`write` future
//!   dropped mid-flight keeps moving the cursor without the state knowing (as any dropped
//!   cursor op).
//! - locks are taken `File::inner` first, then the completion's slot; none is held across an
//!   await or while waking. A `Completion` completed while this thread holds a `File::inner`
//!   lock (the dead-ring probe of `poll_take` can complete it right there) puts off its wakes
//!   and dropped results until the lock is released (`InnerGuard`, `wake_or_defer`);
//! - an orphaned owned write (`Completion::orphan`) keeps no result: the buffer comes back from
//!   the op only after its last CQE and is dropped there, not kept until the file is next used.

use std::{
    cell::RefCell,
    cmp,
    future::poll_fn,
    io::{self, IoSlice, SeekFrom},
    mem::{self, MaybeUninit},
    ops::{Deref, DerefMut},
    panic::{self, AssertUnwindSafe},
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
    task::{Context, Poll, Waker},
};

use super::File;
use crate::{
    buf::{IoBuf, IoBufMut},
    driver::{
        op::Op,
        ring::{self, RingId, NO_RING},
        shared_fd::{direct_only_error, SharedFd},
    },
};

/// Largest staged read or write, as tokio's `DEFAULT_MAX_BUF_SIZE`.
pub(crate) const DEFAULT_MAX_BUF_SIZE: usize = 2 * 1024 * 1024;

/// The staging buffer: `buf[pos..]` are bytes read but not yet handed out (reads), or the bytes
/// being written (writes, while the op owns it).
#[derive(Default)]
pub(crate) struct StagingBuf {
    buf: Vec<u8>,
    pos: usize,
}

impl StagingBuf {
    fn len(&self) -> usize {
        self.buf.len() - self.pos
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn clear(&mut self) {
        self.buf.clear();
        self.pos = 0;
    }

    /// Copies unread bytes into `dst`; returns how many.
    fn copy_to(&mut self, dst: &mut [MaybeUninit<u8>]) -> usize {
        let n = cmp::min(self.len(), dst.len());
        // SAFETY: `self.buf[self.pos..self.pos + n]` is initialized (`pos + n <= buf.len()`) and
        // `dst` has room for `n` bytes. The two cannot overlap: `dst` is a `&mut` borrow the
        // caller holds and `self.buf` is this buffer's own allocation, borrowed through `&mut
        // self`. Writing initialized bytes into `MaybeUninit<u8>` is always valid.
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.buf.as_ptr().add(self.pos),
                dst.as_mut_ptr().cast::<u8>(),
                n,
            );
        }
        self.pos += n;
        if self.pos == self.buf.len() {
            self.clear();
        }
        n
    }

    /// Fills the (empty) buffer from `src`, at most `max` bytes; returns how many.
    fn copy_from(&mut self, src: &[u8], max: usize) -> usize {
        debug_assert!(self.is_empty());
        self.clear();
        let n = cmp::min(src.len(), max);
        self.buf.extend_from_slice(&src[..n]);
        n
    }

    /// Fills the (empty) buffer from `bufs` in order, at most `max` bytes; returns how many.
    fn copy_from_bufs(&mut self, bufs: &[IoSlice<'_>], max: usize) -> usize {
        debug_assert!(self.is_empty());
        self.clear();
        let mut rem = max;
        for b in bufs {
            if rem == 0 {
                break;
            }
            let n = cmp::min(b.len(), rem);
            self.buf.extend_from_slice(&b[..n]);
            rem -= n;
        }
        max - rem
    }

    /// The cursor correction that gives the unread bytes back (`-unread`).
    fn unread_offset(&self) -> i64 {
        -(self.len() as i64)
    }
}

/// The result of a staged op, or of an owned-mode op (`owned.rs`).
pub(crate) enum Operation {
    Read(io::Result<usize>),
    Write(io::Result<()>),
    Seek(io::Result<u64>),
    /// An op whose caller gets its result another way (`set_len`); the state only waits for it.
    Other,
    /// Owned-mode positional read: the result and the caller's buffer, back from the kernel.
    #[cfg(feature = "bytes")]
    ReadOwned(io::Result<usize>, bytes::BytesMut),
    /// Owned-mode positional write of the whole buffer.
    #[cfg(feature = "bytes")]
    WriteOwned(io::Result<()>, bytes::Bytes),
}

#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Read,
    Write,
    Other,
    #[cfg(feature = "bytes")]
    ReadOwned,
    #[cfg(feature = "bytes")]
    WriteOwned,
}

impl Kind {
    /// The result of an op that never finished: its task was dropped, or its runtime is gone.
    /// An owned op's buffer is lost with the op, so an empty one stands in for it.
    fn dropped(self) -> Operation {
        let err = || io::Error::other("file operation was dropped before it completed");
        match self {
            Kind::Read => Operation::Read(Err(err())),
            Kind::Write => Operation::Write(Err(err())),
            Kind::Other => Operation::Other,
            #[cfg(feature = "bytes")]
            Kind::ReadOwned => Operation::ReadOwned(Err(err()), bytes::BytesMut::new()),
            #[cfg(feature = "bytes")]
            Kind::WriteOwned => Operation::WriteOwned(Err(err()), bytes::Bytes::new()),
        }
    }
}

/// Where a staged op posts its result; `Send + Sync`, shared by the op's task and the file.
pub(crate) struct Completion {
    slot: Mutex<Slot>,
    /// The ring whose task runs the op (`NO_RING`: not a ring task).
    ring: RingId,
    kind: Kind,
}

#[derive(Default)]
struct Slot {
    done: Option<(Operation, StagingBuf)>,
    /// Set by the first `complete`; later ones are ignored.
    completed: bool,
    /// A dead-ring probe is on its way to `ring` (see `poll_take`).
    probing: bool,
    /// Nobody takes the result (an owned write whose future was dropped): `complete` drops it
    /// instead of keeping it in `done`.
    orphaned: bool,
    waiters: Vec<Waker>,
}

impl Completion {
    pub(crate) fn new(ring: RingId, kind: Kind) -> Arc<Self> {
        Arc::new(Completion {
            slot: Mutex::new(Slot::default()),
            ring,
            kind,
        })
    }

    fn done(op: Operation, buf: StagingBuf) -> Arc<Self> {
        let c = Self::new(NO_RING, Kind::Other);
        c.complete(op, buf);
        c
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the op posted its result (it may already have been taken).
    #[cfg(feature = "bytes")]
    pub(crate) fn is_completed(&self) -> bool {
        self.lock().completed
    }

    /// Marks the result as unwanted: the op's future was dropped (`owned.rs`). A result already
    /// posted is handed back, for the caller to drop outside any lock; one posted later is
    /// dropped by `complete`. Either way the buffer is released when the op ended (its last CQE
    /// arrived, or its task was dropped), never earlier: the op owns it until then.
    #[cfg(feature = "bytes")]
    pub(crate) fn orphan(&self) -> Option<(Operation, StagingBuf)> {
        let mut slot = self.lock();
        slot.orphaned = true;
        slot.done.take()
    }

    /// Posts the result and wakes every waiter; only the first call counts. An orphan's result
    /// is dropped instead of posted. Under a `File::inner` lock of this thread the wakes and the
    /// drop are put off until it is released (`wake_or_defer`).
    fn complete(&self, op: Operation, buf: StagingBuf) {
        let (waiters, unwanted) = {
            let mut slot = self.lock();
            if slot.completed {
                return;
            }
            slot.completed = true;
            let unwanted = if slot.orphaned {
                Some((op, buf))
            } else {
                slot.done = Some((op, buf));
                None
            };
            (mem::take(&mut slot.waiters), unwanted)
        };
        wake_or_defer(waiters, unwanted);
    }

    /// Takes the result, or registers `cx`'s waker (every distinct waker is woken).
    ///
    /// Polled away from the op's ring (the file moved threads, or another runtime on this
    /// thread), it also checks that the ring still exists. A runtime dropped with the op in
    /// flight drains its ring (E19) and drops the op's task, whose guard completes this; the
    /// probe is the fallback for a task that outlives the drain (kept alive by another
    /// reference): it completes this with the "dropped" error if the ring is gone (now, or by
    /// the time the probe arrives).
    pub(crate) fn poll_take(
        self: &Arc<Self>,
        cx: &mut Context<'_>,
    ) -> Poll<(Operation, StagingBuf)> {
        self.poll_with(cx, |slot| slot.done.take())
    }

    /// `Ready` once the op completed, without taking its result (an orphan keeps none). Same
    /// waker registration and dead-ring probe as [`poll_take`](Self::poll_take).
    fn poll_completed(self: &Arc<Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.poll_with(cx, |slot| slot.completed.then_some(()))
    }

    /// `Ready(r)` once `ready` returns `Some(r)` on the slot; the body of `poll_take`.
    fn poll_with<T>(
        self: &Arc<Self>,
        cx: &mut Context<'_>,
        mut ready: impl FnMut(&mut Slot) -> Option<T>,
    ) -> Poll<T> {
        let probe = {
            let mut slot = self.lock();
            if let Some(r) = ready(&mut slot) {
                return Poll::Ready(r);
            }
            if !slot.waiters.iter().any(|w| w.will_wake(cx.waker())) {
                slot.waiters.push(cx.waker().clone());
            }
            let probe = !slot.completed
                && !slot.probing
                && self.ring != NO_RING
                && self.ring != ring::current_ring();
            slot.probing |= probe;
            probe
        };
        if probe {
            let mut probe = DeadRingProbe(Some(Arc::downgrade(self)));
            ring::run_on(self.ring, move |live| {
                if live.is_some() {
                    // The ring exists and owns the op's task: disarm.
                    if let Some(c) = probe.0.take().and_then(|c| c.upgrade()) {
                        c.lock().probing = false;
                    }
                }
            });
            // The completion may already be there (the probe ran here and found the ring gone).
            if let Some(r) = ready(&mut self.lock()) {
                return Poll::Ready(r);
            }
        }
        Poll::Pending
    }
}

/// What `Completion::complete` put off while this thread holds `File::inner` locks.
#[derive(Default)]
struct Deferred {
    /// `InnerGuard`s alive on this thread.
    depth: usize,
    wakers: Vec<Waker>,
    unwanted: Vec<(Operation, StagingBuf)>,
}

thread_local! {
    static DEFERRED: RefCell<Deferred> = RefCell::new(Deferred::default());
}

/// Wakes `waiters` and drops `unwanted`, or, while this thread holds a `File::inner` lock, hands
/// them to the outermost [`InnerGuard`], which does so after the lock is released: a waker may
/// run arbitrary code (or drop the last reference to a task), which must not happen inside the
/// file's critical section.
fn wake_or_defer(waiters: Vec<Waker>, unwanted: Option<(Operation, StagingBuf)>) {
    let mut now = Some((waiters, unwanted));
    let _ = DEFERRED.try_with(|d| {
        let mut d = d.borrow_mut();
        if d.depth > 0 {
            let (waiters, unwanted) = now.take().unwrap();
            d.wakers.extend(waiters);
            d.unwanted.extend(unwanted);
        }
    });
    if let Some((waiters, unwanted)) = now {
        for w in waiters {
            w.wake();
        }
        drop(unwanted);
    }
}

/// The `File::inner` lock. While one is alive on a thread, completions put off their wakes and
/// dropped results (`wake_or_defer`); the outermost one runs them after unlocking.
pub(crate) struct InnerGuard<'a> {
    guard: Option<MutexGuard<'a, Inner>>,
    /// Counted in `DEFERRED.depth` (false only while the thread-local is being destroyed).
    counted: bool,
}

impl<'a> InnerGuard<'a> {
    fn new(guard: MutexGuard<'a, Inner>) -> Self {
        let counted = DEFERRED.try_with(|d| d.borrow_mut().depth += 1).is_ok();
        InnerGuard {
            guard: Some(guard),
            counted,
        }
    }
}

impl Deref for InnerGuard<'_> {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        self.guard.as_ref().unwrap()
    }
}

impl DerefMut for InnerGuard<'_> {
    fn deref_mut(&mut self) -> &mut Inner {
        self.guard.as_mut().unwrap()
    }
}

impl Drop for InnerGuard<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        if !self.counted {
            return;
        }
        let put_off = DEFERRED
            .try_with(|d| {
                let mut d = d.borrow_mut();
                d.depth -= 1;
                (d.depth == 0).then(|| (mem::take(&mut d.wakers), mem::take(&mut d.unwanted)))
            })
            .ok()
            .flatten();
        // The thread-local is not borrowed here: a waker may lock a file again.
        if let Some((wakers, unwanted)) = put_off {
            wake_all(wakers);
            drop(unwanted);
        }
    }
}

/// Wakes every one of `wakers` (the deferred wakes of the outermost [`InnerGuard`]); one waker
/// panicking must not cost the others their wake.
///
/// - Each wake runs under `catch_unwind`; the wakes after a panicking one still run, and the
///   first panic is resumed once all are done (the payloads of later panics are dropped).
/// - If the thread is already panicking (the guard is dropped during unwind), a panic out of a
///   waker would abort the process, so the wakers are **dropped, not woken**: their tasks get no
///   wake from this flush. The unwind is already leaving the code that waited for them; a task
///   that must still run has to be woken by whoever recovers from the panic. Dropping a task
///   waker only releases its task reference (a waker whose drop panics still aborts).
fn wake_all(wakers: Vec<Waker>) {
    if std::thread::panicking() {
        drop(wakers);
        return;
    }
    let mut first_panic = None;
    for w in wakers {
        // `Waker::wake` consumes the waker; nothing borrowed is observed after a panic.
        if let Err(p) = panic::catch_unwind(AssertUnwindSafe(move || w.wake())) {
            first_panic.get_or_insert(p);
        }
    }
    if let Some(p) = first_panic {
        panic::resume_unwind(p);
    }
}

/// Completes a `Completion` with the "dropped" error unless disarmed: dropped armed when the
/// ring is gone (`run_on` ran it with `None`, or dropped it unrun).
struct DeadRingProbe(Option<Weak<Completion>>);

impl Drop for DeadRingProbe {
    fn drop(&mut self) {
        if let Some(c) = self.0.take().and_then(|c| c.upgrade()) {
            c.complete(c.kind.dropped(), StagingBuf::default());
        }
    }
}

/// Completes the `Completion` exactly once: with the op's result, or, if dropped first (the task
/// or the blocking closure was dropped unrun, or `set_len`'s closure ended), with `kind`'s
/// "dropped" result and the buffer it holds (empty for ring ops, whose buffer is in the op).
pub(crate) struct CompleteOnDrop {
    c: Option<Arc<Completion>>,
    kind: Kind,
    buf: Option<StagingBuf>,
}

impl CompleteOnDrop {
    pub(crate) fn new(c: Arc<Completion>, kind: Kind, buf: Option<StagingBuf>) -> Self {
        Self {
            c: Some(c),
            kind,
            buf,
        }
    }

    pub(crate) fn finish(mut self, op: Operation, buf: StagingBuf) {
        if let Some(c) = self.c.take() {
            c.complete(op, buf);
        }
    }
}

impl Drop for CompleteOnDrop {
    fn drop(&mut self) {
        if let Some(c) = self.c.take() {
            c.complete(self.kind.dropped(), self.buf.take().unwrap_or_default());
        }
    }
}

enum State {
    /// No op in flight; the buffer (with unread bytes, if any) is here. `None` only while a
    /// method holds it.
    Idle(Option<StagingBuf>),
    Busy(Arc<Completion>),
}

/// The borrowed-mode state of a file.
pub(crate) struct Inner {
    state: State,
    /// Result of the last seek, returned by `poll_complete` when idle (as tokio).
    pos: u64,
    last_write_err: Option<io::ErrorKind>,
    /// Owned-mode writes whose future was dropped while the write was in flight
    /// (`owned.rs`). The kernel may still write them, so every op that waits for the staged op
    /// also waits for these: a `set_len` rollback after a cancelled write is not overtaken by it.
    orphans: Vec<Arc<Completion>>,
    /// Borrowed reads try `preadv2(RWF_NOWAIT)` first; off once the file said it can't.
    nowait: bool,
    /// The fd's flags were checked for `O_DIRECT` (where `RWF_NOWAIT` still waits for the
    /// device, so the fast path would block the thread).
    nowait_checked: bool,
}

impl Inner {
    pub(crate) fn new() -> Self {
        Inner {
            state: State::Idle(Some(StagingBuf::default())),
            pos: 0,
            last_write_err: None,
            orphans: Vec::new(),
            nowait: true,
            nowait_checked: false,
        }
    }

    /// Records an owned write whose future was dropped before it completed (see `orphans`).
    /// Finished ones are pruned here and when waited for.
    #[cfg(feature = "bytes")]
    pub(crate) fn add_orphan(&mut self, c: Arc<Completion>) {
        self.orphans.retain(|o| !o.is_completed());
        if !c.is_completed() {
            self.orphans.push(c);
        }
    }

    #[cfg(all(test, feature = "bytes"))]
    pub(crate) fn orphan_count(&self) -> usize {
        self.orphans.len()
    }

    /// Waits until every orphaned owned write is done (`complete` dropped their results).
    fn poll_orphans(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        while let Some(c) = self.orphans.last() {
            std::task::ready!(c.poll_completed(cx));
            self.orphans.pop();
        }
        Poll::Ready(())
    }

    /// Waits for orphaned owned writes, then for the op in flight, if any, and puts its buffer
    /// back (`Idle`). `None` when idle.
    fn poll_op(&mut self, cx: &mut Context<'_>) -> Poll<Option<Operation>> {
        std::task::ready!(self.poll_orphans(cx));
        let State::Busy(c) = &self.state else {
            return Poll::Ready(None);
        };
        let (op, buf) = std::task::ready!(c.poll_take(cx));
        self.state = State::Idle(Some(buf));
        if let Operation::Seek(Ok(pos)) = op {
            self.pos = pos;
        }
        Poll::Ready(Some(op))
    }

    fn take_buf(&mut self) -> StagingBuf {
        match &mut self.state {
            State::Idle(buf) => buf.take().unwrap_or_default(),
            State::Busy(_) => unreachable!("take_buf while an op is in flight"),
        }
    }

    fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(e) = self.last_write_err.take() {
            return Poll::Ready(Err(e.into()));
        }
        let coop = self.poll_coop(cx);
        let coop = std::task::ready!(coop);
        let out = match std::task::ready!(self.poll_op(cx)) {
            Some(Operation::Write(res)) => res,
            _ => Ok(()),
        };
        if let Some(coop) = coop {
            coop.made_progress();
        }
        Poll::Ready(out)
    }

    /// With an op to wait for, spends one unit of the task's coop budget, as tokio's
    /// `JoinHandle` poll does (given back if the op is pending: the guard is dropped without
    /// `made_progress`). Idle: no spend (#1339).
    fn poll_coop(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<crate::task::coop::RestoreOnPending>> {
        match self.state {
            State::Busy(_) => crate::task::coop::poll_proceed(cx).map(Some),
            State::Idle(_) => Poll::Ready(None),
        }
    }

    /// Waits until idle; a write error is kept for the next write or flush (tokio's
    /// `complete_inflight`).
    pub(crate) fn poll_complete_inflight(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let coop = self.poll_coop(cx);
        let coop = std::task::ready!(coop);
        // At most one op is in flight, so one result leaves the state idle.
        if let Some(Operation::Write(Err(e))) = std::task::ready!(self.poll_op(cx)) {
            self.last_write_err = Some(e.kind());
        }
        if let Some(coop) = coop {
            coop.made_progress();
        }
        Poll::Ready(())
    }

    /// Gives unread staged bytes back to the kernel cursor. Idle only.
    pub(crate) fn discard_staged(&mut self, fd: &SharedFd) -> io::Result<()> {
        let State::Idle(Some(buf)) = &mut self.state else {
            return Ok(());
        };
        if buf.is_empty() {
            return Ok(());
        }
        // Drop the bytes only once the cursor is back, so a failed lseek loses nothing.
        lseek(fd, SeekFrom::Current(buf.unread_offset()))?;
        buf.clear();
        Ok(())
    }
}

fn lseek(fd: &SharedFd, pos: SeekFrom) -> io::Result<u64> {
    if fd.is_direct() {
        return Err(direct_only_error());
    }
    let (off, whence) = match pos {
        SeekFrom::Start(n) => (
            i64::try_from(n).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?,
            libc::SEEK_SET,
        ),
        SeekFrom::Current(n) => (n, libc::SEEK_CUR),
        SeekFrom::End(n) => (n, libc::SEEK_END),
    };
    // SAFETY: plain syscall on an fd the `SharedFd` keeps open for the duration of the call; no
    // memory is passed.
    let r = unsafe { libc::lseek64(fd.raw_fd(), off, whence) };
    if r < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(r as u64)
    }
}

/// What the non-blocking read at the cursor did.
enum NoWait {
    /// Read `n > 0` bytes into the caller's buffer; the cursor moved by `n`.
    Read(usize),
    /// Nothing read and the cursor did not move: the data is not in the page cache (`EAGAIN`),
    /// end of file, or another error. The ring read decides (and reports the error).
    Miss,
    /// The file or kernel does not take `RWF_NOWAIT` (`EOPNOTSUPP`, `EINVAL`, `ENOSYS`, or `EPERM`/`EACCES` from a seccomp/LSM policy); the
    /// cursor did not move. Stop trying on this file.
    Unsupported,
}

/// `preadv2(fd, dst, -1, RWF_NOWAIT)`: reads at the cursor (offset `-1` uses and advances the
/// file position) and fails with `EAGAIN` instead of waiting for IO. Synchronous, so `dst` is
/// only used while borrowed. `fd` is not direct-only.
fn read_nowait(fd: &SharedFd, dst: &mut [MaybeUninit<u8>]) -> NoWait {
    let iov = libc::iovec {
        iov_base: dst.as_mut_ptr().cast(),
        iov_len: dst.len(),
    };
    // SAFETY: `iov` describes `dst`, which is valid for writes of `dst.len()` bytes and borrowed
    // mutably for the whole call; the kernel writes at most that many bytes and keeps no
    // reference after `preadv2` returns. Writing bytes into `MaybeUninit<u8>` is always valid.
    // The fd is kept open by the `SharedFd` for the duration of the call.
    let r = unsafe { libc::preadv2(fd.raw_fd(), &iov, 1, -1, libc::RWF_NOWAIT) };
    if r > 0 {
        return NoWait::Read(r as usize);
    }
    if r == 0 {
        // End of file. Let the ring read confirm it, so a kernel that ever reports 0 for "would
        // block" cannot end a stream early; it costs one op, once per stream.
        return NoWait::Miss;
    }
    match io::Error::last_os_error().raw_os_error() {
        // `EPERM`/`EACCES`: a seccomp or LSM policy refuses `preadv2`; it will keep doing so.
        Some(libc::EOPNOTSUPP | libc::EINVAL | libc::ENOSYS | libc::EPERM | libc::EACCES) => {
            NoWait::Unsupported
        }
        _ => NoWait::Miss,
    }
}

/// Whether the file was opened with `O_DIRECT` (or its flags can't be read). A direct read with
/// `RWF_NOWAIT` still issues the device IO and waits for it, so such files skip the fast path.
fn is_o_direct(fd: &SharedFd) -> bool {
    // SAFETY: plain syscall on an fd the `SharedFd` keeps open for the duration of the call; no
    // memory is passed.
    let flags = unsafe { libc::fcntl(fd.raw_fd(), libc::F_GETFL) };
    flags < 0 || flags & libc::O_DIRECT != 0
}

/// Starts a staged read of `want` bytes at the cursor. `buf` is empty.
fn start_read(fd: &SharedFd, mut buf: StagingBuf, want: usize) -> (State, io::Result<()>) {
    buf.clear();
    buf.buf.reserve(want);
    let slice = mem::take(&mut buf.buf).slice_mut(0..want);
    let op = match Op::read(fd.clone(), slice) {
        Ok(op) => op,
        Err((e, slice)) => {
            buf.buf = slice.into_inner();
            return (State::Idle(Some(buf)), Err(e));
        }
    };
    let c = Completion::new(ring::current_ring(), Kind::Read);
    let guard = CompleteOnDrop::new(c.clone(), Kind::Read, None);
    let fd = fd.clone();
    crate::spawn(async move {
        let mut op = op;
        loop {
            let (res, slice) = op.result().await;
            match res {
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    match Op::read(fd.clone(), slice) {
                        Ok(next) => op = next,
                        Err((e, slice)) => {
                            let mut buf = slice.into_inner();
                            buf.clear();
                            let buf = StagingBuf { buf, pos: 0 };
                            return guard.finish(Operation::Read(Err(e)), buf);
                        }
                    }
                }
                res => {
                    // On success the slice set the Vec's length to the bytes read.
                    let mut buf = slice.into_inner();
                    if res.is_err() {
                        buf.clear();
                    }
                    let buf = StagingBuf { buf, pos: 0 };
                    return guard.finish(Operation::Read(res), buf);
                }
            }
        }
    });
    (State::Busy(c), Ok(()))
}

/// Starts a staged write of all of `buf` at the cursor.
fn start_write(fd: &SharedFd, mut buf: StagingBuf) -> (State, io::Result<()>) {
    debug_assert_eq!(buf.pos, 0);
    let len = buf.buf.len();
    let op = match Op::write(fd.clone(), mem::take(&mut buf.buf).slice(0..len)) {
        Ok(op) => op,
        Err((e, slice)) => {
            buf.buf = slice.into_inner();
            buf.clear();
            return (State::Idle(Some(buf)), Err(e));
        }
    };
    // A dropped runtime lets the write finish rather than cancel it (tokio finishes it too).
    op.finish_on_shutdown();
    let c = Completion::new(ring::current_ring(), Kind::Write);
    let guard = CompleteOnDrop::new(c.clone(), Kind::Write, None);
    let fd = fd.clone();
    crate::spawn(async move {
        let mut op = op;
        let mut written = 0;
        let (res, mut buf) = loop {
            let (res, slice) = op.result().await;
            let v = slice.into_inner();
            match res {
                Ok(0) => break (Err(io::ErrorKind::WriteZero.into()), v),
                Ok(n) => written += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => break (Err(e), v),
            }
            if written == len {
                break (Ok(()), v);
            }
            match Op::write(fd.clone(), v.slice(written..len)) {
                Ok(next) => {
                    next.finish_on_shutdown();
                    op = next;
                }
                Err((e, slice)) => break (Err(e), slice.into_inner()),
            }
        };
        buf.clear();
        guard.finish(Operation::Write(res), StagingBuf { buf, pos: 0 });
    });
    (State::Busy(c), Ok(()))
}

impl File {
    pub(crate) fn lock_inner(&self) -> InnerGuard<'_> {
        InnerGuard::new(self.inner.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn inner_mut(&mut self) -> &mut Inner {
        self.inner.get_mut().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits until no staged op is in flight (a write error is kept for the next write or
    /// flush). Used by the `&self` methods that must not overtake a staged op.
    pub(crate) async fn complete_inflight(&self) {
        poll_fn(|cx| self.lock_inner().poll_complete_inflight(cx)).await
    }

    /// Waits until no staged op or orphaned write is in flight and gives unread staged bytes
    /// back to the kernel cursor, through `&self` (before a positional write, so later cursor
    /// reads do not serve stale staged bytes).
    pub(crate) async fn settle_shared(&self) -> io::Result<()> {
        poll_fn(|cx| {
            let mut inner = self.lock_inner();
            std::task::ready!(inner.poll_complete_inflight(cx));
            Poll::Ready(inner.discard_staged(&self.fd))
        })
        .await
    }

    /// Waits until idle and gives unread staged bytes back to the kernel cursor, so the kernel
    /// position is the logical one (before rent IO, `try_clone`, `into_std`).
    pub(crate) async fn settle(&mut self) -> io::Result<()> {
        poll_fn(|cx| self.inner_mut().poll_complete_inflight(cx)).await;
        let fd = self.fd.clone();
        self.inner_mut().discard_staged(&fd)
    }

    /// Takes the last staged write's error, if any (rent writes report it like `poll_write`).
    pub(crate) fn take_write_err(&mut self) -> io::Result<()> {
        match self.inner_mut().last_write_err.take() {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Reads at the cursor into `buf` (borrowed mode, the counterpart of tokio's
    /// `AsyncRead::poll_read`); `Ready(Ok(n))` with `n` bytes written to `buf[..n]`, `0` at end
    /// of file or for an empty `buf`.
    ///
    /// Unread staged bytes are served first, and a staged write in flight is waited for first.
    /// Then, on an idle file, a non-blocking `preadv2(RWF_NOWAIT)` at the cursor reads straight
    /// into `buf` (data in the page cache: no copy; it never sleeps, so it does not stall the
    /// thread). If that would block, the bytes come from the file's staging buffer: it is
    /// refilled by a ring read of up to `min(buf.len(), max_buf_size())` bytes (the kernel
    /// never sees `buf` asynchronously), so such a read costs one copy.
    pub fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        dst: &mut [MaybeUninit<u8>],
    ) -> Poll<io::Result<usize>> {
        let max_buf_size = self.max_buf_size;
        let fd = &self.fd;
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        loop {
            match std::task::ready!(inner.poll_op(cx)) {
                None => {
                    // Coop budget, as the ring ops spend it: the staged bytes and the
                    // `RWF_NOWAIT` read complete without one, so a read loop over cached data
                    // would never yield. Checked before anything is read (the state is idle, so
                    // a `Pending` here leaves nothing in flight); spent only by those two paths,
                    // a ring read spends it in its own poll.
                    let budget = std::task::ready!(crate::task::coop::poll_budget(cx));
                    let mut buf = inner.take_buf();
                    if !buf.is_empty() || dst.is_empty() {
                        let n = buf.copy_to(dst);
                        inner.state = State::Idle(Some(buf));
                        crate::task::coop::consume(budget);
                        return Poll::Ready(Ok(n));
                    }
                    let want = cmp::min(dst.len(), max_buf_size);
                    if inner.nowait && !inner.nowait_checked {
                        inner.nowait_checked = true;
                        inner.nowait = !fd.is_direct() && !is_o_direct(fd);
                    }
                    if inner.nowait {
                        match read_nowait(fd, &mut dst[..want]) {
                            NoWait::Read(n) => {
                                inner.state = State::Idle(Some(buf));
                                crate::task::coop::consume(budget);
                                return Poll::Ready(Ok(n));
                            }
                            NoWait::Miss => {}
                            NoWait::Unsupported => inner.nowait = false,
                        }
                    }
                    let (state, res) = start_read(fd, buf, want);
                    inner.state = state;
                    res?;
                }
                Some(Operation::Read(Ok(_))) => {
                    let State::Idle(Some(buf)) = &mut inner.state else {
                        unreachable!()
                    };
                    return Poll::Ready(Ok(buf.copy_to(dst)));
                }
                Some(Operation::Read(Err(e))) => return Poll::Ready(Err(e)),
                Some(Operation::Write(Err(e))) => inner.last_write_err = Some(e.kind()),
                // A write that succeeded, a seek, `set_len`; owned ops never sit in the state.
                Some(_) => {}
            }
        }
    }

    /// Writes `src` at the cursor (borrowed mode, tokio's `AsyncWrite::poll_write`).
    ///
    /// Up to `max_buf_size()` bytes are copied into the staging buffer and a ring write of them
    /// is started; this returns `Ready(Ok(n))` without waiting for it (call
    /// [`poll_flush`](Self::poll_flush) to wait). Its error, if any, is returned by the next
    /// write or flush. The kernel never sees `src`, so each write costs one copy.
    pub fn poll_write(&mut self, cx: &mut Context<'_>, src: &[u8]) -> Poll<io::Result<usize>> {
        self.poll_write_with(cx, |buf, max| buf.copy_from(src, max))
    }

    /// Vectored [`poll_write`](Self::poll_write): the slices are gathered into one staged write.
    pub fn poll_write_vectored(
        &mut self,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_with(cx, |buf, max| buf.copy_from_bufs(bufs, max))
    }

    /// `true`: [`poll_write_vectored`](Self::poll_write_vectored) takes all slices at once.
    pub fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_write_with(
        &mut self,
        cx: &mut Context<'_>,
        fill: impl FnOnce(&mut StagingBuf, usize) -> usize,
    ) -> Poll<io::Result<usize>> {
        let max_buf_size = self.max_buf_size;
        let fd = &self.fd;
        let inner = self.inner.get_mut().unwrap_or_else(PoisonError::into_inner);
        if let Some(e) = inner.last_write_err.take() {
            return Poll::Ready(Err(e.into()));
        }
        loop {
            match std::task::ready!(inner.poll_op(cx)) {
                None => break,
                Some(Operation::Write(res)) => res?,
                Some(_) => {}
            }
        }
        inner.discard_staged(fd)?;
        let mut buf = inner.take_buf();
        let n = fill(&mut buf, max_buf_size);
        if n == 0 {
            inner.state = State::Idle(Some(buf));
            return Poll::Ready(Ok(0));
        }
        let (state, res) = start_write(fd, buf);
        inner.state = state;
        Poll::Ready(res.map(|()| n))
    }

    /// Waits for the staged write in flight, if any, and returns its error (tokio's
    /// `AsyncWrite::poll_flush`). Data is not synced to disk: see [`sync_all`](Self::sync_all).
    pub fn poll_flush(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner_mut().poll_flush(cx)
    }

    /// Same as [`poll_flush`](Self::poll_flush) (tokio's `AsyncWrite::poll_shutdown`).
    pub fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
    }

    /// Starts moving the cursor (tokio's `AsyncSeek::start_seek`); finish with
    /// [`poll_complete`](Self::poll_complete). Fails if a staged op is still in flight: call
    /// `poll_complete` first. Unread staged bytes are dropped (and counted for
    /// `SeekFrom::Current`).
    ///
    /// The seek itself is an `lseek(2)` made right here (it does no IO); its result comes from
    /// `poll_complete`.
    pub fn start_seek(&mut self, mut pos: SeekFrom) -> io::Result<()> {
        let fd = self.fd.clone();
        let inner = self.inner_mut();
        if let State::Busy(_) = inner.state {
            return Err(io::Error::other(
                "other file operation is pending, call poll_complete before start_seek",
            ));
        }
        let mut buf = inner.take_buf();
        // The unread bytes are dropped only once the cursor moved, so a failed seek loses
        // nothing.
        let n = buf.unread_offset();
        let res = match &mut pos {
            SeekFrom::Current(off) if n != 0 => match off.checked_add(n) {
                Some(o) => {
                    *off = o;
                    lseek(&fd, pos)
                }
                None => lseek(&fd, SeekFrom::Current(n)).and_then(|_| {
                    buf.clear();
                    lseek(&fd, pos)
                }),
            },
            _ => lseek(&fd, pos),
        };
        if res.is_ok() {
            buf.clear();
        }
        inner.state = State::Busy(Completion::done(Operation::Seek(res), buf));
        Ok(())
    }

    /// Waits for the staged op in flight and returns the cursor position of the last seek
    /// (tokio's `AsyncSeek::poll_complete`).
    ///
    /// With an op to wait for, it spends one unit of the task's coop budget (tokio's polls the
    /// op's `spawn_blocking` `JoinHandle`, which does). A seek completes in `start_seek`
    /// without a ring op, so this is what makes a seek-only loop yield (issue #1318). Idle, it
    /// returns at once without spending, as tokio's.
    pub fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        let inner = self.inner_mut();
        // Given back if the op is still pending (dropped without `made_progress`).
        let coop = match inner.state {
            State::Busy(_) => Some(std::task::ready!(crate::task::coop::poll_proceed(cx))),
            State::Idle(_) => None,
        };
        let res = loop {
            match std::task::ready!(inner.poll_op(cx)) {
                None => break Ok(inner.pos),
                Some(Operation::Seek(res)) => break res,
                Some(Operation::Write(Err(e))) => inner.last_write_err = Some(e.kind()),
                Some(_) => {}
            }
        };
        if let Some(coop) = coop {
            coop.made_progress();
        }
        Poll::Ready(res)
    }

    /// Moves the cursor; returns the new position from the start of the file. Waits for a
    /// staged op in flight first. Same as `start_seek` + `poll_complete`.
    pub async fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        poll_fn(|cx| self.poll_complete(cx)).await?;
        self.start_seek(pos)?;
        poll_fn(|cx| self.poll_complete(cx)).await
    }

    /// Truncates or extends the file to `size` bytes (`ftruncate(2)`, on the blocking pool with
    /// the `sync` feature). Waits for a staged op in flight first; the cursor is not moved.
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        let size = i64::try_from(size).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        self.with_exclusive_fd(move |fd| {
            // SAFETY: plain syscall on an fd the `SharedFd` moved into the closure keeps open.
            if unsafe { libc::ftruncate64(fd, size) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        })
        .await
    }

    /// Waits for a staged op in flight, then runs `f` with the raw descriptor on the blocking
    /// pool while the file is busy for other ops. The future is `Send`; the cursor is not
    /// moved (unread staged bytes go back to it). `f` must not close the descriptor.
    pub async fn with_exclusive_fd<R, F>(&self, f: F) -> io::Result<R>
    where
        F: FnOnce(std::os::fd::RawFd) -> io::Result<R> + Send + 'static,
        R: Send + 'static,
    {
        let guard = poll_fn(|cx| {
            let mut inner = self.lock_inner();
            std::task::ready!(inner.poll_complete_inflight(cx));
            // Unread staged bytes go back to the cursor here (lseek does no IO), so the
            // cursor is right whatever happens to the closure.
            if let Err(e) = inner.discard_staged(&self.fd) {
                return Poll::Ready(Err(e));
            }
            let buf = inner.take_buf();
            let c = Completion::new(NO_RING, Kind::Other);
            inner.state = State::Busy(c.clone());
            // The guard gives the buffer back to the state (and frees the state) when the
            // closure ends or is dropped unrun.
            Poll::Ready(Ok(CompleteOnDrop::new(c, Kind::Other, Some(buf))))
        })
        .await?;
        let fd = self.fd.clone();
        crate::fs::asyncify(move || {
            let _guard = guard;
            if fd.is_direct() {
                return Err(direct_only_error());
            }
            f(fd.raw_fd())
        })
        .await
    }

    /// Sets the largest staged read or write (default 2 MiB, as tokio).
    pub fn set_max_buf_size(&mut self, max_buf_size: usize) {
        self.max_buf_size = max_buf_size;
    }

    /// Turns the `preadv2(RWF_NOWAIT)` first attempt of [`poll_read`](Self::poll_read) on or off
    /// (default on). Off, every borrowed read that finds no unread staged bytes goes through
    /// the staging buffer and a ring read: useful when the data is known to be cold (it saves
    /// the `EAGAIN` syscall per read), and for tests of the staged path. Files opened with
    /// `O_DIRECT` and direct-only files never use it.
    pub fn set_read_nowait(&mut self, on: bool) {
        let inner = self.inner_mut();
        inner.nowait = on;
        // Turned (back) on: check `O_DIRECT` again before the next attempt.
        inner.nowait_checked = !on;
    }

    /// The largest staged read or write.
    pub fn max_buf_size(&self) -> usize {
        self.max_buf_size
    }

    /// [`Inner::discard_staged`] through `&self`, idle file only (`try_clone`).
    pub(crate) fn discard_staged_shared(&self) -> io::Result<()> {
        self.lock_inner().discard_staged(&self.fd)
    }

    /// Whether a staged op is in flight (for `try_into_std`).
    pub(crate) fn is_busy(&mut self) -> bool {
        matches!(self.inner_mut().state, State::Busy(_))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        },
        task::{Context, Wake, Waker},
    };

    use super::*;

    /// A ring id no runtime has.
    #[cfg(feature = "sync")]
    const GONE: RingId = usize::MAX - 7;

    /// Records, when woken, whether the file's `inner` lock was free.
    #[cfg(feature = "sync")]
    struct LockProbe {
        file: Arc<File>,
        woken: AtomicUsize,
        locked_at_wake: AtomicUsize,
    }

    #[cfg(feature = "sync")]
    impl Wake for LockProbe {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.woken.fetch_add(1, Ordering::SeqCst);
            if self.file.inner.try_lock().is_err() {
                self.locked_at_wake.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    /// #65: the dead-ring probe of `poll_take` completes the staged op inside
    /// `poll_complete_inflight`, i.e. under `File::inner`; the waiter is woken only once the
    /// lock is released. The waker shares the `File`, which is `Send + Sync` only with `sync`.
    #[cfg(feature = "sync")]
    #[test]
    fn dead_ring_probe_wakes_after_the_file_lock_is_released() {
        let std = tempfile::tempfile().unwrap();
        let file = Arc::new(File::from_std(std).unwrap());
        file.lock_inner().state = State::Busy(Completion::new(GONE, Kind::Write));
        let probe = Arc::new(LockProbe {
            file: file.clone(),
            woken: AtomicUsize::new(0),
            locked_at_wake: AtomicUsize::new(0),
        });
        let waker = Waker::from(probe.clone());
        let mut cx = Context::from_waker(&waker);
        // The probe finds the ring gone at once: the op completes with the "dropped" error.
        let res = file.lock_inner().poll_complete_inflight(&mut cx);
        assert!(res.is_ready());
        assert_eq!(probe.woken.load(Ordering::SeqCst), 1);
        assert_eq!(probe.locked_at_wake.load(Ordering::SeqCst), 0);
        assert!(file.lock_inner().last_write_err.is_some());
        assert_eq!(DEFERRED.with(|d| d.borrow().depth), 0);
    }

    /// Outside any `File::inner` lock a completion wakes at once; inside one (nested too) it
    /// wakes when the outermost guard goes.
    #[test]
    fn complete_defers_wakes_until_the_outermost_guard() {
        struct Count(AtomicUsize);
        impl Wake for Count {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);

        let c = Completion::new(NO_RING, Kind::Other);
        assert!(c.poll_take(&mut cx).is_pending());
        c.complete(Operation::Other, StagingBuf::default());
        assert_eq!(count.0.load(Ordering::SeqCst), 1);

        let a = File::from_std(tempfile::tempfile().unwrap()).unwrap();
        let b = File::from_std(tempfile::tempfile().unwrap()).unwrap();
        let c = Completion::new(NO_RING, Kind::Other);
        assert!(c.poll_take(&mut cx).is_pending());
        let outer = a.lock_inner();
        let inner = b.lock_inner();
        c.complete(Operation::Other, StagingBuf::default());
        drop(inner);
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        drop(outer);
        assert_eq!(count.0.load(Ordering::SeqCst), 2);
        assert!(c.poll_take(&mut cx).is_ready());
    }

    /// A waker that panics, or counts its wakes and drops.
    struct Probe {
        panics: bool,
        woken: Arc<AtomicUsize>,
    }

    impl Wake for Probe {
        fn wake(self: Arc<Self>) {
            self.woken.fetch_add(1, Ordering::SeqCst);
            if self.panics {
                panic!("waker panicked");
            }
        }
    }

    fn probe(panics: bool, woken: &Arc<AtomicUsize>) -> (Arc<Probe>, Waker) {
        let p = Arc::new(Probe {
            panics,
            woken: woken.clone(),
        });
        let w = Waker::from(p.clone());
        (p, w)
    }

    /// #1319: a panicking waker in the outermost guard's flush does not cost the other deferred
    /// wakers their wake (before and after it); the panic reaches the guard's dropper.
    #[test]
    fn panicking_deferred_waker_does_not_drop_the_other_wakes() {
        let file = File::from_std(tempfile::tempfile().unwrap()).unwrap();
        let woken = Arc::new(AtomicUsize::new(0));
        let (a, wa) = probe(false, &woken);
        let (p1, wp1) = probe(true, &woken);
        let (b, wb) = probe(false, &woken);
        let (p2, wp2) = probe(true, &woken);
        let (c, wc) = probe(false, &woken);
        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            let guard = file.lock_inner();
            wake_or_defer(vec![wa, wp1, wb, wp2, wc], None);
            drop(guard);
        }));
        let payload = res.expect_err("the waker's panic is resumed");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"waker panicked"));
        // Every waker ran once, including the second panicking one.
        assert_eq!(woken.load(Ordering::SeqCst), 5);
        for p in [&a, &p1, &b, &p2, &c] {
            assert_eq!(Arc::strong_count(p), 1, "every waker was consumed");
        }
        assert_eq!(DEFERRED.with(|d| d.borrow().depth), 0);
        assert!(DEFERRED.with(|d| d.borrow().wakers.is_empty()));
        // The file lock is free and the deferral works again.
        let (d, wd) = probe(false, &woken);
        let guard = file.lock_inner();
        wake_or_defer(vec![wd], None);
        assert_eq!(woken.load(Ordering::SeqCst), 5);
        drop(guard);
        assert_eq!(woken.load(Ordering::SeqCst), 6);
        assert_eq!(Arc::strong_count(&d), 1);
    }

    /// #1319: a guard dropped while the thread unwinds drops its deferred wakers instead of
    /// waking them, since a panicking waker would abort the process.
    #[test]
    fn guard_dropped_during_unwind_drops_deferred_wakers() {
        let file = File::from_std(tempfile::tempfile().unwrap()).unwrap();
        let woken = Arc::new(AtomicUsize::new(0));
        let (p, wp) = probe(true, &woken);
        let (a, wa) = probe(false, &woken);
        let res = panic::catch_unwind(AssertUnwindSafe(|| {
            let _guard = file.lock_inner();
            wake_or_defer(vec![wp, wa], None);
            panic!("outer panic");
        }));
        let payload = res.expect_err("the outer panic");
        assert_eq!(payload.downcast_ref::<&str>(), Some(&"outer panic"));
        assert_eq!(
            woken.load(Ordering::SeqCst),
            0,
            "no waker ran during the unwind"
        );
        assert_eq!(Arc::strong_count(&p), 1, "the wakers were dropped");
        assert_eq!(Arc::strong_count(&a), 1, "the wakers were dropped");
        assert_eq!(DEFERRED.with(|d| d.borrow().depth), 0);
        assert!(DEFERRED.with(|d| d.borrow().wakers.is_empty()));
    }

    /// #66: an orphan's result is dropped when it completes, or at once if it already had.
    #[cfg(feature = "bytes")]
    #[test]
    fn orphan_result_is_dropped_on_completion() {
        use std::sync::atomic::AtomicBool;

        struct Owner(Arc<AtomicBool>);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                b"data"
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }
        let write = |flag: &Arc<AtomicBool>| {
            Operation::WriteOwned(Ok(()), bytes::Bytes::from_owner(Owner(flag.clone())))
        };

        // Orphaned, then completed: `complete` drops the buffer.
        let freed = Arc::new(AtomicBool::new(false));
        let c = Completion::new(NO_RING, Kind::WriteOwned);
        assert!(c.orphan().is_none());
        assert!(!freed.load(Ordering::SeqCst));
        c.complete(write(&freed), StagingBuf::default());
        assert!(freed.load(Ordering::SeqCst));
        assert!(c.is_completed());

        // Completed, then orphaned: `orphan` hands the result back.
        let freed = Arc::new(AtomicBool::new(false));
        let c = Completion::new(NO_RING, Kind::WriteOwned);
        c.complete(write(&freed), StagingBuf::default());
        assert!(!freed.load(Ordering::SeqCst));
        drop(c.orphan().expect("the posted result"));
        assert!(freed.load(Ordering::SeqCst));
    }
}
