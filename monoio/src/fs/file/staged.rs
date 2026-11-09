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
//! - a `Completion` is always completed, also when its task is dropped (runtime shutdown), so
//!   no waiter hangs;
//! - locks are taken `File::inner` first, then the completion's slot; none is held across an
//!   await or while waking.

use std::{
    cmp,
    future::poll_fn,
    io::{self, IoSlice, SeekFrom},
    mem::{self, MaybeUninit},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

use super::File;
use crate::{
    buf::{IoBuf, IoBufMut},
    driver::{
        op::Op,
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

    /// Drops the unread bytes; returns the cursor correction (`-unread`).
    fn discard_read(&mut self) -> i64 {
        let ret = -(self.len() as i64);
        self.clear();
        ret
    }
}

/// The result of a staged op.
pub(crate) enum Operation {
    Read(io::Result<usize>),
    Write(io::Result<()>),
    Seek(io::Result<u64>),
    /// An op whose caller gets its result another way (`set_len`); the state only waits for it.
    Other,
}

#[derive(Clone, Copy)]
enum Kind {
    Read,
    Write,
    Other,
}

impl Kind {
    fn dropped(self) -> Operation {
        let err = || io::Error::other("file operation was dropped before it completed");
        match self {
            Kind::Read => Operation::Read(Err(err())),
            Kind::Write => Operation::Write(Err(err())),
            Kind::Other => Operation::Other,
        }
    }
}

/// Where a staged op posts its result; `Send + Sync`, shared by the op's task and the file.
pub(crate) struct Completion {
    slot: Mutex<Slot>,
}

#[derive(Default)]
struct Slot {
    done: Option<(Operation, StagingBuf)>,
    waiters: Vec<Waker>,
}

impl Completion {
    fn new() -> Arc<Self> {
        Arc::new(Completion {
            slot: Mutex::new(Slot::default()),
        })
    }

    fn done(op: Operation, buf: StagingBuf) -> Arc<Self> {
        let c = Self::new();
        c.lock().done = Some((op, buf));
        c
    }

    fn lock(&self) -> MutexGuard<'_, Slot> {
        self.slot.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn complete(&self, op: Operation, buf: StagingBuf) {
        let waiters = {
            let mut slot = self.lock();
            slot.done = Some((op, buf));
            mem::take(&mut slot.waiters)
        };
        for w in waiters {
            w.wake();
        }
    }

    /// Takes the result, or registers `cx`'s waker (every distinct waker is woken).
    fn poll_take(&self, cx: &mut Context<'_>) -> Poll<(Operation, StagingBuf)> {
        let mut slot = self.lock();
        if let Some(done) = slot.done.take() {
            return Poll::Ready(done);
        }
        if !slot.waiters.iter().any(|w| w.will_wake(cx.waker())) {
            slot.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Completes the `Completion` exactly once: with the op's result, or, if dropped first (the task
/// or the blocking closure was dropped unrun, or `set_len`'s closure ended), with `kind`'s
/// "dropped" result and the buffer it holds (empty for ring ops, whose buffer is in the op).
struct CompleteOnDrop {
    c: Option<Arc<Completion>>,
    kind: Kind,
    buf: Option<StagingBuf>,
}

impl CompleteOnDrop {
    fn new(c: Arc<Completion>, kind: Kind, buf: Option<StagingBuf>) -> Self {
        Self {
            c: Some(c),
            kind,
            buf,
        }
    }

    fn finish(mut self, op: Operation, buf: StagingBuf) {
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
}

impl Inner {
    pub(crate) fn new() -> Self {
        Inner {
            state: State::Idle(Some(StagingBuf::default())),
            pos: 0,
            last_write_err: None,
        }
    }

    /// Waits for the op in flight, if any, and puts its buffer back (`Idle`). `None` when idle.
    fn poll_op(&mut self, cx: &mut Context<'_>) -> Poll<Option<Operation>> {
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
        match std::task::ready!(self.poll_op(cx)) {
            Some(Operation::Write(res)) => Poll::Ready(res),
            _ => Poll::Ready(Ok(())),
        }
    }

    /// Waits until idle; a write error is kept for the next write or flush (tokio's
    /// `complete_inflight`).
    fn poll_complete_inflight(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        // At most one op is in flight, so one result leaves the state idle.
        if let Some(Operation::Write(Err(e))) = std::task::ready!(self.poll_op(cx)) {
            self.last_write_err = Some(e.kind());
        }
        Poll::Ready(())
    }

    /// Gives unread staged bytes back to the kernel cursor. Idle only.
    fn discard_staged(&mut self, fd: &SharedFd) -> io::Result<()> {
        let State::Idle(Some(buf)) = &mut self.state else {
            return Ok(());
        };
        if buf.is_empty() {
            return Ok(());
        }
        let n = buf.discard_read();
        lseek(fd, SeekFrom::Current(n)).map(drop)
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
    let c = Completion::new();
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
    let c = Completion::new();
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
                Ok(next) => op = next,
                Err((e, slice)) => break (Err(e), slice.into_inner()),
            }
        };
        buf.clear();
        guard.finish(Operation::Write(res), StagingBuf { buf, pos: 0 });
    });
    (State::Busy(c), Ok(()))
}

impl File {
    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn inner_mut(&mut self) -> &mut Inner {
        self.inner.get_mut().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits until no staged op is in flight (a write error is kept for the next write or
    /// flush). Used by the `&self` methods that must not overtake a staged op.
    pub(crate) async fn complete_inflight(&self) {
        poll_fn(|cx| self.lock_inner().poll_complete_inflight(cx)).await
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
    /// The bytes come from the file's staging buffer: an empty one is refilled by a ring read
    /// of up to `min(buf.len(), max_buf_size())` bytes (the kernel never sees `buf`), so each
    /// read costs one copy. Unread staged bytes are served first. A staged write in flight is
    /// waited for first.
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
                    let mut buf = inner.take_buf();
                    if !buf.is_empty() || dst.is_empty() {
                        let n = buf.copy_to(dst);
                        inner.state = State::Idle(Some(buf));
                        return Poll::Ready(Ok(n));
                    }
                    let want = cmp::min(dst.len(), max_buf_size);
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
                Some(Operation::Write(Ok(())) | Operation::Seek(_) | Operation::Other) => {}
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
        let mut buf = inner.take_buf();
        if !buf.is_empty() {
            let n = buf.discard_read();
            if let Err(e) = lseek(fd, SeekFrom::Current(n)) {
                inner.state = State::Idle(Some(buf));
                return Poll::Ready(Err(e));
            }
        }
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
        let mut extra = None;
        if !buf.is_empty() {
            let n = buf.discard_read();
            if let SeekFrom::Current(off) = &mut pos {
                match off.checked_add(n) {
                    Some(o) => *off = o,
                    None => extra = Some(SeekFrom::Current(n)),
                }
            }
        }
        let res = match extra {
            Some(extra) => lseek(&fd, extra).and_then(|_| lseek(&fd, pos)),
            None => lseek(&fd, pos),
        };
        inner.state = State::Busy(Completion::done(Operation::Seek(res), buf));
        Ok(())
    }

    /// Waits for the staged op in flight and returns the cursor position of the last seek
    /// (tokio's `AsyncSeek::poll_complete`).
    pub fn poll_complete(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        let inner = self.inner_mut();
        loop {
            match std::task::ready!(inner.poll_op(cx)) {
                None => return Poll::Ready(Ok(inner.pos)),
                Some(Operation::Seek(res)) => return Poll::Ready(res),
                Some(Operation::Write(Err(e))) => inner.last_write_err = Some(e.kind()),
                Some(_) => {}
            }
        }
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
        let (guard, n) = poll_fn(|cx| {
            let mut inner = self.lock_inner();
            std::task::ready!(inner.poll_complete_inflight(cx));
            let mut buf = inner.take_buf();
            let n = buf.discard_read();
            let c = Completion::new();
            inner.state = State::Busy(c.clone());
            // The guard gives the buffer back to the state (and frees the state) when the
            // closure ends or is dropped unrun.
            Poll::Ready((CompleteOnDrop::new(c, Kind::Other, Some(buf)), n))
        })
        .await;
        let fd = self.fd.clone();
        let size = i64::try_from(size).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput));
        crate::fs::asyncify(move || {
            let _guard = guard;
            let size = size?;
            if n != 0 {
                lseek(&fd, SeekFrom::Current(n))?;
            }
            if fd.is_direct() {
                return Err(direct_only_error());
            }
            // SAFETY: plain syscall on an fd the `SharedFd` moved into this closure keeps open.
            if unsafe { libc::ftruncate64(fd.raw_fd(), size) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        })
        .await
    }

    /// Sets the largest staged read or write (default 2 MiB, as tokio).
    pub fn set_max_buf_size(&mut self, max_buf_size: usize) {
        self.max_buf_size = max_buf_size;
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
