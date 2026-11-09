//! Multishot accept (`IORING_ACCEPT_MULTISHOT`, Linux 5.19+).

use std::{
    cell::Cell,
    io,
    sync::Mutex,
    task::{Context, Poll},
};

use io_uring::opcode;

use super::{multishot::DetachedMulti, OpAble, OpKind};
use crate::driver::{
    fixed_files::{FileTable, FixedSlot},
    raw::Cqe,
    ring::{self, RingId},
    shared_fd::sqe_fd,
    shared_fd::SharedFd,
};

/// Multishot accept on a listening socket: one CQE per accepted connection.
pub(crate) struct AcceptMulti {
    fd: SharedFd,
    /// `SOCK_*` flags for every new socket (`accept4`).
    flags: libc::c_int,
    /// Direct accept: every socket goes into a slot the kernel allocates in the table of this
    /// ring (`IORING_FILE_INDEX_ALLOC`, within the kernel range of the table).
    direct: Option<RingId>,
}

impl AcceptMulti {
    /// The same accept, to arm on the current ring: a direct accept takes this ring's table.
    fn for_current_ring(&self) -> io::Result<Self> {
        Ok(Self {
            fd: self.fd.clone(),
            flags: self.flags,
            direct: match self.direct {
                Some(_) => Some(direct_table()?.ring()),
                None => None,
            },
        })
    }
}

/// The current ring's table, if it can take kernel-allocated slots.
fn direct_table() -> io::Result<std::rc::Rc<FileTable>> {
    let table = FileTable::current_or_err()?;
    if !table.has_kernel_range() {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "multishot direct accept needs kernel-allocated fixed file slots (see \
             RuntimeBuilder::with_fixed_files_kernel_alloc)",
        ));
    }
    Ok(table)
}

impl OpAble for AcceptMulti {
    const KIND: OpKind = OpKind::Multishot;

    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        let direct = self.direct.is_some();
        sqe_fd!(self.fd, |fd| opcode::AcceptMulti::new(fd)
            .flags(self.flags)
            .allocate_file_index(direct)
            .build())
    }

    fn discard_cqe(&mut self, cqe: Cqe) {
        // An accepted connection nobody takes: close it.
        if cqe.res() >= 0 {
            match self.direct {
                // A slot the kernel allocated: clear it (a register syscall, not the driver).
                // The driver of the table's ring runs this, on its thread.
                Some(ring) => {
                    if let Some(table) = FileTable::of_ring(ring) {
                        let _ = table.update_sync(cqe.res() as u32, -1);
                    }
                }
                // SAFETY: the kernel handed us this new fd, nothing else owns it.
                None => unsafe {
                    libc::close(cqe.res());
                },
            }
        }
    }
}

/// The accept loop shared by the TCP and Unix listeners: yields the accepted fds.
///
/// Re-arms itself when the kernel ends the multishot after a connection without an error (it
/// does so when it can't post another CQE, e.g. on a full CQ): the next poll submits a new
/// multishot accept, so the caller sees one uninterrupted stream. An error ends it (yielded
/// once, then `None`); so does a cancel.
///
/// The op is held detached (`Send`): polled on another ring than the one it was armed on (the
/// listener moved to another runtime thread), the old accept is released on its ring, which
/// closes the connections it had queued, and a new one is armed on the polling ring.
pub(crate) struct AcceptMultiOp {
    // `None` once a re-arm failed to submit.
    op: Option<DetachedMulti<AcceptMulti>>,
    // The kernel ended the multishot after a connection: submit it again on the next poll.
    rearm: Cell<bool>,
    // `cancel` was called: never re-arm.
    cancelled: Cell<bool>,
    // An error `poll_batch` met after it had taken connections: returned by the next poll.
    pending_err: Option<io::Error>,
}

impl AcceptMultiOp {
    fn from_op(op: DetachedMulti<AcceptMulti>) -> Self {
        Self {
            op: Some(op),
            rearm: Cell::new(false),
            cancelled: Cell::new(false),
            pending_err: None,
        }
    }

    /// Start a multishot accept on `fd`, with `SOCK_*` `flags` for the new sockets.
    pub(crate) fn new(fd: &SharedFd, flags: libc::c_int) -> io::Result<Self> {
        let data = AcceptMulti {
            fd: fd.clone(),
            flags,
            direct: None,
        };
        DetachedMulti::submit(data)
            .map(Self::from_op)
            .map_err(|(e, _)| e)
    }

    /// Start a multishot direct accept on `fd`: the sockets go into kernel-allocated slots of
    /// the current ring's fixed file table. Needs the table's kernel range
    /// (`RuntimeBuilder::with_fixed_files_kernel_alloc`), else `Unsupported`. `SOCK_CLOEXEC` is
    /// dropped from `flags` (the kernel rejects it for direct descriptors).
    pub(crate) fn new_direct(fd: &SharedFd, flags: libc::c_int) -> io::Result<Self> {
        let table = direct_table()?;
        let data = AcceptMulti {
            fd: fd.clone(),
            flags: flags & !libc::SOCK_CLOEXEC,
            direct: Some(table.ring()),
        };
        DetachedMulti::submit(data)
            .map(Self::from_op)
            .map_err(|(e, _)| e)
    }

    /// The `SOCK_*` flags set on every accepted socket.
    pub(crate) fn flags(&self) -> Option<libc::c_int> {
        self.op.as_ref().and_then(|op| op.data()).map(|d| d.flags)
    }

    /// Next accepted fd, owned by the caller. An error ends the accept loop when the kernel
    /// ends the multishot (it does for most errors); `-ECANCELED` after a cancel ends it
    /// silently with `None`. A connection without `F_MORE` makes the next poll re-arm.
    pub(crate) fn poll_next_fd(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<SharedFd>>> {
        if let Some(e) = self.pending_err.take() {
            return Poll::Ready(Some(Err(e)));
        }
        if self
            .op
            .as_ref()
            .is_some_and(|op| op.ring() != ring::current_ring())
        {
            // Armed on another ring: release it there (dropped), arm the same accept here.
            let old = self.op.take().unwrap();
            self.rearm.set(false);
            if self.cancelled.get() {
                return Poll::Ready(None);
            }
            let data = match old.data().map(AcceptMulti::for_current_ring) {
                Some(Ok(data)) => data,
                Some(Err(e)) => return Poll::Ready(Some(Err(e))),
                None => return Poll::Ready(None),
            };
            drop(old);
            match DetachedMulti::submit(data) {
                Ok(op) => self.op = Some(op),
                Err((e, _)) => return Poll::Ready(Some(Err(e))),
            }
        }
        if self.rearm.replace(false) {
            let Some(op) = self.op.take() else {
                return Poll::Ready(None);
            };
            // The final CQE was taken, so the data is free.
            let Ok(data) = op.into_data() else {
                unreachable!("re-arm before the final CQE")
            };
            match DetachedMulti::submit(data) {
                Ok(op) => self.op = Some(op),
                Err((e, _)) => return Poll::Ready(Some(Err(e))),
            }
        }
        let Some(op) = self.op.as_mut() else {
            return Poll::Ready(None);
        };
        // The op is on the current ring (moved here above).
        let Some(next) = op.with_current(|op| op.poll_next(cx)) else {
            return Poll::Ready(None);
        };
        let Some(cqe) = ready!(next) else {
            return Poll::Ready(None);
        };
        Poll::Ready(match cqe.result() {
            Ok(res) => {
                if !cqe.more() && !self.cancelled.get() {
                    self.rearm.set(true);
                }
                match op.data().and_then(|d| d.direct) {
                    // A direct accept: `res` is the slot the kernel picked, now ours.
                    Some(ring) => {
                        if let Some(table) = FileTable::of_ring(ring) {
                            table.adopt_kernel_slot();
                        }
                        Some(Ok(SharedFd::new_direct(FixedSlot { ring, slot: res })))
                    }
                    // `SharedFd::new` takes ownership (it never fails today).
                    None => Some(SharedFd::new(res as _)),
                }
            }
            Err(e) if !cqe.more() && e.raw_os_error() == Some(libc::ECANCELED) => None,
            Err(e) => Some(Err(e)),
        })
    }

    /// Wait for at least one connection, then take every connection already queued, up to
    /// `max` (at least 1), in this one poll. `push` gets each fd and returns whether it was kept
    /// (a connection it drops does not count). `Ok(0)` only once the accept ended. An error
    /// after some connections is kept and returned by the next poll.
    pub(crate) fn poll_batch(
        &mut self,
        cx: &mut Context<'_>,
        max: usize,
        mut push: impl FnMut(SharedFd) -> bool,
    ) -> Poll<io::Result<usize>> {
        let max = max.max(1);
        let mut n = 0;
        while n < max {
            match self.poll_next_fd(cx) {
                Poll::Pending if n == 0 => return Poll::Pending,
                Poll::Pending | Poll::Ready(None) => break,
                Poll::Ready(Some(Err(e))) => {
                    if n == 0 {
                        return Poll::Ready(Err(e));
                    }
                    self.pending_err = Some(e);
                    break;
                }
                Poll::Ready(Some(Ok(fd))) => {
                    if push(fd) {
                        n += 1;
                    }
                }
            }
        }
        Poll::Ready(Ok(n))
    }

    /// Stop accepting (AsyncCancel); no re-arm after it.
    pub(crate) fn cancel(&self) {
        self.cancelled.set(true);
        self.rearm.set(false);
        if let Some(op) = &self.op {
            op.cancel()
        }
    }

    /// Whether the accept ended (`poll_next_fd` returns `None` from now on).
    pub(crate) fn is_finished(&self) -> bool {
        if self.rearm.get() || self.pending_err.is_some() {
            return false;
        }
        match &self.op {
            Some(op) => op.is_finished(),
            None => true,
        }
    }
}

/// The multishot accept a listener keeps for `accept_batch`: armed by the first call, kept
/// between calls (connections the kernel accepts in between are queued, not lost), and
/// re-created by the next call after it ended (after an error was returned). `Send + Sync`
/// (with `sync`): a listener may move to another runtime thread, see [`AcceptMultiOp`].
#[derive(Default)]
pub(crate) struct BatchAcceptor {
    state: Mutex<BatchState>,
}

#[derive(Default)]
struct BatchState {
    op: Option<AcceptMultiOp>,
    // A task is in `accept_batch`: others get `ResourceBusy`.
    busy: bool,
}

/// Clears `BatchState::busy` when an `accept` future completes or is dropped.
struct BusyGuard<'a>(&'a BatchAcceptor);

impl Drop for BusyGuard<'_> {
    fn drop(&mut self) {
        self.0.lock().busy = false;
    }
}

impl BatchAcceptor {
    fn lock(&self) -> std::sync::MutexGuard<'_, BatchState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Drop the accept if it ended, which lets go of its handle on the listener's fd; `true` if
    /// no accept is left. An ended accept holds no connection and no error (`is_finished`), and
    /// the next `accept` would replace it anyway, so dropping it changes nothing visible. One
    /// still armed (or with an error to report) is kept: `false`.
    pub(crate) fn release_if_finished(&self) -> bool {
        let mut state = self.lock();
        match &state.op {
            None => true,
            Some(op) if op.is_finished() => {
                state.op = None;
                true
            }
            Some(_) => false,
        }
    }

    /// Accept at least one and up to `max` connections on `fd` (see
    /// `AcceptMultiOp::poll_batch`). Never returns `Ok(0)`.
    pub(crate) async fn accept(
        &self,
        fd: &SharedFd,
        flags: libc::c_int,
        max: usize,
        push: impl FnMut(SharedFd) -> bool,
    ) -> io::Result<usize> {
        self.run(fd, flags, false, max, push).await
    }

    /// Like [`accept`](Self::accept) on a multishot *direct* accept: `push` gets direct-only
    /// fds in kernel-allocated slots of the current ring's fixed file table. Fails like
    /// `AcceptMultiOp::new_direct` without them. Use one acceptor per kind: an armed accept is
    /// never switched to the other.
    pub(crate) async fn accept_direct(
        &self,
        fd: &SharedFd,
        flags: libc::c_int,
        max: usize,
        push: impl FnMut(SharedFd) -> bool,
    ) -> io::Result<usize> {
        // What `new_direct` arms with, so that the flags of later calls compare equal.
        self.run(fd, flags & !libc::SOCK_CLOEXEC, true, max, push)
            .await
    }

    async fn run(
        &self,
        fd: &SharedFd,
        flags: libc::c_int,
        direct: bool,
        max: usize,
        mut push: impl FnMut(SharedFd) -> bool,
    ) -> io::Result<usize> {
        {
            let mut state = self.lock();
            if state.busy {
                return Err(io::Error::new(
                    io::ErrorKind::ResourceBusy,
                    "another task is in accept_batch on this listener",
                ));
            }
            state.busy = true;
        }
        let _guard = BusyGuard(self);
        let mut fresh = false;
        loop {
            {
                let mut state = self.lock();
                match &state.op {
                    Some(armed) if !armed.is_finished() => {
                        if armed.flags() != Some(flags) {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "accept_batch called with other flags than the armed accept",
                            ));
                        }
                    }
                    _ => {
                        state.op = Some(if direct {
                            AcceptMultiOp::new_direct(fd, flags)?
                        } else {
                            AcceptMultiOp::new(fd, flags)?
                        });
                        fresh = true;
                    }
                }
            }
            // The lock is only held within a poll: `busy` keeps other tasks out, and dropping
            // this future leaves the accept armed with its queued connections.
            let res = std::future::poll_fn(|cx| match self.lock().op.as_mut() {
                Some(op) => op.poll_batch(cx, max, &mut push),
                None => Poll::Ready(Ok(0)),
            })
            .await;
            match res {
                // A new accept that ends without a connection or an error: don't spin.
                Ok(0) if fresh => {
                    self.lock().op = None;
                    return Err(io::Error::other("multishot accept ended at once"));
                }
                Ok(0) => self.lock().op = None,
                Ok(n) => return Ok(n),
                Err(e) => {
                    let mut state = self.lock();
                    if state.op.as_ref().is_some_and(|op| op.is_finished()) {
                        state.op = None;
                    }
                    return Err(e);
                }
            }
        }
    }
}
