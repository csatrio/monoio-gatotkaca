//! Cached readiness of a socket, fed by multishot `IORING_OP_POLL_ADD`.
//!
//! This is the readiness mode under the borrowed-buffer APIs (`poll_read_ready` +
//! [`try_recv_uninit`](super::shared_fd::SharedFd::try_recv_uninit) etc.): wait until the
//! kernel reports an event, then make the syscall on the caller's own memory. No io_uring op
//! ever holds a borrowed buffer, so dropping the caller's future at any point is sound.
//!
//! # Model (tokio's `ScheduledIo`, single-threaded)
//!
//! - One cached [`Ready`] set per file. It starts as `READABLE | WRITABLE`: the first read
//!   or write is tried before anything is armed (a spurious `WouldBlock` costs one syscall; an
//!   armed poll would cost a ring round trip even when data is already there).
//! - One multishot poll per direction, armed lazily: only when a direction is polled while
//!   its bits are clear. It then stays armed for the life of the file; each wakeup of the
//!   socket posts a CQE with the `poll(2)` mask, which the driver queues in the op slot,
//!   merged into one ([`MultishotOp::set_coalesce`]), and wakes the op's waker.
//! - `poll_ready` folds the queued masks into the cached set and returns the bits of its
//!   direction; [`clear`](ScheduledIo::clear) drops bits after the caller saw `WouldBlock`.
//!   A CQE that arrives between the fold and the clear stays queued and is folded on the next
//!   poll, so no event is lost (at worst one spurious wakeup, as in tokio).
//! - The kernel may end a multishot poll (final CQE without `F_MORE`, e.g. on CQ overflow or
//!   a cancel); the next poll of that direction with clear bits arms a new one. On a kernel
//!   without multishot poll (< 5.13) every poll is single-shot and is re-armed this way.
//! - One waker per direction (the op slot's): a reader and a writer (split halves) can wait at
//!   the same time; two tasks polling the same direction is last-poller-wins, as with tokio's
//!   `poll_read_ready`.
//!
//! # Lifetime
//!
//! The state lives in the `SharedFd`'s shared `Inner` and the ops name the file by fd/slot
//! only (no `SharedFd` clone, which would be a reference cycle). Before the fd is closed or
//! handed out (`try_unwrap`) the state is [`shutdown`](ScheduledIo::shutdown): dropping the
//! ops pushes their `AsyncCancel` ahead of the close, and the kernel holds its own file
//! reference until each poll has ended.
//!
//! Thread safety: everything is `!Send` (`Rc` driver handle, `Cell`s), like `SharedFd` today.
//! E1 (`Arc` `SharedFd`) moves this to atomics plus re-arming on the polling core.

use std::{
    cell::{Cell, UnsafeCell},
    io,
    task::{Context, Poll},
};

use super::{
    op::{multishot::MultishotOp, poll::PollMulti},
    shared_fd::FdRef,
};
use crate::io::Ready;

/// A direction of a socket's readiness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Read,
    Write,
}

impl Direction {
    /// The cached bits this direction reports.
    #[inline]
    fn mask(self) -> Ready {
        match self {
            Direction::Read => Ready::READ_MASK,
            Direction::Write => Ready::WRITE_MASK,
        }
    }

    /// The `poll(2)` events its poll asks for (`POLLERR` and `POLLHUP` are always reported).
    #[inline]
    fn poll_events(self) -> u32 {
        match self {
            Direction::Read => (libc::POLLIN | libc::POLLRDHUP) as u32,
            Direction::Write => libc::POLLOUT as u32,
        }
    }
}

/// Readiness state of one file. See the module docs.
pub(crate) struct ScheduledIo {
    ready: Cell<Ready>,
    // Touched only inside `poll_ready` / `shutdown`, which never re-enter each other: the
    // driver calls they make (submit, poll, drop of an op) never call back into a
    // `ScheduledIo` (CQEs only wake wakers; dropped poll ops hold no `SharedFd`).
    read: UnsafeCell<Option<MultishotOp<PollMulti>>>,
    write: UnsafeCell<Option<MultishotOp<PollMulti>>>,
}

impl ScheduledIo {
    pub(crate) fn new() -> Self {
        Self {
            ready: Cell::new(Ready::READABLE | Ready::WRITABLE),
            read: UnsafeCell::new(None),
            write: UnsafeCell::new(None),
        }
    }

    #[inline]
    fn slot(&self, dir: Direction) -> *mut Option<MultishotOp<PollMulti>> {
        match dir {
            Direction::Read => self.read.get(),
            Direction::Write => self.write.get(),
        }
    }

    /// `Ready` with the bits of `dir` that are set (never empty), or `Pending` with the task's
    /// waker registered on the direction's poll. `Err` if the poll could not be armed (SQ
    /// full) or the kernel ended it with an error other than `ECANCELED`; the next call arms
    /// a new one.
    ///
    /// Must be called on the runtime thread that owns the file (it may submit to the current
    /// ring).
    pub(crate) fn poll_ready(
        &self,
        fd: FdRef,
        dir: Direction,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Ready>> {
        // SAFETY: the only `&mut` to the slot; see the field docs for why nothing re-enters.
        let slot = unsafe { &mut *self.slot(dir) };
        let mut error = None;
        loop {
            if let Some(op) = slot.as_mut() {
                // Fold every queued event; ends with `Pending` (waker registered) or with the
                // op finished.
                loop {
                    match op.poll_next(cx) {
                        Poll::Ready(Some(cqe)) => {
                            let res = cqe.res();
                            if res >= 0 {
                                self.ready
                                    .set(self.ready.get() | Ready::from_poll_mask(res as u32));
                            } else if res != -libc::ECANCELED {
                                error = Some(io::Error::from_raw_os_error(-res));
                            }
                        }
                        Poll::Ready(None) => {
                            *slot = None;
                            break;
                        }
                        Poll::Pending => break,
                    }
                }
            }

            let ready = self.ready.get() & dir.mask();
            if !ready.is_empty() {
                return Poll::Ready(Ok(ready));
            }
            if let Some(e) = error {
                return Poll::Ready(Err(e));
            }
            if slot.is_some() {
                // Armed, waker registered by the `Pending` above.
                return Poll::Pending;
            }
            // Arm, then poll it once to register the waker (its CQE cannot be there yet).
            let op =
                MultishotOp::submit(PollMulti::new(fd, dir.poll_events())).map_err(|(e, _)| e)?;
            op.set_coalesce();
            *slot = Some(op);
        }
    }

    /// Clear the bits of `ready`, except the sticky `READ_CLOSED` / `WRITE_CLOSED`. Pass what
    /// [`poll_ready`](Self::poll_ready) returned, after the syscall said `WouldBlock`.
    #[inline]
    pub(crate) fn clear(&self, ready: Ready) {
        let clear = ready - (Ready::READ_CLOSED | Ready::WRITE_CLOSED);
        self.ready.set(self.ready.get() - clear);
    }

    /// Drop both polls (each pushes an `AsyncCancel` if still armed). Call before the file is
    /// closed or its fd handed out. The cached readiness is kept; a later poll re-arms.
    pub(crate) fn shutdown(&mut self) {
        *self.read.get_mut() = None;
        *self.write.get_mut() = None;
    }
}

impl Default for ScheduledIo {
    fn default() -> Self {
        Self::new()
    }
}
