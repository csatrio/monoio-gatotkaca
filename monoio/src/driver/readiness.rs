//! Cached readiness of a socket, fed by multishot `IORING_OP_POLL_ADD`.
//!
//! This is the readiness mode under the borrowed-buffer APIs (`poll_read_ready` +
//! [`try_recv_uninit`](super::shared_fd::SharedFd::try_recv_uninit) etc.): wait until the
//! kernel reports an event, then make the syscall on the caller's own memory. No io_uring op
//! ever holds a borrowed buffer, so dropping the caller's future at any point is sound.
//!
//! # Model (tokio's `ScheduledIo`)
//!
//! - One cached [`Ready`] set per file. It starts as `READABLE | WRITABLE`: the first read
//!   or write is tried before anything is armed (a spurious `WouldBlock` costs one syscall; an
//!   armed poll would cost a ring round trip even when data is already there).
//! - One multishot poll per direction, armed lazily: only when a direction is polled while
//!   its bits are clear. It then stays armed for the life of the file; each wakeup of the
//!   socket posts a CQE with the `poll(2)` mask, which the driver queues in the op slot,
//!   merged into one (`MultishotOp::set_coalesce`), and wakes the op's waker.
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
//! ops pushes their `AsyncCancel` (on the current ring: ahead of the close), and the kernel
//! holds its own file reference until each poll has ended. A poll armed on another thread's
//! ring is cancelled when that runtime runs the release posted to it; until then the kernel
//! keeps the socket open (no FIN to the peer), although its fd is already closed. A ring can
//! only cancel its own ops, so this cannot be done from the closing thread.
//!
//! # Threads
//!
//! The state is `Send + Sync` (a socket may move to another runtime thread, and its halves may
//! be polled from two). The cached set is an atomic; each direction's poll is a
//! [`DetachedMulti`] (ring id, slot index, data: no driver `Rc`) behind a small lock, so two
//! threads polling the same direction take turns. A poll is only ever driven on the ring it
//! was armed on. When a direction is polled on another ring, the old poll is released on its
//! own ring (posted there if it is another thread's, see `driver::ring`) and a new one is
//! armed on the polling ring: the kernel reports the current state at once on arming, so no
//! event is lost. Shutdown releases the polls the same way, from whichever thread drops the
//! file.

use std::{
    io,
    sync::atomic::{AtomicU8, Ordering},
    task::{Context, Poll},
};

use super::{
    op::{multishot::DetachedMulti, poll::PollMulti},
    shared_fd::FdRef,
};
use crate::{io::Ready, utils::spin_lock::SpinLock};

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
    ready: AtomicU8,
    read: SpinLock<Option<DetachedMulti<PollMulti>>>,
    write: SpinLock<Option<DetachedMulti<PollMulti>>>,
}

impl ScheduledIo {
    pub(crate) fn new() -> Self {
        Self {
            ready: AtomicU8::new((Ready::READABLE | Ready::WRITABLE).as_u8()),
            read: SpinLock::new(None),
            write: SpinLock::new(None),
        }
    }

    #[inline]
    fn slot(&self, dir: Direction) -> &SpinLock<Option<DetachedMulti<PollMulti>>> {
        match dir {
            Direction::Read => &self.read,
            Direction::Write => &self.write,
        }
    }

    /// The cached set.
    #[inline]
    fn cached(&self) -> Ready {
        Ready::from_u8(self.ready.load(Ordering::Acquire))
    }

    /// `Ready` with the bits of `dir` that are set (never empty), or `Pending` with the task's
    /// waker registered on the direction's poll. `Err` if the poll could not be armed (SQ
    /// full) or the kernel ended it with an error other than `ECANCELED`; the next call arms
    /// a new one.
    ///
    /// Must be called inside a runtime: a poll is armed on the current ring (and one armed on
    /// another ring is moved here).
    pub(crate) fn poll_ready(
        &self,
        fd: FdRef,
        dir: Direction,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Ready>> {
        // Bits already set: nothing to wait for (the queued events are folded by a later poll).
        let ready = self.cached() & dir.mask();
        if !ready.is_empty() {
            return Poll::Ready(Ok(ready));
        }

        // A poll armed on another ring is released after the lock (declared first, dropped
        // last): its release may post to that ring's thread, which is no work for a spin lock.
        let mut _stale = None;
        let mut slot = self.slot(dir).lock();
        let mut error = None;
        loop {
            if let Some(op) = slot.as_mut() {
                // Fold every queued event; ends with `Pending` (waker registered) or with the
                // op finished. `None`: the poll is armed on another ring.
                let finished = op.with_current(|op| loop {
                    match op.poll_next(cx) {
                        Poll::Ready(Some(cqe)) => {
                            let res = cqe.res();
                            if res >= 0 {
                                let bits = Ready::from_poll_mask(res as u32).as_u8();
                                self.ready.fetch_or(bits, Ordering::AcqRel);
                            } else if res != -libc::ECANCELED {
                                error = Some(io::Error::from_raw_os_error(-res));
                            }
                        }
                        Poll::Ready(None) => break true,
                        Poll::Pending => break false,
                    }
                });
                match finished {
                    Some(false) => {}
                    // Finished: the slot is free.
                    Some(true) => *slot = None,
                    // Armed on another ring: released there once this lock is dropped (never
                    // re-entering it), and a new one is armed below.
                    None => _stale = slot.take(),
                }
            }

            let ready = self.cached() & dir.mask();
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
            let mut op =
                DetachedMulti::submit(PollMulti::new(fd, dir.poll_events())).map_err(|(e, _)| e)?;
            op.with_current(|op| op.set_coalesce());
            *slot = Some(op);
        }
    }

    /// Clear the bits of `ready`, except the sticky `READ_CLOSED` / `WRITE_CLOSED`. Pass what
    /// [`poll_ready`](Self::poll_ready) returned, after the syscall said `WouldBlock`.
    #[inline]
    pub(crate) fn clear(&self, ready: Ready) {
        let clear = ready - (Ready::READ_CLOSED | Ready::WRITE_CLOSED);
        self.ready.fetch_and(!clear.as_u8(), Ordering::AcqRel);
    }

    /// Drop both polls (each is released on its ring, which pushes an `AsyncCancel` if it is
    /// still armed). Call before the file is closed or its fd handed out. The cached readiness
    /// is kept; a later poll re-arms.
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
