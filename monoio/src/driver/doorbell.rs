//! Doorbells: wake a task on a ring from another ring with one `IORING_OP_MSG_RING`.
//!
//! The receiving side registers a bell on its ring. A sender on any ring thread queues a
//! `MSG_RING` whose target `user_data` names the bell; the target's tick wakes the bell's task.
//! On the receiver's own ring the bell is rung directly. The sender's own completion of the
//! `MSG_RING` comes back to its ring: on failure the caller's fallback (an eventfd write) runs.
//! A thread without a ring rings with `IORING_REGISTER_SEND_MSG_RING` (Linux 6.13+,
//! [`ring_remote`]), except on `DEFER_TASKRUN` receivers.

use std::{
    os::fd::{AsRawFd, OwnedFd, RawFd},
    rc::Rc,
    task::{Context, Poll, Waker},
};

use io_uring::{opcode, types};

use crate::utils::gk_rc::GkRefCounted;

use super::{
    msg_ring::{RingHandle, Wake},
    uring::UringInner,
    Inner, CURRENT,
};

/// `user_data` prefix of a bell message on the target ring (low 32 bits: the bell slot).
pub(crate) const BELL_PREFIX: u64 = 0b1101 << 60;
/// `user_data` prefix of the sender's own `MSG_RING` completion (low 32 bits: pending slot).
pub(crate) const BELL_SRC_PREFIX: u64 = 0b1110 << 60;
const SLOT_MASK: u64 = u32::MAX as u64;

/// Bells of one ring, and the bell messages it sent that haven't completed yet.
#[derive(Default)]
pub(crate) struct Doorbells {
    bells: Vec<Bell>,
    free_bells: Vec<u32>,
    pending: Vec<Option<PendingBell>>,
    free_pending: Vec<u32>,
}

#[derive(Default)]
struct Bell {
    live: bool,
    rung: bool,
    waker: Option<Waker>,
}

/// Kept until the sender's `MSG_RING` completes: the target ring fd stays open, and on failure
/// the channel's fallback wakeup (eventfd or futex) runs instead.
struct PendingBell {
    _target: RingHandle,
    fallback: GkRefCounted<Wake>,
}

impl Doorbells {
    /// Register a bell. Called under the driver's borrow of its state: a waker left in the
    /// reused slot (none is: `unregister` and `take_wakers` empty it) is handed out, for the
    /// caller to drop once that borrow ended (#1479).
    #[must_use]
    fn register(&mut self) -> (u32, Option<Waker>) {
        let slot = match self.free_bells.pop() {
            Some(slot) => slot,
            None => {
                self.bells.push(Bell::default());
                (self.bells.len() - 1) as u32
            }
        };
        let old = std::mem::replace(
            &mut self.bells[slot as usize],
            Bell {
                live: true,
                ..Bell::default()
            },
        );
        (slot, old.waker)
    }

    /// Free the bell at `slot`, handing its waker out: called under the driver's borrow of its
    /// state, so the caller drops it once that borrow ended (a waker's drop is code outside the
    /// driver, which may call back into it, #1479).
    #[must_use]
    fn unregister(&mut self, slot: u32) -> Option<Waker> {
        let bell = self.bells.get_mut(slot as usize)?;
        let old = std::mem::take(bell);
        self.free_bells.push(slot);
        old.waker
    }

    /// `Ready` once the bell rang since the last `Ready`; otherwise the bell keeps `cx`'s waker.
    /// Called under the driver's borrow of its state: a waker this replaces is moved to `retired`,
    /// for the caller to drop once that borrow ended (#1479). Cloning `cx`'s waker is a vtable
    /// call under the borrow, as in `UringInner::poll_op`.
    fn poll(&mut self, slot: u32, cx: &mut Context<'_>, retired: &mut Option<Waker>) -> Poll<()> {
        let bell = &mut self.bells[slot as usize];
        if std::mem::take(&mut bell.rung) {
            return Poll::Ready(());
        }
        match &mut bell.waker {
            Some(w) if w.will_wake(cx.waker()) => {}
            w => *retired = w.replace(cx.waker().clone()),
        }
        Poll::Pending
    }

    /// Ring the bell at `slot`, handing its waker out: called under the driver's borrow of its
    /// state, so the caller wakes it once that borrow ended (a waker is code outside the driver,
    /// which may call back into it, #1467). A stale message for a freed (or reused) slot is a
    /// spurious wakeup at most; bell users re-check their state.
    #[must_use]
    fn ring_take(&mut self, slot: u32) -> Option<Waker> {
        let bell = self.bells.get_mut(slot as usize)?;
        if !bell.live {
            return None;
        }
        bell.rung = true;
        bell.waker.take()
    }

    /// Take the wakers of all bells without waking them (the driver's shutdown: a later ring
    /// marks the bell rung and wakes nobody).
    pub(crate) fn take_wakers(&mut self, out: &mut Vec<Waker>) {
        out.extend(self.bells.iter_mut().filter_map(|bell| bell.waker.take()));
    }

    /// Route a CQE with a bell prefix. Called from the tick, under the driver's borrow of its
    /// state: the waker of a rung bell is handed out, for the driver to wake after that borrow.
    #[must_use]
    pub(crate) fn complete(&mut self, user_data: u64, res: i32) -> Option<Waker> {
        let slot = (user_data & SLOT_MASK) as u32;
        if user_data & !SLOT_MASK == BELL_PREFIX {
            return self.ring_take(slot);
        }
        if let Some(pending) = self.pending.get_mut(slot as usize).and_then(Option::take) {
            self.free_pending.push(slot);
            if res < 0 {
                pending.fallback.signal_fallback();
            }
        }
        None
    }

    fn add_pending(&mut self, pending: PendingBell) -> u32 {
        match self.free_pending.pop() {
            Some(slot) => {
                self.pending[slot as usize] = Some(pending);
                slot
            }
            None => {
                self.pending.push(Some(pending));
                (self.pending.len() - 1) as u32
            }
        }
    }

    fn remove_pending(&mut self, slot: u32) {
        self.pending[slot as usize] = None;
        self.free_pending.push(slot);
    }
}

/// Write 1 to an eventfd. It can't fail for a blocking eventfd far from overflow; a failure
/// would only delay a wakeup.
pub(crate) fn write_eventfd(efd: &OwnedFd) {
    let one = 1u64;
    // SAFETY: writes 8 bytes from a live u64.
    unsafe {
        libc::write(
            efd.as_raw_fd(),
            &one as *const u64 as *const libc::c_void,
            8,
        )
    };
}

/// Where to ring a bell from another thread.
#[derive(Clone, Debug)]
pub(crate) struct BellAddr {
    ring: RingHandle,
    /// Identity of the receiver's ring, to ring it directly from its own thread.
    ring_id: usize,
    slot: u32,
    /// The receiver's ring is `DEFER_TASKRUN`: a remote `MSG_RING` reaches it through task work
    /// and raised the 99.9th percentile four- to sixfold there, so plain threads don't use it.
    defer: bool,
}

/// A bell registered on the current ring, owned by the waiting side (`!Send`).
pub(crate) struct Doorbell {
    driver: Inner,
    addr: BellAddr,
}

impl BellAddr {
    /// Whether the bell's ring is `DEFER_TASKRUN`.
    pub(crate) fn is_defer(&self) -> bool {
        self.defer
    }
}

impl Doorbell {
    /// Register a bell on the current runtime's ring.
    ///
    /// # Panics
    /// Panics outside of a monoio runtime.
    pub(crate) fn register() -> std::io::Result<Self> {
        let ring = super::msg_ring::ring_handle()?;
        CURRENT.with(|inner| {
            let ((slot, old), defer) = {
                // SAFETY: called from task code, never from inside the driver, so no other
                // reference into its state is alive. The borrow ends with this block: nothing under
                // it calls out of the driver (a waker left in the slot is dropped after it).
                let mut uring = unsafe { UringInner::borrow_mut(&inner.0) };
                (uring.doorbells.register(), uring.is_defer_taskrun())
            };
            drop(old);
            Ok(Self {
                driver: inner.clone(),
                addr: BellAddr {
                    ring,
                    ring_id: ring_id(inner),
                    slot,
                    defer,
                },
            })
        })
    }

    pub(crate) fn addr(&self) -> &BellAddr {
        &self.addr
    }

    /// `Ready` once the bell rang since the last `Ready`.
    pub(crate) fn poll(&self, cx: &mut Context<'_>) -> Poll<()> {
        // A waker the bell replaces, dropped after the borrow (declared first: dropped last).
        let mut retired = None;
        // SAFETY: called from task code (a future's `poll`), never from inside the driver, so no
        // other reference into its state is alive. Under the borrow only `cx`'s waker is cloned
        // (a vtable call, as in `UringInner::poll_op`); a waker it replaces is moved to `retired`
        // and dropped after the borrow (#1479).
        let mut uring = unsafe { UringInner::borrow_mut(&self.driver.0) };
        let res = uring.doorbells.poll(self.addr.slot, cx, &mut retired);
        drop(uring);
        drop(retired);
        res
    }

    /// Whether this bell lives on the current runtime's ring.
    pub(crate) fn is_current(&self) -> bool {
        CURRENT.is_set() && CURRENT.with(|inner| ring_id(inner) == self.addr.ring_id)
    }
}

impl Drop for Doorbell {
    fn drop(&mut self) {
        let waker = {
            // SAFETY: the bell is `!Send`, and it is never dropped while the driver borrows its
            // state: from task code, or from where the driver drops what it holds (a hook, op
            // data), which it does after its borrow (#1467). So no other reference into its state
            // is alive. The borrow ends with this block: the bell's waker is only taken under it
            // and dropped after it (#1479).
            let mut uring = unsafe { UringInner::borrow_mut(&self.driver.0) };
            uring.doorbells.unregister(self.addr.slot)
        };
        drop(waker);
    }
}

fn ring_id(inner: &Inner) -> usize {
    Rc::as_ptr(&inner.0) as usize
}

/// Ring `addr` from the current thread through its ring: directly if it is the bell's ring,
/// otherwise with a `MSG_RING` submitted on the next tick (`fallback` is written if that
/// fails). Returns `false` if not on a ring thread or the SQ stays full: the caller then
/// writes `fallback` itself.
pub(crate) fn ring_from_current(addr: &BellAddr, fallback: &GkRefCounted<Wake>) -> bool {
    if !CURRENT.is_set() {
        return false;
    }
    CURRENT.with(|inner| {
        if ring_id(inner) == addr.ring_id {
            let waker = {
                // SAFETY: called from task code (a channel send), never from inside the driver,
                // so no other reference into its state is alive. The borrow ends with this block:
                // the bell's waker is only taken under it and woken after it (#1467).
                let mut uring = unsafe { UringInner::borrow_mut(&inner.0) };
                uring.doorbells.ring_take(addr.slot)
            };
            if let Some(waker) = waker {
                waker.wake();
            }
            return true;
        }
        let sent = {
            // SAFETY: as above. Nothing under the borrow runs code outside the driver: a reap in
            // `reserve_sqe` leaves its wakers, discards and dropped slots to `run_deferred`,
            // called below once the borrow ended (#1467).
            let mut uring = unsafe { UringInner::borrow_mut(&inner.0) };
            push_bell_message(&mut uring, addr, fallback)
        };
        UringInner::run_deferred(&inner.0);
        sent
    })
}

/// The `MSG_RING` of [`ring_from_current`] to another ring, pushed into the current ring's SQ.
/// `false` if the SQ stays full or the push fails.
fn push_bell_message(
    uring: &mut UringInner,
    addr: &BellAddr,
    fallback: &GkRefCounted<Wake>,
) -> bool {
    if uring.reserve_sqe().is_err() {
        return false;
    }
    let pending = uring.doorbells.add_pending(PendingBell {
        _target: addr.ring.clone(),
        fallback: fallback.clone(),
    });
    let sqe = opcode::MsgRingData::new(
        types::Fd(addr.ring.as_raw_fd()),
        0,
        BELL_PREFIX | addr.slot as u64,
        None,
    )
    .build()
    .user_data(BELL_SRC_PREFIX | pending as u64);
    // SAFETY: the SQE points to no memory; the target fd stays open in `PendingBell`.
    if unsafe { uring.uring.submission().push(&sqe) }.is_err() {
        uring.doorbells.remove_pending(pending);
        return false;
    }
    true
}

/// Ring `addr` from a thread without a ring (or another runtime's), with one
/// `IORING_REGISTER_SEND_MSG_RING` call (Linux 6.13+): the bell's CQE lands straight in the
/// receiver's CQ, so the receiver skips the eventfd poll, the read retried through task work
/// and its re-arm. `false` on a `DEFER_TASKRUN` receiver, an older kernel or a failure: the
/// caller falls back.
pub(crate) fn ring_remote(addr: &BellAddr) -> bool {
    !addr.defer && send_msg_ring(addr.ring.as_raw_fd(), BELL_PREFIX | addr.slot as u64)
}

/// `IORING_REGISTER_SEND_MSG_RING`: run one `MSG_RING` SQE without a source ring.
const REGISTER_SEND_MSG_RING: libc::c_uint = 31;

/// Post a CQE with `user_data` (res 0) into the ring behind `ring_fd` from any thread, with
/// `IORING_REGISTER_SEND_MSG_RING` (Linux 6.13+). `false`: the kernel lacks the call (see
/// [`kernel_support`](super::kernel::kernel_support)) or it failed; the caller falls back. The
/// caller keeps `ring_fd` open during the call.
pub(crate) fn send_msg_ring(ring_fd: RawFd, user_data: u64) -> bool {
    super::kernel::has_send_msg_ring() && send_msg_ring_raw(ring_fd, user_data)
}

/// The call itself, without the support check.
pub(crate) fn send_msg_ring_raw(ring_fd: RawFd, user_data: u64) -> bool {
    let sqe = io_uring::opcode::MsgRingData::new(io_uring::types::Fd(ring_fd), 0, user_data, None)
        .build();
    // SAFETY: `sqe` is a valid, initialised SQE (`squeue::Entry` is `repr(C)` around
    // `io_uring_sqe`), read by the kernel during the call; the caller keeps the fd open.
    let ret = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            -1,
            REGISTER_SEND_MSG_RING,
            &sqe as *const io_uring::squeue::Entry,
            1,
        )
    };
    ret >= 0
}
