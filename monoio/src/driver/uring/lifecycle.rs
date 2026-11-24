//! Uring state lifecycle.
//! Partly borrow from tokio-uring.
//!
//! Every slab entry tracks one operation. Single and zero-copy ops resolve to one result
//! ([`Lifecycle::Completed`]); multishot ops queue their CQEs ([`MultiState`]). No CQE the kernel
//! posts can make these state machines panic: unexpected ones are dropped (closing an fd they
//! carry) and logged under the `debug` feature.
//!
//! Zero-copy sends can also be driven in two steps (`SendZcFuture`, then `ZcPending`): the send
//! result is handed out with the first CQE ([`Ref::poll_zc_first`]) while the slot (and the op
//! data with the buffer) stays until the notification CQE ([`Ref::poll_zc_notif`]).
//!
//! The data of a dropped op is kept in the slot ([`IgnoredData`]): inline when it fits, so
//! dropping an in-flight op usually does not allocate.
//!
//! A slot is one cache line: 64 bytes, and the slab aligns its entries to 64. The largest
//! state is the dropped one (48 bytes of inline data and its drop function), which leaves
//! one word for everything else. So what a slot keeps for its whole life ([`Meta`]) is not a
//! field next to the state but the first field of every state: there it shares the word of the
//! state's tag.

use std::{
    cell::RefCell,
    collections::VecDeque,
    io,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use super::ignored::IgnoredData;
use crate::{
    driver::{
        buf_ring::{BufRing, Bundle, SelectedBuf},
        op::{CompletionMeta, MaybeFd, OpAble, OpKind},
        raw::Cqe,
        shared_fd::TxFd,
    },
    utils::slab::{Ref, Slab},
};

/// Flag indicating more CQEs will follow for this SQE (SEND_ZC, multishot).
const IORING_CQE_F_MORE: u32 = 2;

/// What a slot keeps from submit to its last CQE, whatever its state.
///
/// Alignment 1 and at most 7 bytes: as the first field of every [`Lifecycle`] state it lies
/// in the same word as the state's tag, so it costs the slot nothing.
#[derive(Clone, Copy)]
struct Meta {
    /// [`Meta::FD`], [`Meta::FINISH`], [`Meta::CANCELLED`].
    bits: u8,
    kind: OpKind,
    /// The SQE opcode, recorded at submit for `op_ticks_by_opcode`; [`NO_TICKS`] once the first
    /// CQE was measured (or never recorded).
    #[cfg(feature = "metrics")]
    opcode: u8,
    /// The driver tick counter (a `u32`) when the SQE was pushed, as bytes: `Meta` must keep
    /// alignment 1.
    #[cfg(feature = "metrics")]
    submit_tick: [u8; 4],
}

impl Meta {
    /// The result of the op is a fd, to be closed if nobody takes it.
    const FD: u8 = 1;
    /// The driver's shutdown lets the op finish before it cancels anything else (staged file
    /// writes, see `MaybeFdLifecycle::set_finish_on_shutdown`).
    const FINISH: u8 = 2;
    /// The driver's shutdown pushed a cancel for the op.
    const CANCELLED: u8 = 4;
    /// Bits 3..8: the number of SQEs of a chain on this one slot (`send_then_recv`, a
    /// skip-shape chain), 0 for a plain op. Its members have tagged `user_data`, so cancelling
    /// it takes one cancel per member.
    const MEMBERS_SHIFT: u8 = 3;
    const MEMBERS_MAX: usize = (u8::MAX >> Self::MEMBERS_SHIFT) as usize;

    #[inline]
    fn is_fd(self) -> bool {
        self.bits & Self::FD != 0
    }
}

/// The state of a slot. Every state starts with the slot's [`Meta`], which never changes: a
/// transition copies it over.
enum Lifecycle {
    /// The operation has been submitted to uring and is currently in-flight
    Submitted(Meta),

    /// The submitter is waiting for the completion of the operation
    Waiting(Meta, Waker),

    /// The submitter no longer has interest in the operation result. The state
    /// must be passed to the driver and held until the operation completes.
    // Holds the op data alive; never read, only dropped.
    #[allow(dead_code)]
    Ignored(Meta, IgnoredData),

    /// The operation has completed.
    Completed(Meta, io::Result<MaybeFd>, u32),

    /// First CQE with IORING_CQE_F_MORE received, waiting for the final CQE (the SEND_ZC
    /// notification). The future has not been polled yet (was in Submitted state).
    CompletedMore(Meta, io::Result<MaybeFd>, u32),

    /// First CQE with IORING_CQE_F_MORE received, waiting for the final CQE.
    /// The future is actively polling (was in Waiting state).
    WaitingMore(Meta, Waker, io::Result<MaybeFd>, u32),

    /// The future was dropped but the final CQE is still pending.
    // Holds the buffer alive; never read, only dropped.
    #[allow(dead_code)]
    IgnoredMore(Meta, IgnoredData),

    /// Zero-copy, two-step: the submitter waits for the first CQE (the send result), not for
    /// the notification.
    WaitingFirst(Meta, Waker),

    /// Zero-copy, two-step: the send result was handed out; waiting for the notification CQE
    /// (the kernel releasing the buffer), with the waker of the `ZcPending` that polled.
    AwaitNotif(Meta, Option<Waker>),

    /// Zero-copy, two-step: the notification arrived after the result was handed out; the
    /// `ZcPending` has not seen it yet.
    Notified(Meta),

    /// A multishot operation.
    Multi(Meta, Box<MultiState>),
}

impl Lifecycle {
    /// The slot's [`Meta`]. It is at the same place in every state, so this is one load.
    #[inline]
    fn meta(&self) -> Meta {
        match self {
            Lifecycle::Submitted(meta)
            | Lifecycle::Waiting(meta, _)
            | Lifecycle::Ignored(meta, _)
            | Lifecycle::Completed(meta, _, _)
            | Lifecycle::CompletedMore(meta, _, _)
            | Lifecycle::WaitingMore(meta, _, _, _)
            | Lifecycle::IgnoredMore(meta, _)
            | Lifecycle::WaitingFirst(meta, _)
            | Lifecycle::AwaitNotif(meta, _)
            | Lifecycle::Notified(meta)
            | Lifecycle::Multi(meta, _) => *meta,
        }
    }

    #[inline]
    fn meta_mut(&mut self) -> &mut Meta {
        match self {
            Lifecycle::Submitted(meta)
            | Lifecycle::Waiting(meta, _)
            | Lifecycle::Ignored(meta, _)
            | Lifecycle::Completed(meta, _, _)
            | Lifecycle::CompletedMore(meta, _, _)
            | Lifecycle::WaitingMore(meta, _, _, _)
            | Lifecycle::IgnoredMore(meta, _)
            | Lifecycle::WaitingFirst(meta, _)
            | Lifecycle::AwaitNotif(meta, _)
            | Lifecycle::Notified(meta)
            | Lifecycle::Multi(meta, _) => meta,
        }
    }
}

/// Releases what a CQE carries, for a multishot op whose handle is gone.
pub(crate) trait Discard {
    fn discard(&mut self, cqe: Cqe);
}

/// The data of a dropped multishot op ([`Discarder`]), shared by its slot and the CQEs the
/// driver still has to discard with it: [`Ref::complete`] never runs `discard_cqe` (op code that
/// may call back into the driver) itself, it hands the data out with the CQE in
/// [`Completed::discard`], and the driver runs it once it released its state. The `RefCell` is
/// only borrowed there, outside the driver state; a discard that re-enters the driver and leads
/// to another discard of the same op finds it borrowed and leaves that CQE for later (see
/// `run_deferred` in `uring/mod.rs`).
pub(crate) type SharedDiscard = Rc<RefCell<dyn Discard>>;

/// Owns the data of a dropped multishot op until its final CQE.
struct Discarder<T>(T);

impl<T: OpAble> Discard for Discarder<T> {
    #[inline]
    fn discard(&mut self, cqe: Cqe) {
        self.0.discard_cqe(cqe)
    }
}

/// Take the provided buffers of each CQE of a multishot op when the driver reaps it, instead of
/// when the consumer polls (see [`MultiState::pretake`]).
pub(crate) struct PreTake {
    ring: BufRing,
    bundle: bool,
}

impl PreTake {
    pub(crate) fn new(ring: BufRing, bundle: bool) -> Self {
        Self { ring, bundle }
    }

    #[inline]
    fn take(&self, cqe: Cqe) -> Taken {
        if self.bundle {
            Taken::Bundle(self.ring.take_bundle(cqe))
        } else {
            Taken::Buf(self.ring.take(cqe))
        }
    }
}

/// What [`PreTake`] took for one CQE.
pub(crate) enum Taken {
    Buf(Option<SelectedBuf>),
    Bundle(Bundle),
}

/// State of a multishot operation.
#[derive(Default)]
struct MultiState {
    waker: Option<Waker>,
    /// CQEs not yet taken by the handle. Unbounded: the kernel keeps posting while the consumer
    /// does not poll. Its allocation is reused for the whole life of the op.
    queue: VecDeque<Cqe>,
    /// With `pretake`: the buffers of the CQEs in `queue`, one entry per CQE. Declared before
    /// `pretake` so the views drop before its ring handle.
    taken: VecDeque<Taken>,
    /// Take the buffers at reap time. Needed for incremental rings shared by several ops: the
    /// offset of a piece of a buffer comes from the order of the CQEs on the ring, and a
    /// partly used buffer may only go back to the ring once every CQE that points into it was
    /// taken. Consumers poll in their own order, so the driver takes them, in CQ order.
    pretake: Option<PreTake>,
    /// The final CQE (without `F_MORE`) is in `queue` or was taken.
    finished: bool,
    /// Merge a successful CQE with `F_MORE` into a queued one by OR-ing the results (poll
    /// masks), so the queue holds at most one such CQE plus the final one. For readiness
    /// polls, whose consumer only wants the union of the events since it last looked.
    coalesce: bool,
    /// Set once the handle is dropped: owns the op data, with which every further CQE is
    /// discarded (by the driver, see [`SharedDiscard`]).
    ignored: Option<SharedDiscard>,
}

/// An op slot: 64 bytes, with and without `metrics` (see the module docs).
pub(crate) struct MaybeFdLifecycle {
    lifecycle: Lifecycle,
}

/// `Meta::opcode` when there is nothing (more) to measure.
#[cfg(feature = "metrics")]
const NO_TICKS: u8 = u8::MAX;

/// Buckets of [`op_ticks_bucket`]: completed in the first tick after the submitting enter, one
/// tick later, 2-3 ticks later, 4 or more.
#[cfg(feature = "metrics")]
pub(crate) const OP_TICK_BUCKETS: usize = 4;

/// The bucket for an op pushed while the tick counter was `submit` and reaped in tick `now`
/// (the counter is bumped at the start of each tick, so the first tick that can see the CQE of
/// an inline op is `submit + 1`). Wrapping-safe.
#[cfg(feature = "metrics")]
#[inline]
pub(crate) fn op_ticks_bucket(submit: u32, now: u32) -> usize {
    match now.wrapping_sub(submit).saturating_sub(1) {
        0 => 0,
        1 => 1,
        2 | 3 => 2,
        _ => 3,
    }
}

/// The first CQE of a zero-copy send, see [`Ref::poll_zc_first`].
pub(crate) struct ZcFirst {
    pub(crate) meta: CompletionMeta,
    /// The slot is free: no notification follows (the send failed, or both CQEs were in).
    pub(crate) done: bool,
}

/// What [`Ref::drop_op`] did with a dropped op.
pub(crate) struct Dropped {
    /// The kernel may still be running the op: an `AsyncCancel` may end it sooner.
    #[cfg_attr(not(feature = "async-cancel"), allow(dead_code))]
    pub(crate) cancel: bool,
    /// The socket guard of a zero-copy send dropped after its send result
    /// ([`IgnoredData::take_fd_guard`]): for the caller to drop once it no longer borrows the
    /// driver state.
    pub(crate) fd_guard: Option<TxFd>,
    /// The waker the op's future had stored. Dropping a waker runs its vtable's `drop`, code
    /// outside the driver that may call back into it, so it is handed out for the caller to
    /// drop once it no longer borrows the driver state (#1467).
    pub(crate) waker: Option<Waker>,
    /// The op data was kept in the slot: `Some(true)` inline, `Some(false)` boxed. Only for
    /// the `ignored_*` counters (and tests).
    #[cfg(any(test, feature = "metrics"))]
    pub(crate) kept_inline: Option<bool>,
}

/// What [`Ref::complete`] leaves to the driver. Everything in it may run code that calls back
/// into the driver (a task's waker, op data), so the driver runs or drops it only once it no
/// longer holds its own state (`run_deferred` in `uring/mod.rs`).
#[derive(Default)]
pub(crate) struct Completed {
    /// A finished slot holding the data of a dropped op. Drop it once the driver no longer holds
    /// its own state: the drop may call back into the driver (a `SharedFd` closing, ...).
    pub(crate) deferred: Option<MaybeFdLifecycle>,
    /// The waker of whoever waits for the op: to be woken (not here, under the driver's
    /// borrow, since a waker may call back into the driver).
    pub(crate) wake: Option<Waker>,
    /// A CQE of a dropped multishot op, to be discarded with its data.
    pub(crate) discard: Option<(SharedDiscard, Cqe)>,
    /// For a multishot op: the length of its CQE queue after this CQE. Only for the multishot
    /// counters (and tests).
    #[cfg(any(test, feature = "metrics"))]
    pub(crate) queued: Option<usize>,
}

/// What one step of [`Ref::drop_multi`] leaves to the caller.
pub(crate) enum DropMulti {
    /// Moved out of the slot: run [`MultiLeftovers::release`] once the driver state is
    /// released, then take the next step.
    Leftovers(MultiLeftovers),
    /// The last step. `slot`: the freed slot of a finished op, to drop once the driver state is
    /// released. `cancel`: the op still runs and keeps the data until its final CQE; push a
    /// cancel.
    Done {
        slot: Option<MaybeFdLifecycle>,
        cancel: bool,
    },
}

/// What a multishot slot held for its handle (moved out by [`Ref::drop_multi`] or
/// [`Ref::finish_multi`]). Dropping any of it may call back into the driver (a waker, a buffer
/// going back to its ring, the slot's `PreTake` ring handle), and discarding a CQE runs op code,
/// so [`release`](Self::release) runs only once the driver state is no longer borrowed.
#[derive(Default)]
pub(crate) struct MultiLeftovers {
    waker: Option<Waker>,
    /// Buffers pre-taken for the CQEs that were queued: dropping them gives them back.
    taken: VecDeque<Taken>,
    /// Queued CQEs whose buffers were not pre-taken: discarded with the op data.
    discard: VecDeque<Cqe>,
    /// The freed slot of a finished op.
    slot: Option<MaybeFdLifecycle>,
}

impl MultiLeftovers {
    /// Move the waker, the pre-taken buffers and the queued CQEs out of `state`. With a
    /// `PreTake` the buffers of the queued CQEs are in `taken` already, so the CQEs are not
    /// discarded (dropping `taken` releases the buffers).
    fn take(state: &mut MultiState) -> Self {
        let taken = std::mem::take(&mut state.taken);
        let mut discard = std::mem::take(&mut state.queue);
        if state.pretake.is_some() {
            discard.clear();
        }
        Self {
            waker: state.waker.take(),
            taken,
            discard,
            slot: None,
        }
    }

    fn is_empty(&self) -> bool {
        self.waker.is_none() && self.taken.is_empty() && self.discard.is_empty()
    }

    /// Drop the waker and the pre-taken buffers, discard the queued CQEs with `data` (or drop
    /// them without data), then drop the freed slot. Call it only when the driver state is not
    /// borrowed: all of these may call back into the driver.
    pub(crate) fn release<T: OpAble>(self, data: Option<&mut T>) {
        let Self {
            waker,
            taken,
            discard,
            slot,
        } = self;
        drop(waker);
        drop(taken);
        match data {
            Some(data) => discard.into_iter().for_each(|cqe| data.discard_cqe(cqe)),
            None => drop(discard),
        }
        drop(slot);
    }
}

impl MaybeFdLifecycle {
    #[inline]
    pub(crate) fn new(is_fd: bool, kind: OpKind) -> Self {
        let meta = Meta {
            bits: if is_fd { Meta::FD } else { 0 },
            kind,
            #[cfg(feature = "metrics")]
            opcode: NO_TICKS,
            #[cfg(feature = "metrics")]
            submit_tick: [0; 4],
        };
        let lifecycle = match kind {
            OpKind::Multishot => Lifecycle::Multi(meta, Box::default()),
            OpKind::Single | OpKind::ZeroCopy => Lifecycle::Submitted(meta),
        };
        Self { lifecycle }
    }

    /// The waker of a single-shot op whose future waits for it, if any.
    #[inline]
    pub(crate) fn waiting_waker(&self) -> Option<&Waker> {
        match &self.lifecycle {
            Lifecycle::Waiting(_, waker) => Some(waker),
            _ => None,
        }
    }

    /// Whether the kernel may still post a CQE for this op, or read or write its data: every
    /// state but a final result (`Completed`, `Notified`) and a multishot op whose final CQE is
    /// in. The driver's shutdown waits for these and never frees the data of one.
    pub(crate) fn kernel_owned(&self) -> bool {
        match &self.lifecycle {
            Lifecycle::Completed(..) | Lifecycle::Notified(_) => false,
            Lifecycle::Multi(_, state) => !state.finished,
            _ => true,
        }
    }

    /// Take the waker of whoever waits for this op, without waking it, and leave the slot in
    /// the matching state without a waker: later CQEs then wake nobody. For the driver's
    /// shutdown, which runs without a runtime to schedule woken tasks on.
    pub(crate) fn take_waker(&mut self) -> Option<Waker> {
        let meta = self.lifecycle.meta();
        match &mut self.lifecycle {
            Lifecycle::Multi(_, state) => return state.waker.take(),
            Lifecycle::AwaitNotif(_, waker) => return waker.take(),
            Lifecycle::Waiting(..) | Lifecycle::WaitingFirst(..) | Lifecycle::WaitingMore(..) => {}
            _ => return None,
        }
        match std::mem::replace(&mut self.lifecycle, Lifecycle::Submitted(meta)) {
            // A two-step zero-copy op goes back to `Submitted` too: its CQEs then lead to
            // `CompletedMore` and `Completed`, as for a future that was never polled.
            Lifecycle::Waiting(_, waker) | Lifecycle::WaitingFirst(_, waker) => Some(waker),
            Lifecycle::WaitingMore(_, waker, result, flags) => {
                self.lifecycle = Lifecycle::CompletedMore(meta, result, flags);
                Some(waker)
            }
            // Matched above.
            _ => unreachable!(),
        }
    }

    /// Let the driver's shutdown wait for this op to finish before it cancels the other ops
    /// (and only cancel it if it is still running at the deadline).
    pub(crate) fn set_finish_on_shutdown(&mut self) {
        self.lifecycle.meta_mut().bits |= Meta::FINISH;
    }

    /// See [`set_finish_on_shutdown`](Self::set_finish_on_shutdown).
    pub(crate) fn finish_on_shutdown(&self) -> bool {
        self.lifecycle.meta().bits & Meta::FINISH != 0
    }

    /// Record that this slot carries a chain of `members` SQEs (see `Meta::MEMBERS_SHIFT`). A
    /// chain longer than the field holds is recorded as 0 (cancelled by its last member only).
    pub(crate) fn set_shared_members(&mut self, members: usize) {
        let members = if members <= Meta::MEMBERS_MAX {
            members as u8
        } else {
            0
        };
        let meta = self.lifecycle.meta_mut();
        meta.bits =
            (meta.bits & ((1 << Meta::MEMBERS_SHIFT) - 1)) | (members << Meta::MEMBERS_SHIFT);
    }

    /// The number of SQEs of a chain on this slot, 0 for a plain op.
    pub(crate) fn shared_members(&self) -> usize {
        (self.lifecycle.meta().bits >> Meta::MEMBERS_SHIFT) as usize
    }

    /// Undo [`mark_cancelled`](Self::mark_cancelled) (the cancel could not be pushed).
    pub(crate) fn unmark_cancelled(&mut self) {
        self.lifecycle.meta_mut().bits &= !Meta::CANCELLED;
    }

    /// Mark that the shutdown pushed a cancel for this op; `false` if it already had.
    pub(crate) fn mark_cancelled(&mut self) -> bool {
        let meta = self.lifecycle.meta_mut();
        let first = meta.bits & Meta::CANCELLED == 0;
        meta.bits |= Meta::CANCELLED;
        first
    }

    /// Record the opcode and the driver's tick counter at submit (`metrics` only).
    #[cfg(feature = "metrics")]
    #[inline]
    pub(crate) fn set_submit_tick(&mut self, opcode: u32, tick: u32) {
        let meta = self.lifecycle.meta_mut();
        // Opcodes from 63 up share the last slot, like `ops_by_opcode`.
        meta.opcode = opcode.min(63) as u8;
        meta.submit_tick = tick.to_ne_bytes();
    }

    /// For the first CQE of the op: `(opcode, bucket)` of its completion latency in ticks, see
    /// [`op_ticks_bucket`]. `None` for later CQEs (zero-copy notification, further multishot
    /// CQEs) and for slots without a recorded submit. Call before `Ref::complete`.
    #[cfg(feature = "metrics")]
    #[inline]
    pub(crate) fn take_op_ticks(&mut self, now: u32) -> Option<(usize, usize)> {
        let meta = self.lifecycle.meta_mut();
        if meta.opcode == NO_TICKS {
            return None;
        }
        let opcode = std::mem::replace(&mut meta.opcode, NO_TICKS) as usize;
        let submit_tick = u32::from_ne_bytes(meta.submit_tick);
        Some((opcode, op_ticks_bucket(submit_tick, now)))
    }
}

impl Ref<'_, MaybeFdLifecycle> {
    /// Handle one CQE of this operation. Wakes nobody and runs no op code: the waker to wake
    /// and a CQE to discard come back in [`Completed`], for the driver to run once it no longer
    /// borrows its state.
    ///
    /// # Safety
    /// `res` must come from the kernel for this operation, since it may be a fd.
    #[inline]
    pub(crate) unsafe fn complete(mut self, res: i32, flags: u32) -> Completed {
        let more = flags & IORING_CQE_F_MORE != 0;

        // Fast path: the final (only) CQE of a single-shot op, whose future is waiting or was
        // not polled yet. Writes the result in place: no move of the whole slot, no drop glue.
        if !more {
            let slot: *mut Lifecycle = &mut self.lifecycle;
            // SAFETY: `slot` points to the live state of this occupied slot. The shared borrow
            // ends before the state is overwritten; a moved-out waker is not dropped again (it is
            // handed to the caller), and `Waiting`/`Submitted` own nothing else.
            //
            // The meta is copied last, right before the write, with nothing in between that
            // could change memory (building an error result may call out): the compiler then
            // sees that the copy stores what is already there and drops it.
            unsafe {
                match &*slot {
                    Lifecycle::Waiting(meta, waker) => {
                        let result = Self::result(res, meta.is_fd());
                        let waker = std::ptr::read(waker);
                        let meta = *meta;
                        std::ptr::write(slot, Lifecycle::Completed(meta, result, flags));
                        metric!(crate::runtime_stats::note_op_completed());
                        return Completed {
                            wake: Some(waker),
                            ..Completed::default()
                        };
                    }
                    Lifecycle::Submitted(meta) => {
                        let result = Self::result(res, meta.is_fd());
                        let meta = *meta;
                        std::ptr::write(slot, Lifecycle::Completed(meta, result, flags));
                        return Completed::default();
                    }
                    _ => {}
                }
            }
        }
        let (slab, key) = self.into_parts();
        // SAFETY: as for this function; `key` is the occupied slot of the `Ref` just taken
        // apart.
        unsafe { Self::complete_slow(slab, key, res, flags) }
    }

    #[inline]
    fn result(res: i32, is_fd: bool) -> io::Result<MaybeFd> {
        if res >= 0 {
            // SAFETY: `res` is the result of the op, a fd if `is_fd`.
            unsafe { MaybeFd::new_result(Ok(res as u32), is_fd) }
        } else {
            Err(io::Error::from_raw_os_error(-res))
        }
    }

    /// [`complete`](Self::complete) for everything but the fast path: multishot ops, CQEs with
    /// `F_MORE`, zero-copy and dropped ops.
    ///
    /// Takes the slot as slab and key, which travel in registers. A `Ref` is passed in memory,
    /// and those stores would sit before the branch to the fast path, on every CQE.
    ///
    /// # Safety
    /// As for [`complete`](Self::complete), and the slot of `key` must be occupied.
    #[inline(never)]
    unsafe fn complete_slow(
        slab: &mut Slab<MaybeFdLifecycle>,
        key: usize,
        res: i32,
        flags: u32,
    ) -> Completed {
        // SAFETY: the slot is occupied (caller).
        let mut this = unsafe { slab.get_unchecked(key) };
        let more = flags & IORING_CQE_F_MORE != 0;
        let meta = this.lifecycle.meta();
        if let Lifecycle::Multi(_, state) = &mut this.lifecycle {
            let cqe = Cqe::new(res, flags);
            if let Some(ignored) = state.ignored.as_ref() {
                // Discarded by the driver once it released its state (op code).
                let discard = Some((ignored.clone(), cqe));
                return Completed {
                    deferred: (!more).then(|| this.remove()),
                    wake: None,
                    discard,
                    #[cfg(any(test, feature = "metrics"))]
                    queued: Some(0),
                };
            }
            if let Some(pre) = &state.pretake {
                state.taken.push_back(pre.take(cqe));
            }
            match state.queue.back_mut() {
                Some(back)
                    if state.coalesce && more && res >= 0 && back.more() && back.res() >= 0 =>
                {
                    *back = Cqe::new(back.res() | res, back.flags() | flags);
                }
                _ => state.queue.push_back(cqe),
            }
            state.finished |= !more;
            return Completed {
                deferred: None,
                wake: state.waker.take(),
                discard: None,
                #[cfg(any(test, feature = "metrics"))]
                queued: Some(state.queue.len()),
            };
        }

        let result = Self::result(res, meta.is_fd());
        if more && meta.kind == OpKind::Single {
            trace!(
                "MONOIO DEBUG[lifecycle]: F_MORE on a single-shot op, flags {}",
                flags
            );
        }

        // A first CQE with F_MORE is kept until the final CQE (without F_MORE: the SEND_ZC
        // notification, or the last CQE of an unexpected multishot); results of the CQEs in
        // between are dropped, which closes a fd they carry.
        let lifecycle = &mut this.lifecycle;
        let mut wake = None;
        // The socket guard of a dropped zero-copy send, released at its send result.
        let mut fd_guard = None;
        let next = match std::mem::replace(lifecycle, Lifecycle::Submitted(meta)) {
            Lifecycle::WaitingFirst(_, waker) => {
                // Two-step zero-copy: the result is what the submitter waits for.
                wake = Some(waker);
                Some(if more {
                    Lifecycle::CompletedMore(meta, result, flags)
                } else {
                    Lifecycle::Completed(meta, result, flags)
                })
            }
            Lifecycle::AwaitNotif(_, waker) if !more => {
                wake = waker;
                Some(Lifecycle::Notified(meta))
            }
            Lifecycle::Submitted(_) if more => Some(Lifecycle::CompletedMore(meta, result, flags)),
            Lifecycle::Submitted(_) => Some(Lifecycle::Completed(meta, result, flags)),
            Lifecycle::Waiting(_, waker) if more => {
                // Don't wake yet: the final CQE is still to come.
                Some(Lifecycle::WaitingMore(meta, waker, result, flags))
            }
            Lifecycle::Waiting(_, waker) => {
                wake = Some(waker);
                Some(Lifecycle::Completed(meta, result, flags))
            }
            Lifecycle::Ignored(_, mut data) if more => {
                // The send result of a dropped zero-copy send: the kernel is done with the
                // socket, only the buffer waits for the notification. The guard is dropped with
                // the deferred slots, once the driver no longer holds its state.
                fd_guard = data.take_fd_guard();
                Some(Lifecycle::IgnoredMore(meta, data))
            }
            Lifecycle::CompletedMore(_, stored, stored_flags) if !more => Some(
                Lifecycle::Completed(meta, stored, stored_flags & !IORING_CQE_F_MORE),
            ),
            Lifecycle::WaitingMore(_, waker, stored, stored_flags) if !more => {
                wake = Some(waker);
                Some(Lifecycle::Completed(
                    meta,
                    stored,
                    stored_flags & !IORING_CQE_F_MORE,
                ))
            }
            Lifecycle::Ignored(_, data) | Lifecycle::IgnoredMore(_, data) if !more => {
                // Put it back so that `remove` hands it out to be dropped later.
                *lifecycle = Lifecycle::Ignored(meta, data);
                None
            }
            // A CQE in between, or one after the op completed: keep the state.
            other => {
                if let Lifecycle::Completed(..) = other {
                    trace!(
                        "MONOIO DEBUG[lifecycle]: CQE for a completed op, flags {}",
                        flags
                    );
                }
                Some(other)
            }
        };
        match next {
            Some(next) => {
                *lifecycle = next;
                metric!(if wake.is_some() {
                    crate::runtime_stats::note_op_completed();
                });
                Completed {
                    // A finished slot of its own, holding only the guard: `run_deferred` drops
                    // it like the data of a dropped op.
                    deferred: fd_guard.map(|guard| MaybeFdLifecycle {
                        lifecycle: Lifecycle::Ignored(meta, IgnoredData::new(guard)),
                    }),
                    wake,
                    discard: None,
                    #[cfg(any(test, feature = "metrics"))]
                    queued: None,
                }
            }
            None => Completed {
                deferred: Some(this.remove()),
                wake: None,
                discard: None,
                #[cfg(any(test, feature = "metrics"))]
                queued: None,
            },
        }
    }

    /// Poll the op of this slot: its result once the final CQE is in (which frees the slot).
    ///
    /// The three states an op is normally polled in are handled here, with compares instead
    /// of a jump table and nothing that needs more than a scratch register or two; the other
    /// states are out of line ([`poll_op_slow`](Self::poll_op_slow)), so that the common polls
    /// do not pay for their register saves.
    ///
    /// A waker the slot no longer needs (replaced by the one of `cx`) is moved to `retired`, not
    /// dropped: its drop is code outside the driver, which the caller runs once it released the
    /// driver state (#1467).
    #[allow(clippy::needless_pass_by_ref_mut)]
    #[inline]
    pub(crate) fn poll_op(
        mut self,
        cx: &mut Context<'_>,
        retired: &mut Option<Waker>,
    ) -> Poll<CompletionMeta> {
        let slot: *mut Lifecycle = &mut self.lifecycle;
        // SAFETY: `slot` points to the live state of this occupied slot; the borrow of the
        // match ends before the `Submitted` arm overwrites the state.
        match unsafe { &mut *slot } {
            Lifecycle::Completed(_, result, flags) => {
                let meta = CompletionMeta {
                    // SAFETY: the result is moved out here and the slot is freed right below
                    // without dropping it; nothing else in the slot needs a drop.
                    result: unsafe { std::ptr::read(result) },
                    flags: *flags,
                };
                // SAFETY: see above, only plain data is left in the slot.
                unsafe { self.remove_forget() };
                Poll::Ready(meta)
            }
            Lifecycle::Submitted(_) => {
                let waker = cx.waker().clone();
                // SAFETY: `Submitted` owns nothing, so the old state needs no drop. A plain
                // assignment calls the drop glue of `Lifecycle`: after the clone (a call
                // through the waker's vtable) the compiler no longer knows the state. For the
                // same reason the meta is read after the clone: no value to keep across it.
                unsafe {
                    let meta = (*slot).meta();
                    std::ptr::write(slot, Lifecycle::Waiting(meta, waker));
                }
                Poll::Pending
            }
            // Polled again before the CQE, by the task that already waits.
            Lifecycle::Waiting(_, waker) if waker.will_wake(cx.waker()) => Poll::Pending,
            _ => {
                let (slab, key) = self.into_parts();
                // SAFETY: `key` is the occupied slot of the `Ref` just taken apart.
                unsafe { Self::poll_op_slow(slab, key, cx, retired) }
            }
        }
    }

    /// [`poll_op`](Self::poll_op) for the states it leaves out: a new waker (the old one goes
    /// to `retired`), the states of a zero-copy send, and the states an `Op` is never polled in.
    ///
    /// # Safety
    /// The slot of `key` must be occupied.
    #[inline(never)]
    unsafe fn poll_op_slow(
        slab: &mut Slab<MaybeFdLifecycle>,
        key: usize,
        cx: &mut Context<'_>,
        retired: &mut Option<Waker>,
    ) -> Poll<CompletionMeta> {
        // SAFETY: the slot is occupied (caller).
        let mut this = unsafe { slab.get_unchecked(key) };
        let meta = this.lifecycle.meta();
        let ref_mut = &mut this.lifecycle;
        match ref_mut {
            Lifecycle::Submitted(_) => {
                *ref_mut = Lifecycle::Waiting(meta, cx.waker().clone());
                Poll::Pending
            }
            Lifecycle::Waiting(_, waker) | Lifecycle::WaitingMore(_, waker, _, _) => {
                if !waker.will_wake(cx.waker()) {
                    *retired = Some(std::mem::replace(waker, cx.waker().clone()));
                }
                Poll::Pending
            }
            // Multi-CQE: first CQE arrived but still waiting for notification
            Lifecycle::CompletedMore(..) => {
                if let Lifecycle::CompletedMore(_, result, flags) =
                    std::mem::replace(ref_mut, Lifecycle::Submitted(meta))
                {
                    *ref_mut = Lifecycle::WaitingMore(meta, cx.waker().clone(), result, flags);
                }
                Poll::Pending
            }
            Lifecycle::Completed(_, result, flags) => {
                let meta = CompletionMeta {
                    // SAFETY: the result is moved out here and the slot is freed right below
                    // without dropping it; nothing else in the slot needs a drop.
                    result: unsafe { std::ptr::read(result) },
                    flags: *flags,
                };
                // SAFETY: see above, only plain data is left in the slot.
                unsafe { this.remove_forget() };
                Poll::Ready(meta)
            }
            // Not reachable through `Op` (dropped ops are not polled, multishot ops are not
            // `Op`s, two-step zero-copy sends use `poll_zc_*`).
            Lifecycle::Ignored(..)
            | Lifecycle::IgnoredMore(..)
            | Lifecycle::Multi(..)
            | Lifecycle::WaitingFirst(..)
            | Lifecycle::AwaitNotif(..)
            | Lifecycle::Notified(_) => Poll::Pending,
        }
    }

    /// The `Op` of this slot is dropped. Frees the slot if the op is finished, else keeps
    /// `data` in it until the final CQE.
    #[cfg(test)]
    pub(crate) fn drop_op<T: 'static>(self, data: &mut Option<T>) -> Dropped {
        self.drop_op_with(data, IgnoredData::new::<T>)
    }

    /// [`drop_op`](Self::drop_op), storing `data` with `store` ([`IgnoredData::new_op`] for op
    /// data). A zero-copy send that already has its send result gives up its socket guard here
    /// ([`Dropped::fd_guard`]); one that has not gives it up at that CQE (`complete`).
    pub(crate) fn drop_op_with<T: 'static>(
        mut self,
        data: &mut Option<T>,
        store: fn(T) -> IgnoredData,
    ) -> Dropped {
        #[cfg(any(test, feature = "metrics"))]
        let mut kept_inline = None;
        #[cfg_attr(not(any(test, feature = "metrics")), allow(unused_mut))]
        let mut keep = |data: &mut Option<T>| -> IgnoredData {
            match data.take() {
                Some(data) => {
                    #[cfg(any(test, feature = "metrics"))]
                    {
                        kept_inline = Some(IgnoredData::fits::<T>());
                    }
                    store(data)
                }
                None => {
                    #[cfg(any(test, feature = "metrics"))]
                    {
                        kept_inline = Some(true);
                    }
                    IgnoredData::empty()
                }
            }
        };
        let meta = self.lifecycle.meta();
        let ref_mut = &mut self.lifecycle;
        let mut fd_guard = None;
        let mut waker = None;
        let cancel = match ref_mut {
            // The waker of the old state is handed out (`Dropped::waker`), not dropped here.
            Lifecycle::Submitted(_) | Lifecycle::Waiting(..) | Lifecycle::WaitingFirst(..) => {
                match std::mem::replace(ref_mut, Lifecycle::Ignored(meta, keep(data))) {
                    Lifecycle::Waiting(_, w) | Lifecycle::WaitingFirst(_, w) => waker = Some(w),
                    _ => {}
                }
                true
            }
            // Zero-copy: the send is done, only the notification (the kernel releasing the
            // buffer) is still to come, so keep the slot and the buffer alive; a cancel could not
            // speed that up. Dropping the stored result closes a fd it carries. The socket is no
            // longer needed: its guard goes to the caller.
            Lifecycle::CompletedMore(..)
            | Lifecycle::WaitingMore(..)
            | Lifecycle::AwaitNotif(..) => {
                let mut kept = keep(data);
                fd_guard = kept.take_fd_guard();
                match std::mem::replace(ref_mut, Lifecycle::IgnoredMore(meta, kept)) {
                    Lifecycle::WaitingMore(_, w, ..) | Lifecycle::AwaitNotif(_, Some(w)) => {
                        waker = Some(w)
                    }
                    _ => {}
                }
                false
            }
            Lifecycle::Completed(..) | Lifecycle::Notified(_) => {
                self.remove();
                false
            }
            // Already dropped, or not an `Op`: nothing to do.
            Lifecycle::Ignored(..) | Lifecycle::IgnoredMore(..) | Lifecycle::Multi(..) => false,
        };
        Dropped {
            cancel,
            fd_guard,
            waker,
            #[cfg(any(test, feature = "metrics"))]
            kept_inline,
        }
    }

    /// Two-step zero-copy send: the result of the first CQE. When the notification is still to
    /// come, the slot stays (owning nothing: the caller keeps the data) until
    /// [`poll_zc_notif`](Self::poll_zc_notif) saw it; when it is not (`done`), the slot is freed.
    /// A waker the slot no longer needs goes to `retired`, as in [`poll_op`](Self::poll_op).
    pub(crate) fn poll_zc_first(
        mut self,
        cx: &mut Context<'_>,
        retired: &mut Option<Waker>,
    ) -> Poll<ZcFirst> {
        let meta = self.lifecycle.meta();
        let ref_mut = &mut self.lifecycle;
        match ref_mut {
            Lifecycle::WaitingFirst(_, waker) => {
                if !waker.will_wake(cx.waker()) {
                    *retired = Some(std::mem::replace(waker, cx.waker().clone()));
                }
                return Poll::Pending;
            }
            Lifecycle::Submitted(_) | Lifecycle::Waiting(..) => {
                let new = Lifecycle::WaitingFirst(meta, cx.waker().clone());
                if let Lifecycle::Waiting(_, old) = std::mem::replace(ref_mut, new) {
                    *retired = Some(old);
                }
                return Poll::Pending;
            }
            Lifecycle::CompletedMore(..) | Lifecycle::WaitingMore(..) => {
                let (result, flags) =
                    match std::mem::replace(ref_mut, Lifecycle::AwaitNotif(meta, None)) {
                        Lifecycle::CompletedMore(_, result, flags) => (result, flags),
                        Lifecycle::WaitingMore(_, old, result, flags) => {
                            *retired = Some(old);
                            (result, flags)
                        }
                        _ => unreachable!(),
                    };
                return Poll::Ready(ZcFirst {
                    meta: CompletionMeta { result, flags },
                    done: false,
                });
            }
            Lifecycle::Completed(..) => {}
            // The result was taken already, or not a zero-copy `Op`: the futures never ask.
            _ => {
                return Poll::Ready(ZcFirst {
                    meta: CompletionMeta {
                        result: Err(io::Error::other("zero-copy result already taken")),
                        flags: 0,
                    },
                    done: false,
                })
            }
        }
        match self.remove().lifecycle {
            Lifecycle::Completed(_, result, flags) => Poll::Ready(ZcFirst {
                meta: CompletionMeta { result, flags },
                done: true,
            }),
            _ => unreachable!(),
        }
    }

    /// Two-step zero-copy send, after [`poll_zc_first`](Self::poll_zc_first): ready (and the
    /// slot freed) once the notification CQE arrived. A replaced waker goes to `retired`, as in
    /// [`poll_op`](Self::poll_op).
    pub(crate) fn poll_zc_notif(
        mut self,
        cx: &mut Context<'_>,
        retired: &mut Option<Waker>,
    ) -> Poll<()> {
        match &mut self.lifecycle {
            Lifecycle::AwaitNotif(_, waker) => {
                match waker {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *retired = waker.replace(cx.waker().clone()),
                }
                Poll::Pending
            }
            Lifecycle::Notified(_) | Lifecycle::Completed(..) => {
                self.remove();
                Poll::Ready(())
            }
            // Not reachable through the futures.
            _ => Poll::Pending,
        }
    }

    /// Two-step zero-copy send: whether the notification CQE arrived (without consuming it).
    pub(crate) fn zc_released(&self) -> bool {
        matches!(
            self.lifecycle,
            Lifecycle::Notified(_) | Lifecycle::Completed(..)
        )
    }

    /// Next CQE of a multishot op. `Ready(None)` once the final CQE was taken. Taking the final
    /// CQE frees the slot.
    ///
    /// A replaced waker and a freed slot (with its waker and `PreTake` ring handle) go to
    /// `retired`, not dropped here: dropping them may call back into the driver, so the caller
    /// drops `retired` once it released the driver state (#1467).
    pub(crate) fn poll_multi(
        self,
        cx: &mut Context<'_>,
        retired: &mut MultiLeftovers,
    ) -> Poll<Option<Cqe>> {
        self.poll_multi_taken(cx, retired)
            .map(|next| next.map(|(cqe, _)| cqe))
    }

    /// [`poll_multi`](Self::poll_multi), with the buffers taken at reap time if the op has a
    /// [`PreTake`].
    pub(crate) fn poll_multi_taken(
        mut self,
        cx: &mut Context<'_>,
        retired: &mut MultiLeftovers,
    ) -> Poll<Option<(Cqe, Option<Taken>)>> {
        let Lifecycle::Multi(_, state) = &mut self.lifecycle else {
            return Poll::Ready(None);
        };
        if let Some(cqe) = state.queue.pop_front() {
            let taken = state.taken.pop_front();
            if !cqe.more() {
                retired.slot = Some(self.remove());
            }
            return Poll::Ready(Some((cqe, taken)));
        }
        if state.finished {
            retired.slot = Some(self.remove());
            return Poll::Ready(None);
        }
        match &state.waker {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => retired.waker = state.waker.replace(cx.waker().clone()),
        }
        Poll::Pending
    }

    /// One step of dropping the handle of a multishot op. Runs no op code and drops nothing
    /// that could call back into the driver: what has to go comes back in [`DropMulti`].
    ///
    /// While the slot still holds a waker, pre-taken buffers or queued CQEs, they are moved out
    /// ([`DropMulti::Leftovers`]: the caller discards the CQEs with `data` and drops the rest
    /// once it released the driver state, then calls again, since more CQEs may have come
    /// meanwhile). Then the slot is freed if the op is finished ([`DropMulti::Done`] with the
    /// slot), or keeps `data` until the final CQE (`Done` with `cancel`).
    pub(crate) fn drop_multi<T: OpAble + 'static>(mut self, data: &mut Option<T>) -> DropMulti {
        let Lifecycle::Multi(_, state) = &mut self.lifecycle else {
            return DropMulti::Done {
                slot: None,
                cancel: false,
            };
        };
        let leftovers = MultiLeftovers::take(state);
        if !leftovers.is_empty() {
            return DropMulti::Leftovers(leftovers);
        }
        if state.finished {
            return DropMulti::Done {
                slot: Some(self.remove()),
                cancel: false,
            };
        }
        let discarder: SharedDiscard = match data.take() {
            Some(data) => Rc::new(RefCell::new(Discarder(data))),
            None => Rc::new(RefCell::new(Discarder(NoData))),
        };
        state.ignored = Some(discarder);
        DropMulti::Done {
            slot: None,
            cancel: true,
        }
    }

    /// If the kernel is done with a multishot op: free its slot and hand out what it still
    /// held ([`MultiLeftovers`], with the slot), for the caller to discard with the op data and
    /// drop once it released the driver state. `None` while the op runs.
    pub(crate) fn finish_multi(mut self) -> Option<MultiLeftovers> {
        let Lifecycle::Multi(_, state) = &mut self.lifecycle else {
            return Some(MultiLeftovers::default());
        };
        if !state.finished {
            return None;
        }
        let mut leftovers = MultiLeftovers::take(state);
        leftovers.slot = Some(self.remove());
        Some(leftovers)
    }

    /// Take the provided buffers of every later CQE of this multishot op at reap time. Set it
    /// right after the submit, before the driver can reap a CQE of the op.
    pub(crate) fn set_pretake(mut self, pre: PreTake) {
        if let Lifecycle::Multi(_, state) = &mut self.lifecycle {
            debug_assert!(state.queue.is_empty());
            state.pretake = Some(pre);
        }
    }

    /// Merge the successful `F_MORE` CQEs of this multishot op while they are queued (see
    /// `MultiState::coalesce`). Not with a `PreTake`.
    pub(crate) fn set_coalesce(mut self) {
        if let Lifecycle::Multi(_, state) = &mut self.lifecycle {
            debug_assert!(state.pretake.is_none());
            state.coalesce = true;
        }
    }

    /// Whether the kernel posted the final CQE of a multishot op.
    pub(crate) fn multi_finished(&self) -> bool {
        match &self.lifecycle {
            Lifecycle::Multi(_, state) => state.finished,
            _ => true,
        }
    }
}

/// Stand-in data for a dropped multishot op that had none left.
struct NoData;

impl OpAble for NoData {
    fn uring_op(&mut self) -> io_uring::squeue::Entry {
        io_uring::opcode::Nop::new().build()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    };

    use super::*;

    const IORING_CQE_F_NOTIF: u32 = 8;

    impl Completed {
        /// What the driver does with it once it released its state: wake, discard.
        fn run(mut self) -> Self {
            if let Some(waker) = self.wake.take() {
                waker.wake();
            }
            if let Some((data, cqe)) = self.discard.take() {
                data.borrow_mut().discard(cqe);
            }
            self
        }
    }

    trait CompleteRun {
        /// [`Ref::complete`] with a test value, then [`Completed::run`].
        fn complete_run(self, res: i32, flags: u32) -> Completed;
    }

    impl CompleteRun for Ref<'_, MaybeFdLifecycle> {
        fn complete_run(self, res: i32, flags: u32) -> Completed {
            // `complete` turns `res` into a fd that the slot owns (and closes when the result is
            // dropped) only for a fd op, a result >= 0, and a slot that is not multishot
            // (multishot results stay raw CQEs). A test value must never be such a fd: it would
            // close a fd of the test process.
            let multi = matches!(self.lifecycle, Lifecycle::Multi(..));
            assert!(
                !self.lifecycle.meta().is_fd() || res < 0 || multi,
                "test value {res} would become a fd"
            );
            // SAFETY: the assert above rules out every case in which `complete` takes `res` as a
            // fd, so no fd is created from a value the kernel did not return.
            unsafe { self.complete(res, flags) }.run()
        }
    }

    /// Drop a multishot handle as the driver does: every step, releasing the leftovers in
    /// between. `true` if the slot was freed, `false` if it keeps the data (cancel).
    fn drop_multi_now<T: OpAble + 'static>(
        slab: &mut Slab<MaybeFdLifecycle>,
        key: usize,
        data: &mut Option<T>,
    ) -> bool {
        loop {
            let Some(slot) = slab.get(key) else {
                return true;
            };
            match slot.drop_multi(data) {
                DropMulti::Leftovers(left) => left.release(data.as_mut()),
                DropMulti::Done { slot, cancel } => {
                    drop(slot);
                    return !cancel;
                }
            }
        }
    }

    /// `finish_multi` as the driver does it: `true` (leftovers released) if finished.
    fn finish_multi_now<T: OpAble>(
        slab: &mut Slab<MaybeFdLifecycle>,
        key: usize,
        data: &mut T,
    ) -> bool {
        match slab.get(key).unwrap().finish_multi() {
            Some(left) => {
                left.release(Some(data));
                true
            }
            None => false,
        }
    }

    /// The vtable of [`flag_waker`]: the data pointer is an `Arc<AtomicBool>` from
    /// `Arc::into_raw`, and every waker owns one strong count.
    fn vtable_ref() -> &'static RawWakerVTable {
        &RawWakerVTable::new(
            |ptr| {
                // SAFETY: `ptr` is this waker's `Arc::into_raw` pointer; the count is put back
                // with `forget` below, the clone gets a count of its own.
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                let cloned = arc.clone();
                std::mem::forget(arc);
                RawWaker::new(Arc::into_raw(cloned) as *const (), vtable_ref())
            },
            |ptr| {
                // SAFETY: `wake` consumes the waker: its count is taken back and dropped here.
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                arc.store(true, Ordering::SeqCst);
            },
            |ptr| {
                // SAFETY: `wake_by_ref` keeps the waker: the count is put back with `forget`.
                let arc = unsafe { Arc::from_raw(ptr as *const AtomicBool) };
                arc.store(true, Ordering::SeqCst);
                std::mem::forget(arc);
            },
            |ptr| {
                // SAFETY: `drop` releases the waker's count, taken back from its pointer once.
                unsafe { Arc::from_raw(ptr as *const AtomicBool) };
            },
        )
    }

    /// Create a waker that sets a flag when woken.
    fn flag_waker() -> (Waker, Arc<AtomicBool>) {
        let flag = Arc::new(AtomicBool::new(false));
        let flag_clone = flag.clone();
        let raw = RawWaker::new(Arc::into_raw(flag_clone) as *const (), vtable_ref());
        // SAFETY: `raw` carries one strong count of an `Arc<AtomicBool>` and `vtable_ref`,
        // whose functions keep that contract (see there).
        let waker = unsafe { Waker::from_raw(raw) };
        (waker, flag)
    }

    fn insert_lifecycle(slab: &mut Slab<MaybeFdLifecycle>) -> usize {
        slab.insert(MaybeFdLifecycle::new(false, OpKind::Single))
    }

    /// Submitted → MORE CQE → CompletedMore → NOTIF CQE → Completed → poll → Ready
    #[test]
    fn multi_cqe_no_poll_between() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        // First CQE with MORE flag
        let r = slab.get(key).unwrap();
        r.complete_run(42, IORING_CQE_F_MORE);

        // Notification CQE
        let r = slab.get(key).unwrap();
        r.complete_run(0, IORING_CQE_F_NOTIF);

        // Poll should return Ready with the result from the first CQE
        let (waker, _flag) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let r = slab.get(key).unwrap();
        match r.poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => {
                assert_eq!(meta.result.unwrap().into_inner(), 42);
                // MORE flag should be cleared
                assert_eq!(meta.flags & IORING_CQE_F_MORE, 0);
            }
            Poll::Pending => panic!("expected Ready"),
        }
    }

    /// Submitted → poll → Waiting → MORE CQE → WaitingMore → poll (Pending)
    /// → NOTIF CQE (wakes) → poll → Ready
    #[test]
    fn multi_cqe_poll_between() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // First poll: Submitted → Waiting
        let r = slab.get(key).unwrap();
        assert!(r.poll_op(&mut cx, &mut None).is_pending());

        // First CQE with MORE: Waiting → WaitingMore (should NOT wake)
        woken.store(false, Ordering::SeqCst);
        let r = slab.get(key).unwrap();
        r.complete_run(100, IORING_CQE_F_MORE);
        assert!(!woken.load(Ordering::SeqCst), "should not wake on MORE CQE");

        // Poll again: WaitingMore → still Pending
        let r = slab.get(key).unwrap();
        assert!(r.poll_op(&mut cx, &mut None).is_pending());

        // Notification CQE: WaitingMore → Completed, wakes
        woken.store(false, Ordering::SeqCst);
        let r = slab.get(key).unwrap();
        r.complete_run(0, IORING_CQE_F_NOTIF);
        assert!(woken.load(Ordering::SeqCst), "should wake on NOTIF CQE");

        // Final poll: Completed → Ready
        let r = slab.get(key).unwrap();
        match r.poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => {
                assert_eq!(meta.result.unwrap().into_inner(), 100);
                assert_eq!(meta.flags & IORING_CQE_F_MORE, 0);
            }
            Poll::Pending => panic!("expected Ready"),
        }
    }

    /// Submitted → MORE CQE → CompletedMore → drop_op → IgnoredMore
    /// → NOTIF CQE → slot removed
    #[test]
    fn multi_cqe_drop_before_notification_from_completed_more() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        // First CQE with MORE
        let r = slab.get(key).unwrap();
        r.complete_run(10, IORING_CQE_F_MORE);

        // Drop the op (future dropped before notification)
        let r = slab.get(key).unwrap();
        let mut data: Option<()> = Some(());
        let dropped = r.drop_op(&mut data);
        assert!(dropped.kept_inline.is_some(), "notification pending");
        // The send is done: nothing left to cancel.
        assert!(!dropped.cancel);

        // Notification CQE arrives — should clean up the slot
        let r = slab.get(key).unwrap();
        r.complete_run(0, IORING_CQE_F_NOTIF);

        // Slot should have been removed
        assert!(slab.get(key).is_none());
    }

    /// Submitted → poll → Waiting → MORE CQE → WaitingMore → drop_op → IgnoredMore
    /// → NOTIF CQE → slot removed
    #[test]
    fn multi_cqe_drop_before_notification_from_waiting_more() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        let (waker, _flag) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // Poll: Submitted → Waiting
        let r = slab.get(key).unwrap();
        assert!(r.poll_op(&mut cx, &mut None).is_pending());

        // First CQE with MORE: Waiting → WaitingMore
        let r = slab.get(key).unwrap();
        r.complete_run(20, IORING_CQE_F_MORE);

        // Drop the op
        let r = slab.get(key).unwrap();
        let mut data: Option<()> = Some(());
        let dropped = r.drop_op(&mut data);
        assert!(dropped.kept_inline.is_some(), "notification pending");
        // The send is done: nothing left to cancel.
        assert!(!dropped.cancel);

        // Notification CQE arrives — should clean up the slot
        let r = slab.get(key).unwrap();
        r.complete_run(0, IORING_CQE_F_NOTIF);

        // Slot should have been removed
        assert!(slab.get(key).is_none());
    }

    /// Normal single-CQE completion path (regression guard).
    #[test]
    fn single_cqe_submitted_to_completed() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        // Complete without MORE flag
        let r = slab.get(key).unwrap();
        r.complete_run(7, 0);

        // Poll should return Ready
        let (waker, _flag) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let r = slab.get(key).unwrap();
        match r.poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => {
                assert_eq!(meta.result.unwrap().into_inner(), 7);
                assert_eq!(meta.flags, 0);
            }
            Poll::Pending => panic!("expected Ready"),
        }
    }

    /// Single-CQE with waker: Submitted → poll → Waiting → complete → wakes → poll → Ready
    #[test]
    fn single_cqe_with_waker() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);

        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // Poll: Submitted → Waiting
        let r = slab.get(key).unwrap();
        assert!(r.poll_op(&mut cx, &mut None).is_pending());

        // Complete: Waiting → Completed, wakes
        woken.store(false, Ordering::SeqCst);
        let r = slab.get(key).unwrap();
        r.complete_run(99, 0);
        assert!(woken.load(Ordering::SeqCst));

        // Poll: Completed → Ready
        let r = slab.get(key).unwrap();
        match r.poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => {
                assert_eq!(meta.result.unwrap().into_inner(), 99);
            }
            Poll::Pending => panic!("expected Ready"),
        }
    }

    /// Unexpected CQEs never panic: a follow-up on a single op, a CQE after completion.
    #[test]
    fn unexpected_cqes_are_ignored() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);
        // An unexpected multishot on a single op: the first result is kept, the op ends with
        // the CQE without F_MORE.
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        slab.get(key).unwrap().complete_run(2, IORING_CQE_F_MORE);
        slab.get(key).unwrap().complete_run(3, 0);
        // Stray CQE for the completed op.
        slab.get(key).unwrap().complete_run(4, 0);
        slab.get(key).unwrap().complete_run(5, IORING_CQE_F_NOTIF);
        let (waker, _flag) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        match slab.get(key).unwrap().poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => assert_eq!(meta.result.unwrap().into_inner(), 1),
            Poll::Pending => panic!("expected Ready"),
        }
        assert!(slab.get(key).is_none());

        // NOTIF while nothing is pending, then the real completion.
        let key = insert_lifecycle(&mut slab);
        slab.get(key)
            .unwrap()
            .complete_run(-libc::EINVAL, IORING_CQE_F_NOTIF);
        match slab.get(key).unwrap().poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => assert!(meta.result.is_err()),
            Poll::Pending => panic!("expected Ready"),
        }
    }

    /// Dropped single op: the data is handed out to be dropped later.
    #[test]
    fn ignored_single_defers_data() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);
        let mut data = Some(vec![1u8]);
        let dropped = slab.get(key).unwrap().drop_op(&mut data);
        assert!(dropped.cancel);
        assert_eq!(dropped.kept_inline, Some(true));
        assert!(data.is_none());
        let done = slab.get(key).unwrap().complete_run(0, 0);
        assert!(done.deferred.is_some());
        assert!(slab.get(key).is_none());
    }

    fn insert_zc(slab: &mut Slab<MaybeFdLifecycle>) -> usize {
        slab.insert(MaybeFdLifecycle::new(false, OpKind::ZeroCopy))
    }

    /// Two-step zero-copy: the first CQE wakes and is handed out, then the notification wakes
    /// the pending side and frees the slot.
    #[test]
    fn zc_two_step_result_then_release() {
        let mut slab = Slab::new();
        let key = insert_zc(&mut slab);
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        slab.get(key).unwrap().complete_run(42, IORING_CQE_F_MORE);
        assert!(woken.swap(false, Ordering::SeqCst), "the result wakes");
        match slab.get(key).unwrap().poll_zc_first(&mut cx, &mut None) {
            Poll::Ready(first) => {
                assert_eq!(first.meta.result.unwrap().into_inner(), 42);
                assert!(!first.done);
            }
            Poll::Pending => panic!("expected the result"),
        }
        assert!(!slab.get(key).unwrap().zc_released());
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_notif(&mut cx, &mut None)
            .is_pending());
        // A stray F_MORE CQE changes nothing.
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_MORE);
        assert!(!woken.load(Ordering::SeqCst));
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        assert!(woken.load(Ordering::SeqCst), "the notification wakes");
        assert!(slab.get(key).unwrap().zc_released());
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_notif(&mut cx, &mut None)
            .is_ready());
        assert!(slab.get(key).is_none());
    }

    /// Both CQEs before the first poll, and a failed send without notification: the result
    /// comes with `done`, and the slot is freed at once.
    #[test]
    fn zc_two_step_done_at_once() {
        let mut slab = Slab::new();
        let (waker, _woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        let key = insert_zc(&mut slab);
        slab.get(key).unwrap().complete_run(7, IORING_CQE_F_MORE);
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        match slab.get(key).unwrap().poll_zc_first(&mut cx, &mut None) {
            Poll::Ready(first) => {
                assert_eq!(first.meta.result.unwrap().into_inner(), 7);
                assert!(first.done);
            }
            Poll::Pending => panic!("expected the result"),
        }
        assert!(slab.get(key).is_none());

        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        slab.get(key).unwrap().complete_run(-libc::EPIPE, 0);
        match slab.get(key).unwrap().poll_zc_first(&mut cx, &mut None) {
            Poll::Ready(first) => {
                assert_eq!(
                    first.meta.result.unwrap_err().raw_os_error(),
                    Some(libc::EPIPE)
                );
                assert!(first.done);
            }
            Poll::Pending => panic!("expected the result"),
        }
        assert!(slab.get(key).is_none());
    }

    /// Dropping the pending side keeps the data until the notification, without a cancel;
    /// dropping it after the notification frees the slot at once; dropping before the result
    /// asks for a cancel.
    #[test]
    fn zc_two_step_drops() {
        let mut slab = Slab::new();
        let (waker, _woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let count = std::rc::Rc::new(());

        // Dropped while waiting for the notification.
        let key = insert_zc(&mut slab);
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_ready());
        let mut data = Some(count.clone());
        let dropped = slab.get(key).unwrap().drop_op(&mut data);
        assert!(!dropped.cancel);
        assert_eq!(dropped.kept_inline, Some(true));
        assert_eq!(std::rc::Rc::strong_count(&count), 2);
        let done = slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        assert!(slab.get(key).is_none());
        drop(done);
        assert_eq!(std::rc::Rc::strong_count(&count), 1);

        // Dropped after the notification.
        let key = insert_zc(&mut slab);
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_ready());
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        let mut data = Some(count.clone());
        let dropped = slab.get(key).unwrap().drop_op(&mut data);
        assert!(!dropped.cancel);
        assert_eq!(dropped.kept_inline, None);
        assert!(slab.get(key).is_none());

        // Dropped before the result.
        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        let dropped = slab.get(key).unwrap().drop_op(&mut data);
        assert!(dropped.cancel);
        slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert!(slab.get(key).is_none());
    }

    /// Zero-copy op data for the tests: a socket guard and a buffer (an `Rc` whose count shows
    /// whether it is still alive). `PAD` words make it large enough to be boxed.
    struct FakeZc<const PAD: usize> {
        fd: Option<TxFd>,
        _buf: std::rc::Rc<()>,
        _pad: [u64; PAD],
    }

    impl<const PAD: usize> OpAble for FakeZc<PAD> {
        const KIND: OpKind = OpKind::ZeroCopy;
        fn uring_op(&mut self) -> io_uring::squeue::Entry {
            io_uring::opcode::Nop::new().build()
        }
        fn take_fd_guard(&mut self) -> Option<TxFd> {
            self.fd.take()
        }
    }

    /// A socket stand-in (`/dev/null`; `SharedFd` closes it when dropped), and zero-copy op
    /// data holding its guard and `buf`.
    fn fake_zc<const PAD: usize>(
        buf: &std::rc::Rc<()>,
    ) -> (crate::driver::shared_fd::SharedFd, FakeZc<PAD>) {
        use std::os::fd::IntoRawFd;
        let file = std::fs::File::open("/dev/null").unwrap();
        let fd = crate::driver::shared_fd::SharedFd::new_without_register(file.into_raw_fd());
        let data = FakeZc {
            fd: Some(TxFd::new(fd.clone())),
            _buf: buf.clone(),
            _pad: [0; PAD],
        };
        (fd, data)
    }

    /// #1464: a zero-copy send dropped before its result gives up its socket guard at the
    /// result CQE (through the deferred slots, after the driver's borrow) and keeps its buffer
    /// until the notification. Before the fix the guard (and with it the socket) stayed until
    /// the notification, which a peer that stops reading delays for ever.
    #[test]
    fn zc_dropped_before_result_releases_socket_at_result() {
        let mut slab = Slab::new();
        let buf = std::rc::Rc::new(());
        let (fd, data) = fake_zc::<0>(&buf);
        assert!(
            !fd.can_send_now(),
            "the op's guard counts as a send in flight"
        );

        let key = insert_zc(&mut slab);
        let mut data = Some(data);
        let dropped = slab
            .get(key)
            .unwrap()
            .drop_op_with(&mut data, IgnoredData::new_op::<FakeZc<0>>);
        assert!(dropped.cancel);
        assert!(
            dropped.fd_guard.is_none(),
            "no result yet: the op keeps its socket"
        );
        assert_eq!(dropped.kept_inline, Some(true));
        assert!(!fd.can_send_now());

        // The send result: the guard leaves the slot for the deferred list; the buffer stays.
        let done = slab.get(key).unwrap().complete_run(5, IORING_CQE_F_MORE);
        assert!(
            slab.get(key).is_some(),
            "the slot waits for the notification"
        );
        assert!(done.deferred.is_some(), "the guard is deferred");
        assert!(
            !fd.can_send_now(),
            "not dropped while the driver state is borrowed"
        );
        drop(done);
        assert!(
            fd.can_send_now(),
            "the socket guard is gone at the send result"
        );
        assert_eq!(
            std::rc::Rc::strong_count(&buf),
            2,
            "the buffer waits for the notification"
        );

        // The notification frees the slot and the buffer.
        let done = slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        assert!(slab.get(key).is_none());
        drop(done);
        assert_eq!(std::rc::Rc::strong_count(&buf), 1);
    }

    /// #1464: a zero-copy send dropped after its result (`CompletedMore`, or `AwaitNotif` of
    /// the two-step future, which took the guard itself) hands its guard to the caller at once;
    /// boxed op data the same way.
    #[test]
    fn zc_dropped_after_result_releases_socket_at_drop() {
        let mut slab = Slab::new();
        let buf = std::rc::Rc::new(());
        let (waker, _woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // `Op` path, boxed data: result CQE (`CompletedMore`), then the drop.
        assert!(!IgnoredData::fits::<FakeZc<8>>());
        let (fd, data) = fake_zc::<8>(&buf);
        let key = insert_zc(&mut slab);
        let done = slab.get(key).unwrap().complete_run(5, IORING_CQE_F_MORE);
        assert!(done.deferred.is_none(), "an undropped op keeps its data");
        let mut data = Some(data);
        let dropped = slab
            .get(key)
            .unwrap()
            .drop_op_with(&mut data, IgnoredData::new_op::<FakeZc<8>>);
        assert!(!dropped.cancel);
        assert_eq!(dropped.kept_inline, Some(false));
        assert!(dropped.fd_guard.is_some());
        assert!(!fd.can_send_now());
        drop(dropped);
        assert!(fd.can_send_now(), "the socket guard is gone at the drop");
        assert_eq!(std::rc::Rc::strong_count(&buf), 2);
        drop(slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF));
        assert!(slab.get(key).is_none());
        assert_eq!(std::rc::Rc::strong_count(&buf), 1);

        // Two-step path: the future took the guard at the result; the drop finds none.
        let (fd, mut data) = fake_zc::<0>(&buf);
        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        drop(slab.get(key).unwrap().complete_run(5, IORING_CQE_F_MORE));
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_ready());
        drop(data.take_fd_guard());
        assert!(fd.can_send_now());
        let mut data = Some(data);
        let dropped = slab
            .get(key)
            .unwrap()
            .drop_op_with(&mut data, IgnoredData::new_op::<FakeZc<0>>);
        assert!(!dropped.cancel && dropped.fd_guard.is_none());
        assert_eq!(std::rc::Rc::strong_count(&buf), 2);
        drop(slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF));
        assert_eq!(std::rc::Rc::strong_count(&buf), 1);
    }

    /// A failed zero-copy send (one CQE, no `F_MORE`) of a dropped op releases everything at
    /// that CQE; data stored without `new_op` (not an op's, e.g. a chain's) never gives up a
    /// guard, it is only dropped whole.
    #[test]
    fn zc_failed_or_plain_data() {
        let mut slab = Slab::new();
        let buf = std::rc::Rc::new(());

        let (fd, data) = fake_zc::<0>(&buf);
        let key = insert_zc(&mut slab);
        let mut data = Some(data);
        let dropped = slab
            .get(key)
            .unwrap()
            .drop_op_with(&mut data, IgnoredData::new_op::<FakeZc<0>>);
        assert!(dropped.cancel && dropped.fd_guard.is_none());
        let done = slab.get(key).unwrap().complete_run(-libc::EPIPE, 0);
        assert!(slab.get(key).is_none());
        assert!(!fd.can_send_now() && std::rc::Rc::strong_count(&buf) == 2);
        drop(done);
        assert!(fd.can_send_now() && std::rc::Rc::strong_count(&buf) == 1);

        let (fd, data) = fake_zc::<0>(&buf);
        let mut plain = IgnoredData::new(data);
        assert!(
            plain.take_fd_guard().is_none(),
            "plain data has no guard to give"
        );
        assert!(!fd.can_send_now());
        drop(plain);
        assert!(fd.can_send_now() && std::rc::Rc::strong_count(&buf) == 1);

        let (fd, data) = fake_zc::<8>(&buf);
        let mut op = IgnoredData::new_op(data);
        assert!(
            op.take_fd_guard().is_some(),
            "boxed op data gives its guard"
        );
        assert!(op.take_fd_guard().is_none(), "only once");
        assert!(fd.can_send_now() && std::rc::Rc::strong_count(&buf) == 2);
        drop(op);
        assert_eq!(std::rc::Rc::strong_count(&buf), 1);
    }

    /// Large op data is boxed, small data stays inline.
    #[test]
    fn ignored_inline_or_boxed() {
        let mut slab = Slab::new();
        let key = insert_lifecycle(&mut slab);
        let mut data = Some([0u64; 32]);
        let dropped = slab.get(key).unwrap().drop_op(&mut data);
        assert_eq!(dropped.kept_inline, Some(false));
        slab.get(key).unwrap().complete_run(0, 0);

        let key = insert_lifecycle(&mut slab);
        let mut none: Option<Vec<u8>> = None;
        let dropped = slab.get(key).unwrap().drop_op(&mut none);
        assert_eq!(dropped.kept_inline, Some(true));
        slab.get(key).unwrap().complete_run(0, 0);
        assert!(slab.get(key).is_none());
    }

    /// Tick-latency buckets: same tick, 1, 2-3, 4+; only the first CQE counts.
    #[cfg(feature = "metrics")]
    #[test]
    fn op_ticks_buckets() {
        use super::op_ticks_bucket;
        assert_eq!(op_ticks_bucket(5, 5), 0);
        assert_eq!(op_ticks_bucket(5, 6), 0);
        assert_eq!(op_ticks_bucket(5, 7), 1);
        assert_eq!(op_ticks_bucket(5, 8), 2);
        assert_eq!(op_ticks_bucket(5, 9), 2);
        assert_eq!(op_ticks_bucket(5, 10), 3);
        assert_eq!(op_ticks_bucket(u32::MAX, 0), 0);
        assert_eq!(op_ticks_bucket(u32::MAX - 1, 2), 2);

        let mut slab = Slab::new();
        let key = insert_zc(&mut slab);
        assert_eq!(slab.get(key).unwrap().take_op_ticks(1), None);
        slab.get(key).unwrap().set_submit_tick(26, 1);
        assert_eq!(slab.get(key).unwrap().take_op_ticks(4), Some((26, 2)));
        assert_eq!(slab.get(key).unwrap().take_op_ticks(9), None);
        assert_eq!(super::OP_TICK_BUCKETS, 4);
    }

    /// An op slot is one cache line, with and without `metrics`, and still keeps 48 bytes of
    /// a dropped op inline. The layout of the states is the compiler's choice (the meta goes
    /// into the word of the tag, the slab's vacant marker into a spare tag value), so it is
    /// pinned here rather than by a compile-time assertion that could break a user's build.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn slot_is_one_cache_line() {
        use std::mem::{align_of, size_of};

        use crate::driver::uring::ignored::INLINE_SIZE;

        assert!(size_of::<Meta>() <= 7);
        assert_eq!(align_of::<Meta>(), 1);
        assert_eq!(INLINE_SIZE, 48);
        assert_eq!(size_of::<IgnoredData>(), 56);
        assert_eq!(size_of::<Lifecycle>(), 64);
        assert_eq!(size_of::<MaybeFdLifecycle>(), 64);
        assert_eq!(size_of::<Option<MaybeFdLifecycle>>(), 64);
        assert_eq!(Slab::<MaybeFdLifecycle>::ENTRY_SIZE, 64);
        assert_eq!(Slab::<MaybeFdLifecycle>::ENTRY_ALIGN, 64);
    }

    /// The meta survives every transition of a slot.
    #[test]
    fn meta_is_kept_across_states() {
        let (waker, _flag) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let check = |slab: &mut Slab<MaybeFdLifecycle>, key: usize, kind: OpKind| {
            let meta = slab.get(key).unwrap().lifecycle.meta();
            assert!(meta.is_fd());
            assert_eq!(meta.kind, kind);
        };

        // Submitted -> Waiting -> Completed.
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(true, OpKind::Single));
        check(&mut slab, key, OpKind::Single);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_pending());
        check(&mut slab, key, OpKind::Single);
        slab.get(key).unwrap().complete_run(-libc::EINVAL, 0);
        check(&mut slab, key, OpKind::Single);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_ready());

        // Submitted -> Ignored -> removed with the final CQE.
        let key = slab.insert(MaybeFdLifecycle::new(true, OpKind::Single));
        let mut data = Some([0u64; 6]);
        assert_eq!(
            slab.get(key).unwrap().drop_op(&mut data).kept_inline,
            Some(true)
        );
        check(&mut slab, key, OpKind::Single);
        let done = slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert!(done.deferred.unwrap().lifecycle.meta().is_fd());

        // Zero-copy: WaitingFirst -> CompletedMore -> AwaitNotif -> Notified.
        let key = slab.insert(MaybeFdLifecycle::new(true, OpKind::ZeroCopy));
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        check(&mut slab, key, OpKind::ZeroCopy);
        slab.get(key)
            .unwrap()
            .complete_run(-libc::EINVAL, IORING_CQE_F_MORE);
        check(&mut slab, key, OpKind::ZeroCopy);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_ready());
        check(&mut slab, key, OpKind::ZeroCopy);
        // An error value: a notification result of 0 for this fd op would become fd 0.
        slab.get(key)
            .unwrap()
            .complete_run(-libc::EINVAL, IORING_CQE_F_NOTIF);
        check(&mut slab, key, OpKind::ZeroCopy);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_notif(&mut cx, &mut None)
            .is_ready());

        // Multishot.
        let key = slab.insert(MaybeFdLifecycle::new(true, OpKind::Multishot));
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        check(&mut slab, key, OpKind::Multishot);
    }

    /// Shutdown: a waker taken out of a waiting single-shot slot is not woken by the CQE, the
    /// result is still kept, and the slot is no longer kernel-owned once the final CQE is in.
    #[test]
    fn shutdown_take_waker_single() {
        let mut slab = Slab::new();
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // Not polled yet: no waker, in flight.
        let key = insert_lifecycle(&mut slab);
        assert!(slab.get(key).unwrap().kernel_owned());
        assert!(slab.get(key).unwrap().take_waker().is_none());

        // Waiting -> (take) -> final CQE: nobody woken, result kept.
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_pending());
        assert!(slab.get(key).unwrap().take_waker().is_some());
        assert!(slab.get(key).unwrap().take_waker().is_none(), "taken once");
        slab.get(key).unwrap().complete_run(5, 0);
        assert!(!woken.load(Ordering::SeqCst));
        assert!(!slab.get(key).unwrap().kernel_owned());
        match slab.get(key).unwrap().poll_op(&mut cx, &mut None) {
            Poll::Ready(meta) => assert_eq!(meta.result.unwrap().into_inner(), 5),
            Poll::Pending => panic!("completed op is pending"),
        }

        // WaitingMore -> (take) -> CompletedMore: still in flight until the final CQE.
        let key = insert_lifecycle(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_pending());
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert!(slab.get(key).unwrap().take_waker().is_some());
        assert!(slab.get(key).unwrap().kernel_owned());
        slab.get(key).unwrap().complete_run(0, 0);
        assert!(!woken.load(Ordering::SeqCst));
        assert!(!slab.get(key).unwrap().kernel_owned());
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_ready());

        // A dropped op stays kernel-owned (and keeps its data) until its CQE.
        let key = insert_lifecycle(&mut slab);
        let mut data = Some([7u64; 2]);
        slab.get(key).unwrap().drop_op(&mut data);
        assert!(data.is_none());
        assert!(slab.get(key).unwrap().kernel_owned());
        assert!(slab.get(key).unwrap().take_waker().is_none());
        let done = slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert!(done.deferred.is_some());
        assert!(slab.get(key).is_none());
    }

    /// Shutdown, zero-copy: a taken `WaitingFirst` waker goes back to `Submitted` (in flight
    /// until the notification), and a taken `AwaitNotif` waker is not woken by it.
    #[test]
    fn shutdown_take_waker_zero_copy() {
        let mut slab = Slab::new();
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        assert!(slab.get(key).unwrap().take_waker().is_some());
        slab.get(key).unwrap().complete_run(42, IORING_CQE_F_MORE);
        assert!(!woken.load(Ordering::SeqCst));
        assert!(
            slab.get(key).unwrap().kernel_owned(),
            "the notification is still due"
        );
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        assert!(!slab.get(key).unwrap().kernel_owned());

        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_pending());
        slab.get(key).unwrap().complete_run(42, IORING_CQE_F_MORE);
        assert!(woken.swap(false, Ordering::SeqCst));
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_first(&mut cx, &mut None)
            .is_ready());
        assert!(slab
            .get(key)
            .unwrap()
            .poll_zc_notif(&mut cx, &mut None)
            .is_pending());
        assert!(slab.get(key).unwrap().kernel_owned());
        assert!(slab.get(key).unwrap().take_waker().is_some());
        slab.get(key).unwrap().complete_run(0, IORING_CQE_F_NOTIF);
        assert!(!woken.load(Ordering::SeqCst));
        assert!(!slab.get(key).unwrap().kernel_owned());
    }

    /// Shutdown, multishot: the poller's waker can be taken, and the op is kernel-owned until
    /// its final CQE.
    #[test]
    fn shutdown_take_waker_multishot() {
        let mut slab = Slab::new();
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        assert!(slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
            .is_pending());
        assert!(slab.get(key).unwrap().take_waker().is_some());
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert!(!woken.load(Ordering::SeqCst));
        assert!(slab.get(key).unwrap().kernel_owned());
        slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert!(!slab.get(key).unwrap().kernel_owned());
    }

    /// The shutdown marks (finish, cancelled) live in the meta: kept across transitions and
    /// independent of the fd bit.
    #[test]
    fn shutdown_marks_survive_transitions() {
        let (waker, _woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        let mut slab = Slab::new();
        for is_fd in [false, true] {
            let key = slab.insert(MaybeFdLifecycle::new(is_fd, OpKind::Single));
            assert!(!slab.get(key).unwrap().finish_on_shutdown());
            slab.get(key).unwrap().set_finish_on_shutdown();
            assert!(slab
                .get(key)
                .unwrap()
                .poll_op(&mut cx, &mut None)
                .is_pending());
            assert!(slab.get(key).unwrap().finish_on_shutdown());
            assert!(slab.get(key).unwrap().mark_cancelled());
            assert!(
                !slab.get(key).unwrap().mark_cancelled(),
                "only the first mark counts"
            );
            slab.get(key).unwrap().take_waker();
            assert!(slab.get(key).unwrap().finish_on_shutdown());
            assert_eq!(slab.get(key).unwrap().lifecycle.meta().is_fd(), is_fd);
            slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
            assert!(slab.get(key).unwrap().finish_on_shutdown());
            assert_eq!(slab.get(key).unwrap().lifecycle.meta().is_fd(), is_fd);
            assert!(slab
                .get(key)
                .unwrap()
                .poll_op(&mut cx, &mut None)
                .is_ready());
        }

        // Chain members share the bits with the marks without disturbing them.
        let key = slab.insert(MaybeFdLifecycle::new(true, OpKind::Single));
        assert_eq!(slab.get(key).unwrap().shared_members(), 0);
        slab.get(key).unwrap().set_shared_members(2);
        slab.get(key).unwrap().set_finish_on_shutdown();
        assert!(slab.get(key).unwrap().mark_cancelled());
        slab.get(key).unwrap().unmark_cancelled();
        assert!(
            slab.get(key).unwrap().mark_cancelled(),
            "unmarked: marks again"
        );
        assert_eq!(slab.get(key).unwrap().shared_members(), 2);
        assert!(slab.get(key).unwrap().finish_on_shutdown());
        assert!(slab.get(key).unwrap().lifecycle.meta().is_fd());
        slab.get(key)
            .unwrap()
            .set_shared_members(Meta::MEMBERS_MAX + 1);
        assert_eq!(slab.get(key).unwrap().shared_members(), 0);
        assert!(slab.get(key).unwrap().finish_on_shutdown());
    }

    struct Counting(std::rc::Rc<std::cell::Cell<usize>>);

    impl OpAble for Counting {
        const KIND: OpKind = OpKind::Multishot;
        fn uring_op(&mut self) -> io_uring::squeue::Entry {
            io_uring::opcode::Nop::new().build()
        }
        fn discard_cqe(&mut self, _cqe: Cqe) {
            self.0.set(self.0.get() + 1);
        }
    }

    /// Multishot: CQEs queue up, wake the poller, and the op ends with the CQE without F_MORE.
    #[test]
    fn multishot_queue_and_end() {
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
            .is_pending());

        let done = slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(1));
        assert!(woken.load(Ordering::SeqCst));
        let done = slab.get(key).unwrap().complete_run(2, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(2));
        slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert!(slab.get(key).unwrap().multi_finished());

        let next = |slab: &mut Slab<MaybeFdLifecycle>, cx: &mut Context<'_>| match slab
            .get(key)
            .unwrap()
            .poll_multi(cx, &mut MultiLeftovers::default())
        {
            Poll::Ready(Some(cqe)) => cqe.res(),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(next(&mut slab, &mut cx), 1);
        assert_eq!(next(&mut slab, &mut cx), 2);
        assert_eq!(next(&mut slab, &mut cx), -libc::ECANCELED);
        // The final CQE freed the slot.
        assert!(slab.get(key).is_none());
    }

    /// Dropping a multishot handle discards queued CQEs and every later one, and frees the slot
    /// with the final CQE.
    #[test]
    fn multishot_drop_discards() {
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        let count = std::rc::Rc::new(std::cell::Cell::new(0));
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        slab.get(key).unwrap().complete_run(2, IORING_CQE_F_MORE);

        let mut data = Some(Counting(count.clone()));
        assert!(!drop_multi_now(&mut slab, key, &mut data));
        assert!(data.is_none());
        assert_eq!(count.get(), 2);

        let done = slab.get(key).unwrap().complete_run(3, IORING_CQE_F_MORE);
        assert!(done.deferred.is_none());
        assert_eq!(count.get(), 3);
        let done = slab.get(key).unwrap().complete_run(-libc::ECANCELED, 0);
        assert_eq!(count.get(), 4);
        assert!(slab.get(key).is_none());
        // The data lives until the deferred slot is dropped.
        assert_eq!(std::rc::Rc::strong_count(&count), 2);
        drop(done);
        assert_eq!(std::rc::Rc::strong_count(&count), 1);
    }

    /// Coalescing (readiness polls): successful `F_MORE` CQEs merge into one queued CQE whose
    /// result is the OR of their masks; an error or the final CQE is queued on its own.
    #[test]
    fn multishot_coalesce() {
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        slab.get(key).unwrap().set_coalesce();
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
            .is_pending());

        let done = slab.get(key).unwrap().complete_run(0x1, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(1));
        assert!(woken.swap(false, Ordering::SeqCst));
        let done = slab.get(key).unwrap().complete_run(0x4, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(1), "merged into the queued CQE");
        let done = slab.get(key).unwrap().complete_run(0x1, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(1));
        // The final CQE is never merged.
        let done = slab.get(key).unwrap().complete_run(0x2, 0);
        assert_eq!(done.queued, Some(2));

        let mut next = || match slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
        {
            Poll::Ready(Some(cqe)) => (cqe.res(), cqe.more()),
            other => panic!("unexpected {other:?}"),
        };
        assert_eq!(next(), (0x5, true));
        assert_eq!(next(), (0x2, false));
        assert!(slab.get(key).is_none());

        // Taken CQEs are not merged into: after a poll the next one is queued fresh, and an
        // error result is kept apart.
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        slab.get(key).unwrap().set_coalesce();
        slab.get(key).unwrap().complete_run(0x1, IORING_CQE_F_MORE);
        let done = slab
            .get(key)
            .unwrap()
            .complete_run(-libc::EINVAL, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(2));
        let done = slab.get(key).unwrap().complete_run(0x1, IORING_CQE_F_MORE);
        assert_eq!(done.queued, Some(3));
    }

    /// A finished multishot op: `finish_multi` discards what was not taken and frees the slot.
    #[test]
    fn multishot_finish() {
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        let count = std::rc::Rc::new(std::cell::Cell::new(0));
        let mut data = Counting(count.clone());
        slab.get(key).unwrap().complete_run(1, IORING_CQE_F_MORE);
        assert!(!finish_multi_now(&mut slab, key, &mut data));
        slab.get(key).unwrap().complete_run(0, 0);
        assert!(finish_multi_now(&mut slab, key, &mut data));
        assert_eq!(count.get(), 2);
        assert!(slab.get(key).is_none());
    }

    /// #1467: `complete` wakes nobody under the driver's borrow; the waker comes back in
    /// `Completed` and the task is woken only when the driver runs it.
    #[test]
    fn complete_hands_the_waker_out() {
        let mut slab = Slab::new();
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);

        // Single-shot, fast path.
        let key = insert_lifecycle(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_pending());
        // SAFETY: a test result for an op that does not return a fd.
        let done = unsafe { slab.get(key).unwrap().complete(3, 0) };
        assert!(!woken.load(Ordering::SeqCst), "woken under the borrow");
        assert!(done.wake.is_some());
        done.run();
        assert!(woken.swap(false, Ordering::SeqCst));

        // Zero-copy, slow path: the notification wakes the waiter.
        let key = insert_zc(&mut slab);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_op(&mut cx, &mut None)
            .is_pending());
        // SAFETY: as above.
        let done = unsafe { slab.get(key).unwrap().complete(5, IORING_CQE_F_MORE) };
        assert!(done.wake.is_none(), "the result alone does not wake");
        // SAFETY: as above.
        let done = unsafe { slab.get(key).unwrap().complete(0, IORING_CQE_F_NOTIF) };
        assert!(!woken.load(Ordering::SeqCst), "woken under the borrow");
        done.run();
        assert!(woken.swap(false, Ordering::SeqCst));

        // Multishot.
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        assert!(slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
            .is_pending());
        // SAFETY: as above.
        let done = unsafe { slab.get(key).unwrap().complete(1, IORING_CQE_F_MORE) };
        assert!(!woken.load(Ordering::SeqCst), "woken under the borrow");
        done.run();
        assert!(woken.load(Ordering::SeqCst));
    }

    /// #1467: the CQEs of a dropped multishot op are discarded by the driver after its borrow,
    /// not by `complete`; the data stays alive (shared) until the last of them ran.
    #[test]
    fn dropped_multishot_hands_discards_out() {
        let mut slab = Slab::new();
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        let count = std::rc::Rc::new(std::cell::Cell::new(0));
        let mut data = Some(Counting(count.clone()));
        assert!(!drop_multi_now(&mut slab, key, &mut data));

        // SAFETY: a test result for an op that does not return a fd.
        let more = unsafe { slab.get(key).unwrap().complete(7, IORING_CQE_F_MORE) };
        // SAFETY: as above.
        let last = unsafe { slab.get(key).unwrap().complete(-libc::ECANCELED, 0) };
        assert_eq!(count.get(), 0, "discarded under the borrow");
        assert!(slab.get(key).is_none());
        let (shared, cqe) = more.discard.as_ref().unwrap();
        assert_eq!(cqe.res(), 7);
        // The slot that went with the final CQE and both CQEs share the data.
        assert_eq!(std::rc::Rc::strong_count(shared), 3);
        drop(last.deferred);
        more.run();
        assert_eq!(count.get(), 1);
        let last = Completed {
            discard: last.discard,
            ..Completed::default()
        };
        last.run();
        assert_eq!(count.get(), 2);
        assert_eq!(std::rc::Rc::strong_count(&count), 1, "the data is gone");
    }

    /// #1467: dropping a multishot handle moves its waker and queued CQEs out of the slot
    /// (step by step) instead of dropping or discarding them under the driver's borrow.
    #[test]
    fn drop_multi_moves_leftovers_out() {
        let mut slab = Slab::new();
        let count = std::rc::Rc::new(std::cell::Cell::new(0));

        // A slot that holds the poller's waker.
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        let (waker, woken) = flag_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(slab
            .get(key)
            .unwrap()
            .poll_multi(&mut cx, &mut MultiLeftovers::default())
            .is_pending());
        let held = Arc::strong_count(&woken);
        let mut data = Some(Counting(count.clone()));
        let left = match slab.get(key).unwrap().drop_multi(&mut data) {
            DropMulti::Leftovers(left) => left,
            DropMulti::Done { .. } => panic!("the waker must come out first"),
        };
        assert_eq!(Arc::strong_count(&woken), held, "dropped under the borrow");
        left.release(data.as_mut());
        assert_eq!(Arc::strong_count(&woken), held - 1);
        assert!(!woken.load(Ordering::SeqCst), "dropped, not woken");
        match slab.get(key).unwrap().drop_multi(&mut data) {
            DropMulti::Done { slot, cancel } => assert!(slot.is_none() && cancel),
            DropMulti::Leftovers(_) => panic!("nothing left in the slot"),
        }
        assert!(
            data.is_none(),
            "the slot keeps the data until the final CQE"
        );

        // A slot with queued CQEs, finished.
        let key = slab.insert(MaybeFdLifecycle::new(false, OpKind::Multishot));
        // SAFETY: test results for an op that does not return a fd.
        drop(unsafe { slab.get(key).unwrap().complete(1, IORING_CQE_F_MORE) });
        // SAFETY: as above.
        drop(unsafe { slab.get(key).unwrap().complete(2, 0) });
        let mut data = Some(Counting(count.clone()));
        let left = match slab.get(key).unwrap().drop_multi(&mut data) {
            DropMulti::Leftovers(left) => left,
            DropMulti::Done { .. } => panic!("the queued CQEs must come out first"),
        };
        assert_eq!(count.get(), 0, "discarded under the borrow");
        left.release(data.as_mut());
        assert_eq!(count.get(), 2);
        match slab.get(key).unwrap().drop_multi(&mut data) {
            DropMulti::Done { slot, cancel } => assert!(slot.is_some() && !cancel),
            DropMulti::Leftovers(_) => panic!("nothing left in the slot"),
        }
        assert!(slab.get(key).is_none());
        assert!(data.is_some(), "a finished op does not keep the data");
    }
}
