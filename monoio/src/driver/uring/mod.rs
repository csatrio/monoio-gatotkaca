//! Monoio Uring Driver.

#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    cell::UnsafeCell,
    io,
    mem::{ManuallyDrop, MaybeUninit},
    os::unix::prelude::{AsRawFd, RawFd},
    rc::Rc,
    sync::atomic::{AtomicU64, Ordering},
    task::{Context, Poll},
    time::Duration,
};

use io_uring::{opcode, squeue, types, types::Timespec, EnterFlags, IoUring};
pub(crate) use lifecycle::ZcFirst;
use lifecycle::{DropMulti, MaybeFdLifecycle, MultiLeftovers, SharedDiscard};
pub(crate) use lifecycle::{PreTake, Taken};

use super::{
    op::{CompletionMeta, Op, OpAble, OpKind},
    raw::Cqe,
    util::timespec,
    Driver, Inner,
};
use crate::utils::slab::Slab;

mod ignored;
mod lifecycle;
pub(crate) use ignored::IgnoredData;
#[cfg(feature = "sync")]
pub(crate) mod waker;
#[cfg(feature = "signal")]
pub(crate) use waker::UnparkHandle;

pub(crate) const TIMEOUT_USERDATA: u64 = u64::MAX - 1;
#[cfg(feature = "sync")]
pub(crate) const EVENTFD_USERDATA: u64 = u64::MAX - 2;
/// `user_data` of the driver's own `LINK_TIMEOUT` SQEs: their CQEs are only counted.
const LINK_TIMEOUT_USERDATA: u64 = u64::MAX - 16;

/// Tag bit on the `user_data` of a **skipped member**: an SQE pushed with `CQE_SKIP_SUCCESS`
/// as a member of a linked chain that shares **one slab slot** (the head of a
/// `send_then_recv` pair, `op/send_recv.rs`; every member but the last of a `submit_chain`
/// with the skip shape, `chain.rs`). Such a member posts a CQE only when it failed, and the
/// members after it then post nothing (KV2), so the chain gets exactly one CQE: the last
/// member's (untagged `user_data = index`) or a skipped member's. The slot index alone cannot
/// say which; the tag and the member's position do: a tagged `user_data` is
/// `SKIP_MEMBER_TAG | member << 32 | index` ([`tagged_user_data`]).
///
/// Why bit 61: the driver's slab indices are far below it, `uring::user_data` ids live at
/// `0b10` in the top two bits (so `>> 61` gives `0b100`/`0b101`), the doorbells at
/// `0b1101`/`0b1110` of the top four (`>> 61` gives `0b110`/`0b111`), and the driver's own
/// cancel/timeout/eventfd values have every top bit set. So `>> 61 == 0` selects a plain op
/// (one test, as `>> 62 == 0` did before) and `>> 61 == 1` a skipped member.
pub(crate) const SKIP_MEMBER_TAG: u64 = 1 << 61;
/// Position of the member in a tagged `user_data`, above the 32 bits of the slot index.
const TAG_MEMBER_SHIFT: u32 = 32;

/// In the stored CQE flags of a shared slot: the CQE came from a skipped member (the chain
/// failed there), whose position is in bits 16..31 ([`cqe_member`]). Those bits are the
/// kernel's buffer-id field, which a failed member's CQE does not carry (and a `SEND` never
/// does), so nothing the kernel set is lost below bit 16.
///
/// Why the flags word and not a field of the slot: the dispatcher already hands `flags` to
/// `complete`, and the future already reads them back, so marking the member costs the hot
/// path of ordinary ops nothing (no byte in the slot's `Meta`, no new state).
pub(crate) const MEMBER_CQE_FLAG: u32 = 1 << 31;
const MEMBER_FLAG_SHIFT: u32 = 16;
/// Members fit 15 bits: a chain is at most one SQ (the kernel's `IORING_MAX_ENTRIES` is
/// 32768), checked by `reserve_sqes`.
const MEMBER_FLAG_MASK: u32 = 0x7fff;

/// The `user_data` of skipped member `member` of the chain at slot `index`.
#[inline]
fn tagged_user_data(index: usize, member: usize) -> u64 {
    debug_assert!(index < 1 << TAG_MEMBER_SHIFT && member as u32 <= MEMBER_FLAG_MASK);
    SKIP_MEMBER_TAG | (member as u64) << TAG_MEMBER_SHIFT | index as u64
}

/// Which member posted the CQE stored in a shared slot: `None` for the last member (the chain
/// succeeded up to it), else the position of the skipped member that failed.
#[inline]
pub(crate) fn cqe_member(flags: u32) -> Option<usize> {
    (flags & MEMBER_CQE_FLAG != 0)
        .then_some(((flags >> MEMBER_FLAG_SHIFT) & MEMBER_FLAG_MASK) as usize)
}

/// The kernel's CQE flags of a skipped member's completion (the tag and the member position
/// stripped; its buffer-id field is not kept).
#[inline]
pub(crate) fn tagged_cqe_flags(flags: u32) -> u32 {
    flags & ((1 << MEMBER_FLAG_SHIFT) - 1)
}

// `IORING_SETUP_*` flags (the `io-uring` crate has no accessor for them).
const SETUP_IOPOLL: u32 = 1 << 0;
const SETUP_SQPOLL: u32 = 1 << 1;
const SETUP_COOP_TASKRUN: u32 = 1 << 8;
const SETUP_TASKRUN_FLAG: u32 = 1 << 9;
const SETUP_DEFER_TASKRUN: u32 = 1 << 13;

// `io_uring_register` opcodes for ring fd registration.
const REGISTER_RING_FDS: libc::c_uint = 20;
const UNREGISTER_RING_FDS: libc::c_uint = 21;

/// `IORING_CQE_F_NOTIF`: the notification CQE of a zero-copy send.
const CQE_F_NOTIF: u32 = 1 << 3;

/// `IORING_NOTIF_USAGE_ZC_COPIED`: set in the result of a notification CQE when the kernel copied
/// the data of that zero-copy send after all (or never used zero-copy for it), for sends with
/// `IORING_SEND_ZC_REPORT_USAGE`, which every zero-copy send of this driver sets.
const NOTIF_USAGE_ZC_COPIED: u32 = 1 << 31;

/// Process-wide count of zero-copy notification CQEs, see [`zero_copy_usage`](super::zero_copy_usage).
pub(super) static ZC_NOTIFICATIONS: AtomicU64 = AtomicU64::new(0);
/// Process-wide count of notification CQEs that carried `IORING_NOTIF_USAGE_ZC_COPIED`.
pub(super) static ZC_COPIED: AtomicU64 = AtomicU64::new(0);

/// How often a full SQ is flushed before pushing an SQE gives up.
const PUSH_RETRIES: usize = 8;

/// CQEs `tick` copies out of the ring at a time.
const CQE_BATCH: usize = 32;
/// How many CQEs ahead `tick` prefetches op slots.
const PREFETCH_AHEAD: usize = 4;
/// How many wakes ahead `run_deferred` prefetches the task a collected waker will wake.
const PREFETCH_TASK_AHEAD: usize = 2;

/// The file a cancel-by-fd targets.
#[derive(Clone, Copy, Debug)]
#[allow(dead_code)]
pub(crate) enum CancelTarget {
    /// A plain file descriptor.
    Fd(RawFd),
    /// A slot of the ring's registered file table.
    Fixed(u32),
}

/// Extra driver settings from the runtime builder.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct DriverOptions {
    /// Register the ring fd (`IORING_REGISTER_RING_FDS`).
    pub(crate) register_ring_fd: bool,
    /// Batching wait: wait up to this long for `min_wait_batch` CQEs.
    pub(crate) min_wait: Option<Duration>,
    /// CQEs a batching wait waits for.
    pub(crate) min_wait_batch: u32,
    /// Skip `io_uring_enter` in [`Driver::submit`] when there is nothing to submit.
    pub(crate) skip_empty_enter: bool,
    /// Bounded drain of deferred task work after a waiting enter.
    drain: TaskrunDrain,
    /// Flush the SQ once this many SQEs are queued (0: only when it is full); `None`:
    /// [`DEFAULT_SUBMIT_BATCH`] on rings without `DEFER_TASKRUN`, off on those.
    pub(crate) submit_batch: Option<u32>,
}

impl DriverOptions {
    /// `RuntimeBuilder::drain_taskrun`.
    pub(crate) fn drain_taskrun(&mut self, max: u32) {
        self.drain = match max {
            0 => TaskrunDrain::Off,
            max => TaskrunDrain::AfterTick(max),
        };
    }
}

/// What `inner_park` does after its waiting enter when the kernel still flags task work
/// (`IORING_SQ_TASKRUN`). Only ever on on a `DEFER_TASKRUN` ring with `TASKRUN_FLAG`, see
/// [`EnterConfig::new`]. The bound is a number of extra `io_uring_enter` calls per park.
///
/// A second variant (a drain before the first tick, each enter with `min_complete` = the
/// unreaped CQEs so that the kernel's per-run cap grows with the backlog) was built and measured
/// in round 3 (r3-drain.md, G1.md): it drains everything at once and turns a `defer_taskrun`
/// ring with many connections into the one-round-per-sweep regime of `coop_taskrun` (−13% at
/// 2000 connections). It was removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum TaskrunDrain {
    /// One enter per park (the default).
    #[default]
    Off,
    /// After the first tick: `enter(GETEVENTS, min_complete = 0)` then `tick()`, while the flag
    /// is set. Each enter runs at most 20 task-work items (Linux 6.13+).
    AfterTick(u32),
}

/// Counters of an [`IoUringDriver`], see [`IoUringDriver::stats`]. Needs the `metrics` feature.
///
/// They count from the creation of the driver or the last
/// [`reset_stats`](IoUringDriver::reset_stats). Kernel async worker (io-wq) punts are not visible
/// here: use the `io_uring:io_uring_queue_async_work` tracepoint for those.
#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DriverStats {
    /// `io_uring_enter` calls that only submit (the drain enters of `drain_enters` included).
    pub enter_submit: u64,
    /// `io_uring_enter` calls that wait for completions.
    pub enter_wait: u64,
    /// `io_uring_enter` calls skipped because there was nothing to do (see `skip_empty_enter`).
    pub enter_skipped: u64,
    /// Waiting `io_uring_enter` calls (a park that slept; counted in `enter_wait`) after which
    /// the SQ ring's `IORING_SQ_TASKRUN` flag was set once the CQEs of that enter were reaped:
    /// the kernel still (or again) had task work for this ring although the wait had just
    /// returned, and its completions wait for the next enter. Always 0 on a ring without
    /// `taskrun_flag` (which `defer_taskrun()` sets), since the kernel never raises the flag
    /// there.
    pub enter_left_taskrun: u64,
    /// Extra, non-waiting `io_uring_enter` calls made by
    /// [`drain_taskrun`](crate::RuntimeBuilder::drain_taskrun) after a waiting enter that left
    /// task work (also counted in `enter_submit`). At most `max` per park, so
    /// `drain_enters / enter_left_taskrun` is the average drain length. The CQEs such an enter
    /// delivers are reaped before the tasks run again: in `op_ticks_by_opcode` they count for
    /// the tick of the park (bucket 0 for an op submitted by that park's enter), and each drain
    /// pass adds its own entry to `cqes_per_tick`. Without `drain_taskrun` it only counts the
    /// enters that submit to a ring that is not being driven (a socket dropped outside of
    /// `block_on`).
    pub drain_enters: u64,
    /// SQEs the kernel consumed (sum of the `io_uring_enter` results).
    pub sqes_submitted: u64,
    /// CQEs reaped.
    pub cqes_reaped: u64,
    /// CQEs reaped per tick, in buckets: 0, 1, 2-3, 4-7, 8-15, 16-31, 32+.
    pub cqes_per_tick: [u64; 7],
    /// Times the SQ was full and flushed to the kernel before a push.
    pub sq_full_flushes: u64,
    /// Submits retried after `EBUSY`/`EAGAIN`.
    pub busy_retries: u64,
    /// AsyncCancel SQEs pushed.
    pub cancels_pushed: u64,
    /// Cancels dropped because the SQ stayed full.
    pub cancels_lost: u64,
    /// CQEs the kernel dropped because the CQ was full. This is the kernel's own counter, read
    /// by [`stats`](IoUringDriver::stats); [`reset_stats`](IoUringDriver::reset_stats) does not
    /// clear it.
    pub cq_overflow: u64,
    /// Enters made while the kernel flagged overflowed CQEs (`IORING_SQ_CQ_OVERFLOW`). With
    /// `IORING_FEAT_NODROP` (5.5+) a full CQ does not drop CQEs: the kernel keeps them in a
    /// side list and flushes them into the CQ on a later enter, which `cq_overflow` does not
    /// count. Nonzero means the CQ is too small for the burst (raise `cq_size`).
    pub cq_overflow_seen: u64,
    /// Operations submitted by the driver (including `uring::submit`), indexed by the SQE opcode
    /// (`opcode::Nop::CODE`, ...). Opcodes from 63 up share the last slot. SQEs pushed through
    /// `uring::with_ring` and the driver's own cancel, timeout and eventfd SQEs are not counted.
    pub ops_by_opcode: [u64; 64],
    /// CQEs of multishot operations (`uring::submit_multishot`, `accept_multi`, `recv_multi`),
    /// including those discarded after their handle was dropped.
    pub multishot_cqes: u64,
    /// Longest per-op CQE queue of a multishot operation seen: how far a consumer fell behind.
    pub multishot_queue_high_water: u64,
    /// Linked chains pushed by `uring::submit_chain` (each SQE is also counted in
    /// `ops_by_opcode`).
    pub chains_submitted: u64,
    /// Link timeouts (`read_with_deadline`, `uring::submit_with_timeout`, ...) that fired and
    /// cancelled their operation.
    pub link_timeouts: u64,
    /// Zero-copy sends submitted (`IORING_OP_SEND_ZC`, `IORING_OP_SENDMSG_ZC`) by the
    /// `write_zc`/`write_bytes_zc`/`send_zc*`/`send_vectored_zc` methods.
    pub zc_sends: u64,
    /// Zero-copy notification CQEs (`IORING_CQE_F_NOTIF`: the kernel released a buffer) of
    /// the driver's own ops.
    pub zc_notifs: u64,
    /// Cancel-by-fd SQEs (`IORING_ASYNC_CANCEL_FD | IORING_ASYNC_CANCEL_ALL`) pushed by
    /// `cancel_all`. Not included in `cancels_pushed`.
    pub cancel_fd_pushed: u64,
    /// In-flight ops dropped whose data was kept inline in the op slot (no allocation).
    pub ignored_inline: u64,
    /// In-flight ops dropped whose data was too large for the slot and was boxed.
    pub ignored_boxed: u64,
    /// Completion latency in driver ticks, per SQE opcode (indexed like `ops_by_opcode`), in
    /// buckets: `[0]` reaped by the first tick after the enter that submitted the SQE, `[1]`
    /// one tick later, `[2]` 2-3 ticks later, `[3]` 4 or more. Counts the first CQE of each op
    /// pushed by the driver (`ops_by_opcode`'s ops; for zero-copy sends the send result, for
    /// multishot ops the first CQE). No clock is read.
    ///
    /// An op the kernel completes inline (during `io_uring_enter`) lands in `[0]`. An op punted
    /// to an io-wq worker, or waiting for a device or the network, usually lands in `[1]` or
    /// later *when the loop keeps ticking meanwhile* (other tasks ready). A loop that parks
    /// right after the submit waits in that same enter, so a slow op also lands in `[0]` then:
    /// compare opcodes under load, not in an idle loop.
    pub op_ticks_by_opcode: [[u64; lifecycle::OP_TICK_BUCKETS]; 64],
}

/// `DriverStats` is all `u64`s: this many. Checked against the struct in metrics builds, so the
/// `metrics_off` test can tell without the type that the driver holds no counters.
const DRIVER_STATS_U64S: usize = 22 + 7 + 64 + 4 * 64;
#[cfg(feature = "metrics")]
const _: () = assert!(lifecycle::OP_TICK_BUCKETS == 4);
#[cfg(feature = "metrics")]
const _: () = assert!(std::mem::size_of::<DriverStats>() == DRIVER_STATS_U64S * 8);

/// Sizes for the `metrics_off` / `driver_stats` tests. Not API.
#[doc(hidden)]
pub mod layout {
    /// `size_of::<DriverStats>()` (whether or not the type is compiled in).
    pub const DRIVER_STATS_SIZE: usize = super::DRIVER_STATS_U64S * 8;
    /// `size_of` the driver's inner state, which holds the counters with `metrics`.
    pub const URING_INNER_SIZE: usize = std::mem::size_of::<super::UringInner>();
    /// Whether the driver state holds a `DriverStats` (the `metrics` feature).
    pub const URING_INNER_HAS_STATS: bool = cfg!(feature = "metrics");
}

#[cfg(feature = "metrics")]
impl Default for DriverStats {
    fn default() -> Self {
        DriverStats {
            enter_submit: 0,
            enter_wait: 0,
            enter_skipped: 0,
            enter_left_taskrun: 0,
            drain_enters: 0,
            sqes_submitted: 0,
            cqes_reaped: 0,
            cqes_per_tick: [0; 7],
            sq_full_flushes: 0,
            busy_retries: 0,
            cancels_pushed: 0,
            cancels_lost: 0,
            cq_overflow: 0,
            cq_overflow_seen: 0,
            ops_by_opcode: [0; 64],
            multishot_cqes: 0,
            multishot_queue_high_water: 0,
            chains_submitted: 0,
            link_timeouts: 0,
            zc_sends: 0,
            zc_notifs: 0,
            cancel_fd_pushed: 0,
            ignored_inline: 0,
            ignored_boxed: 0,
            op_ticks_by_opcode: [[0; lifecycle::OP_TICK_BUCKETS]; 64],
        }
    }
}

/// `struct io_uring_getevents_arg` (kernel ABI).
#[repr(C)]
struct GetEventsArg {
    sigmask: u64,
    sigmask_sz: u32,
    min_wait_usec: u32,
    ts: u64,
}

/// `struct io_uring_rsrc_update` (kernel ABI).
#[repr(C)]
struct RsrcUpdate {
    offset: u32,
    resv: u32,
    data: u64,
}

/// How the driver enters the ring, fixed when the ring is built (except the batching wait, see
/// [`EnterConfig::set_min_wait`]).
struct EnterConfig {
    /// `IORING_SETUP_*` flags of the ring.
    setup_flags: u32,
    /// Index of the registered ring fd, or -1.
    ring_index: i32,
    /// Batching wait in microseconds (0 = off) and the CQEs it waits for.
    min_wait_usec: u32,
    min_wait_batch: u32,
    /// `Driver::submit` may skip `io_uring_enter` when the SQ is empty.
    skip_empty_enter: bool,
    /// Drain after a waiting enter; `Off` unless the ring is DEFER_TASKRUN with TASKRUN_FLAG.
    drain: TaskrunDrain,
    /// SQEs queued before a push flushes the SQ (`submit_batch`; the SQ size when off or with
    /// SQPOLL, whose thread takes the SQEs itself).
    sq_limit: usize,
}

/// Default `submit_batch` of rings without `DEFER_TASKRUN`: measured best at 2000 connections
/// (plain and `coop_taskrun` rings, `reqresp --path eager`: +15% frames/s against flushing only
/// a full SQ; 16 to 64 all within 3%).
const DEFAULT_SUBMIT_BATCH: u32 = 32;

/// Free SQ slots for a push of `n` SQEs before the driver flushes: up to `limit` queued (never
/// below `n`, so a chain longer than the batch still fits an empty SQ), at most the SQ size.
#[inline]
fn sq_free(len: usize, capacity: usize, limit: usize, n: usize) -> usize {
    capacity.min(limit.max(n)).saturating_sub(len)
}

/// The head of the kernel's `struct io_uring_params` (`include/uapi/linux/io_uring.h`, a stable
/// ABI) up to `resv`; the ring offsets that follow are 80 bytes (`io_sqring_offsets` and
/// `io_cqring_offsets`, 40 each).
#[repr(C)]
struct IoUringParamsHead {
    sq_entries: u32,
    cq_entries: u32,
    flags: u32,
    sq_thread_cpu: u32,
    sq_thread_idle: u32,
    features: u32,
    wq_fd: u32,
    resv: [u32; 3],
}

/// Size of the kernel's `struct io_uring_params`.
const IO_URING_PARAMS_SIZE: usize = 120;

// io-uring has no accessor for the setup flags, so `setup_flags` reads them through the kernel
// layout. These fail to compile if `io_uring::Parameters` stops being the bare kernel struct
// (a changed size, or an alignment below the mirror's) or if the head mirror is wrong.
const _: () = {
    assert!(std::mem::size_of::<io_uring::Parameters>() == IO_URING_PARAMS_SIZE);
    assert!(std::mem::align_of::<io_uring::Parameters>() >= std::mem::align_of::<u32>());
    assert!(std::mem::size_of::<IoUringParamsHead>() == 40);
    assert!(std::mem::size_of::<IoUringParamsHead>() <= IO_URING_PARAMS_SIZE);
    assert!(std::mem::align_of::<IoUringParamsHead>() == std::mem::align_of::<u32>());
    assert!(std::mem::offset_of!(IoUringParamsHead, flags) == 8);
};

/// `io_uring_params.flags` of a built ring (the `IORING_SETUP_*` bits the kernel accepted).
fn setup_flags(params: &io_uring::Parameters) -> u32 {
    // SAFETY: `Parameters` is `#[repr(transparent)]` over the kernel's `struct io_uring_params`
    // (documented by io-uring: "a transparent wrapper over the system structure"); the const
    // block above checks its size (120) and alignment (at least 4). `IoUringParamsHead` is the `repr(C)`
    // prefix of that struct (40 bytes, align 4, all `u32`, so any bit pattern is valid), and
    // the reference lives no longer than `params`.
    let head = unsafe { &*(params as *const io_uring::Parameters as *const IoUringParamsHead) };
    // The fields io-uring does expose must agree with the mirror; catches a reordered struct.
    debug_assert_eq!(head.sq_entries, params.sq_entries());
    debug_assert_eq!(head.cq_entries, params.cq_entries());
    debug_assert_eq!(head.flags & SETUP_SQPOLL != 0, params.is_setup_sqpoll());
    debug_assert_eq!(head.flags & SETUP_IOPOLL != 0, params.is_setup_iopoll());
    head.flags
}

impl EnterConfig {
    fn new(uring: &IoUring, opts: DriverOptions) -> Self {
        let params = uring.params();
        let setup_flags = setup_flags(params);

        // Without the TASKRUN flag, a COOP/DEFER_TASKRUN ring only runs its task work when we
        // enter, and we can't tell when that is needed. IOPOLL needs an enter to reap.
        let skip_empty_enter = opts.skip_empty_enter
            && setup_flags & SETUP_IOPOLL == 0
            && (setup_flags & SETUP_TASKRUN_FLAG != 0
                || setup_flags & (SETUP_COOP_TASKRUN | SETUP_DEFER_TASKRUN) == 0);

        // The batching wait needs IORING_FEAT_MIN_TIMEOUT (6.12+); ignored otherwise.
        let (min_wait_usec, min_wait_batch) = if params.is_feature_min_timeout() {
            Self::min_wait_values(opts.min_wait, opts.min_wait_batch)
        } else {
            (0, 0)
        };

        // The drain relies on two things only this kind of ring has: completions are run
        // nowhere but inside an enter with GETEVENTS (DEFER_TASKRUN), and the kernel says when
        // some are left (TASKRUN_FLAG). On a COOP_TASKRUN ring any kernel entry of the thread
        // runs all of them, so there is nothing to drain.
        const DRAINABLE: u32 = SETUP_DEFER_TASKRUN | SETUP_TASKRUN_FLAG;
        let drain = if setup_flags & DRAINABLE == DRAINABLE {
            opts.drain
        } else {
            TaskrunDrain::Off
        };

        // Registration fails on kernels before 5.18; we then keep using the plain fd.
        let ring_index = if opts.register_ring_fd {
            register_ring_fd(uring.as_raw_fd()).unwrap_or(-1)
        } else {
            -1
        };

        // On a DEFER_TASKRUN ring a mid-round flush is an enter that also runs deferred task
        // work (the kernel flags it), i.e. an unbounded `drain_taskrun`: not by default there.
        let batch = opts
            .submit_batch
            .unwrap_or(if setup_flags & SETUP_DEFER_TASKRUN != 0 {
                0
            } else {
                DEFAULT_SUBMIT_BATCH
            });
        let sq_limit = if batch == 0 || setup_flags & SETUP_SQPOLL != 0 {
            usize::MAX
        } else {
            batch as usize
        };
        EnterConfig {
            setup_flags,
            ring_index,
            min_wait_usec,
            min_wait_batch,
            skip_empty_enter,
            drain,
            sq_limit,
        }
    }

    /// `(min_wait_usec, min_wait_batch)` for a batching wait of `wait` for `batch` CQEs; `(0, 0)`
    /// (off) for `None` or a batch below 2, which is what a plain wait does anyway.
    fn min_wait_values(wait: Option<Duration>, batch: u32) -> (u32, u32) {
        match wait {
            Some(d) if batch > 1 => (d.as_micros().clamp(1, u32::MAX as u128) as u32, batch),
            _ => (0, 0),
        }
    }

    /// Change the batching wait at run time (`uring::set_min_wait`). `supported` is
    /// `IORING_FEAT_MIN_TIMEOUT`; turning it off always works.
    fn set_min_wait(
        &mut self,
        supported: bool,
        wait: Option<Duration>,
        batch: u32,
    ) -> io::Result<()> {
        let (usec, batch) = Self::min_wait_values(wait, batch);
        if usec != 0 && !supported {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "min_wait needs IORING_FEAT_MIN_TIMEOUT (Linux 6.12+)",
            ));
        }
        self.min_wait_usec = usec;
        self.min_wait_batch = batch;
        Ok(())
    }

    /// A DEFER_TASKRUN ring without the TASKRUN flag: every enter must get events, since we
    /// can't see whether task work is pending.
    fn always_get_events(&self) -> bool {
        self.setup_flags & (SETUP_DEFER_TASKRUN | SETUP_TASKRUN_FLAG) == SETUP_DEFER_TASKRUN
    }
}

/// Register `fd` in the current thread's ring fd table and return its index.
fn register_ring_fd(fd: RawFd) -> io::Result<i32> {
    let mut up = RsrcUpdate {
        offset: u32::MAX,
        resv: 0,
        data: fd as u64,
    };
    // SAFETY: `io_uring_register(IORING_REGISTER_RING_FDS)` with `nr_args = 1` reads and writes one
    // `struct io_uring_rsrc_update`; `up` is a live mutable local of that `repr(C)` layout that
    // outlives the call, and `fd` is the ring fd just built (a bad fd only makes the call fail).
    let ret = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            fd,
            REGISTER_RING_FDS,
            &mut up as *mut RsrcUpdate,
            1,
        )
    };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(up.offset as i32)
}

/// How long the driver's drop lets the ops marked to finish (staged file writes, see
/// `Op::finish_on_shutdown`) run before it cancels them like the others.
const SHUTDOWN_FINISH_WAIT: Duration = Duration::from_secs(10);

/// How long the driver's drop then waits for the last CQEs of the cancelled ops. An op still in
/// flight after that keeps its data for good (leaked): the kernel may still use it.
const SHUTDOWN_CANCEL_WAIT: Duration = Duration::from_secs(2);

/// The longest single wait for CQEs during the shutdown (a round of drops runs between two).
const SHUTDOWN_POLL: Duration = Duration::from_millis(10);

/// Driver with uring.
pub struct IoUringDriver {
    inner: Rc<UnsafeCell<UringInner>>,

    // The ring's id (its runtime's id): `driver::ring`, and the remote-waker queue on drop.
    thread_id: usize,
}

pub(crate) struct UringInner {
    /// In-flight operations
    ops: Ops,

    // Used as timeout buffer
    timespec: Timespec,

    // Used as read eventfd buffer. Boxed: if the read is still in flight when the ring closes
    // (`final_drain` at its deadline), the box is leaked rather than freed with this struct.
    #[cfg(feature = "sync")]
    eventfd_read_dst: Box<[u8; 8]>,

    /// IoUring bindings
    pub(super) uring: ManuallyDrop<IoUring>,

    /// Shared waker
    #[cfg(feature = "sync")]
    shared_waker: std::sync::Arc<waker::EventWaker>,

    // Mark if eventfd is in the ring
    #[cfg(feature = "sync")]
    eventfd_installed: bool,

    // Receiver of the remote-waker queue
    #[cfg(feature = "sync")]
    waker_rx: super::thread::WakerReceiver,

    // Keeps the remote-waker queue from running out of senders (never sends)
    #[cfg(feature = "sync")]
    _waker_keepalive: super::thread::WakerSender,

    // The remote-waker queue's arena, held here too: the queue's own handles to it live in the
    // arena's memory, which LeakSanitizer does not scan (see `gk_arena`).
    #[cfg(feature = "sync")]
    _waker_arena: super::gk_arena::ChannelArena,

    // Uring support ext_arg
    ext_arg: bool,

    /// CQEs of operations the user pushed through `uring::with_ring`.
    pub(super) external: super::raw::ExternalCqes,

    /// Enter settings.
    cfg: EnterConfig,

    /// SQEs the kernel consumed (sum of the `io_uring_enter` results), never reset. State, not
    /// a counter: `msg_ring_nowait` uses it to know when its SQEs were consumed.
    sqes_consumed: u64,

    /// Counters, see [`IoUringDriver::stats`].
    #[cfg(feature = "metrics")]
    stats: DriverStats,

    /// Ticks so far (wrapping), for `DriverStats::op_ticks_by_opcode`.
    #[cfg(feature = "metrics")]
    tick: u32,

    /// Finished slots of dropped ops, dropped by [`run_deferred`] once the driver holds no
    /// state: dropping op data may call back into the driver.
    deferred: Vec<MaybeFdLifecycle>,

    /// Wakers of completed ops (and remote wakes), woken by [`run_deferred`] once the driver
    /// holds no state: a waker may call back into the driver (#1467). With each, the result of
    /// the CQE that woke it when `small_io_priority` is on (see [`wake_with_hint`]).
    wakes: Vec<(std::task::Waker, Option<i32>)>,

    /// CQEs of dropped multishot ops, discarded with the op data by [`run_deferred`] once the
    /// driver holds no state: `discard_cqe` is op code (#1467).
    discards: Vec<(SharedDiscard, Cqe)>,

    /// Doorbells rung by `MSG_RING`, see `driver::doorbell`.
    pub(super) doorbells: super::doorbell::Doorbells,

    /// The id of the runtime (and ring) this driver belongs to: its tasks' owner id, for the
    /// shutdown drain (`task::drop_wakes_of`).
    runtime_id: usize,

    /// The shutdown drain hit its deadline with ops still in flight: `final_drain` does not
    /// wait for them again.
    drain_timed_out: bool,
    // When the runtime's drop started waiting for the ops marked to finish
    // (`finish_marked_ops`): the drain's wait for them ends at the same deadline.
    shutdown_since: Option<std::time::Instant>,
}

// When dropping the driver, all in-flight operations must have completed. This
// type wraps the slab and ensures that, on drop, the slab is empty.
struct Ops {
    slab: Slab<MaybeFdLifecycle>,
}

impl IoUringDriver {
    pub(crate) const DEFAULT_ENTRIES: u32 = 1024;

    #[cfg(not(feature = "sync"))]
    pub(crate) fn new_with_entries(
        urb: &io_uring::Builder,
        entries: Option<u32>,
        opts: DriverOptions,
    ) -> io::Result<IoUringDriver> {
        let uring = ManuallyDrop::new(urb.build(entries.unwrap_or(Self::DEFAULT_ENTRIES))?);

        let inner = Rc::new(UnsafeCell::new(UringInner {
            ops: Ops::new(),
            timespec: Timespec::new(),
            ext_arg: uring.params().is_feature_ext_arg(),
            cfg: EnterConfig::new(&uring, opts),
            uring,
            external: Default::default(),
            sqes_consumed: 0,
            #[cfg(feature = "metrics")]
            stats: DriverStats::default(),
            #[cfg(feature = "metrics")]
            tick: 0,
            deferred: Vec::new(),
            wakes: Vec::new(),
            discards: Vec::new(),
            runtime_id: crate::builder::BUILD_THREAD_ID.with(|id| *id),
            drain_timed_out: false,
            shutdown_since: None,
            doorbells: Default::default(),
        }));

        let thread_id = crate::builder::BUILD_THREAD_ID.with(|id| *id);
        super::ring::register(thread_id, &inner);
        Ok(IoUringDriver { inner, thread_id })
    }

    #[cfg(feature = "sync")]
    pub(crate) fn new_with_entries(
        urb: &io_uring::Builder,
        entries: Option<u32>,
        opts: DriverOptions,
    ) -> io::Result<IoUringDriver> {
        let uring = ManuallyDrop::new(urb.build(entries.unwrap_or(Self::DEFAULT_ENTRIES))?);

        // Create eventfd and register it to the ring.
        let waker = {
            let fd = crate::syscall!(eventfd@RAW(0, libc::EFD_CLOEXEC))?;
            // SAFETY: `fd` was just returned by `eventfd` (checked for errors above) and nothing
            // else owns it, so the `File` takes sole ownership and closes it once.
            unsafe {
                use std::os::unix::io::FromRawFd;
                std::fs::File::from_raw_fd(fd)
            }
        };

        let cfg = EnterConfig::new(&uring, opts);
        // Wakes are posted into the ring itself, except on DEFER_TASKRUN, which waits on a
        // futex where the kernel has `FUTEX_WAIT` (see `waker`).
        let defer = cfg.setup_flags & SETUP_DEFER_TASKRUN != 0;
        let post_to = (!defer).then(|| uring.as_raw_fd());
        let use_futex = defer && crate::driver::kernel::has_futex_wait();
        let shared_waker = std::sync::Arc::new(waker::EventWaker::new(waker, post_to, use_futex));
        // Unbounded: nodes live in a lazily mapped arena that grows as needed.
        let (waker_queue, waker_rx, waker_keepalive) =
            super::thread::waker_queue(shared_waker.clone())?;
        let waker_arena = waker_queue.memory().clone();

        let inner = Rc::new(UnsafeCell::new(UringInner {
            ops: Ops::new(),
            timespec: Timespec::new(),
            ext_arg: uring.params().is_feature_ext_arg(),
            cfg,
            uring,
            shared_waker,
            eventfd_installed: false,
            eventfd_read_dst: Box::new([0_u8; 8]),
            waker_rx,
            _waker_keepalive: waker_keepalive,
            _waker_arena: waker_arena,
            external: Default::default(),
            sqes_consumed: 0,
            #[cfg(feature = "metrics")]
            stats: DriverStats::default(),
            #[cfg(feature = "metrics")]
            tick: 0,
            deferred: Vec::new(),
            wakes: Vec::new(),
            discards: Vec::new(),
            runtime_id: crate::builder::BUILD_THREAD_ID.with(|id| *id),
            drain_timed_out: false,
            shutdown_since: None,
            doorbells: Default::default(),
        }));

        let thread_id = crate::builder::BUILD_THREAD_ID.with(|id| *id);
        super::ring::register(thread_id, &inner);
        let driver = IoUringDriver { inner, thread_id };

        super::thread::register_waker_sender(thread_id, waker_queue);
        Ok(driver)
    }

    /// The ring's id (`driver::ring`).
    pub(crate) fn ring_id(&self) -> super::ring::RingId {
        self.thread_id
    }

    pub(super) fn handle(&self) -> Inner {
        Inner(self.inner.clone())
    }

    /// The driver's counters (cheap: a copy of a few plain integers, plus one read of the
    /// kernel's CQ overflow counter). Needs the `metrics` feature.
    ///
    /// With the timer enabled, reach it with `runtime.driver().inner().stats()`; inside the
    /// runtime, [`crate::driver_stats`] works too.
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub fn stats(&self) -> DriverStats {
        // SAFETY: the driver is single-threaded (`Rc`, `!Send`) and this public method is called by
        // user code, never while the driver borrows its state (park/tick/reap); the borrow only
        // reads the counters and ends with the expression, nothing in it calls back into the
        // driver.
        unsafe { (*self.inner.get()).stats() }
    }

    /// Reset the counters to zero (except [`DriverStats::cq_overflow`]). Needs the `metrics`
    /// feature.
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub fn reset_stats(&self) {
        // SAFETY: the driver is single-threaded (`Rc`, `!Send`) and this public method is called by
        // user code, never while the driver borrows its state (park/tick/reap); the borrow only
        // resets the counters and ends with the expression, nothing in it calls back into the
        // driver.
        unsafe { (*self.inner.get()).reset_stats() }
    }

    /// Whether the ring fd is registered (asked with `RuntimeBuilder::register_ring_fd` and
    /// supported by the kernel, 5.18+).
    pub fn is_ring_fd_registered(&self) -> bool {
        // SAFETY: the driver is single-threaded (`Rc`, `!Send`) and this public method is called by
        // user code, never while the driver borrows its state (park/tick/reap); the borrow only
        // reads one config field and ends with the expression, nothing in it calls back into the
        // driver.
        unsafe { (*self.inner.get()).cfg.ring_index >= 0 }
    }

    // Flush to make enough space
    fn flush_space(inner: &mut UringInner, need: usize) -> io::Result<()> {
        let sq = inner.uring.submission();
        debug_assert!(sq.capacity() >= need);
        if sq_free(sq.len(), sq.capacity(), inner.cfg.sq_limit, need) < need {
            drop(sq);
            metric!(inner.stats.sq_full_flushes += 1);
            inner.submit()?;
        }
        Ok(())
    }

    #[cfg(feature = "sync")]
    fn install_eventfd(&self, inner: &mut UringInner, fd: RawFd) {
        let entry = if inner.shared_waker.use_futex {
            // FUTEX2_SIZE_U32 | FUTEX2_PRIVATE; the word lives in the `Arc`ed waker, which the
            // driver keeps until the ring is gone.
            const FLAGS: u32 = 0x02 | 128;
            opcode::FutexWait::new(inner.shared_waker.futex.as_ptr(), 0, u32::MAX as u64, FLAGS)
                .build()
        } else {
            opcode::Read::new(
                io_uring::types::Fd(fd),
                inner.eventfd_read_dst.as_mut_ptr(),
                8,
            )
            .build()
        }
        .user_data(EVENTFD_USERDATA);

        let mut sq = inner.uring.submission();
        // SAFETY: the SQE points at the futex word in the `Arc`ed `shared_waker` or at the boxed
        // `eventfd_read_dst`, both owned by `UringInner` until the ring is gone (`final_drain`
        // leaks the box if the read is still in flight); `flush_space` made room for it.
        let _ = unsafe { sq.push(&entry) };
        inner.eventfd_installed = true;
    }

    fn install_timeout(&self, inner: &mut UringInner, duration: Duration) {
        inner.timespec = timespec(duration);
        let entry = opcode::Timeout::new(&inner.timespec as *const Timespec)
            .build()
            .user_data(TIMEOUT_USERDATA);

        let mut sq = inner.uring.submission();
        // SAFETY: the SQE points at `inner.timespec`, a field of the `UringInner` that outlives the
        // ring, so the pointer stays valid; `flush_space` made room. The kernel copies the
        // timespec when it prepares the SQE: without SQPOLL that happens inside the enter the
        // caller makes right after this push, before `install_timeout` can overwrite the field.
        // With SQPOLL the SQ thread may prepare it later, and a following park could rewrite the
        // field first (the wait then uses the newer timeout: a wrong wake time, not a memory
        // error, since the field stays allocated). This path only runs without `ext_arg`
        // (Linux < 5.11), which no `min-kernel-*` build accepts (`check_min_kernel` requires
        // 6.1+), so under min-kernel-6-13 it is unreachable.
        let _ = unsafe { sq.push(&entry) };
    }

    /// Take one waker from the remote-waker queue, under a borrow that ends before it is woken.
    #[cfg(feature = "sync")]
    fn recv_remote_waker(&self) -> Option<std::task::Waker> {
        // SAFETY: called by `park`/`submit` with no borrow of the driver state alive (the runtime
        // calls them between task polls, and they take their own borrow after this one ended);
        // the borrow only pops the queue and ends with the expression.
        unsafe { UringInner::borrow_mut(&self.inner) }
            .waker_rx
            .try_recv()
    }

    fn inner_park(&self, timeout: Option<Duration>) -> io::Result<()> {
        #[allow(unused_mut)]
        let mut need_wait = true;

        // Foreign wakers are taken under short borrows and woken after them: a waker may call
        // back into the driver (#1467).
        #[cfg(feature = "sync")]
        {
            // Process foreign wakers
            while let Some(w) = self.recv_remote_waker() {
                w.wake();
                need_wait = false;
                metric!(crate::runtime_stats::note_remote_wakes(1));
            }

            // Set status as not awake if we are going to sleep
            if need_wait {
                let published = {
                    // SAFETY: as in `recv_remote_waker`; the borrow ends with this block, before
                    // the waker it returns is woken.
                    let mut inner = unsafe { UringInner::borrow_mut(&self.inner) };
                    inner
                        .shared_waker
                        .awake
                        .store(false, std::sync::atomic::Ordering::Release);
                    // Pairs with the fence in `EventWaker` users (timer, Ctrl-C): either they see
                    // `awake == false` and write the eventfd, or we see their change.
                    std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);

                    // Publish the queue's `DriverWaker` and look once more: either a sender sees
                    // it (and, `awake` being false, writes the eventfd) or we take its waker here.
                    // A waker left published while we are awake costs its claimer no write.
                    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
                    match inner.waker_rx.poll_recv(&mut cx) {
                        std::task::Poll::Ready(Ok(w)) => Some(w),
                        _ => None,
                    }
                };
                if let Some(w) = published {
                    w.wake();
                    need_wait = false;
                    metric!(crate::runtime_stats::note_remote_wakes(1));
                    // Take the rest without publishing again.
                    while let Some(w) = self.recv_remote_waker() {
                        w.wake();
                        metric!(crate::runtime_stats::note_remote_wakes(1));
                    }
                }
            }
        }

        // SAFETY: `park` is called by the runtime between task polls, so no other reference into
        // the driver state is alive (single thread, `Rc`), and the borrows above have ended. Nothing
        // under this borrow runs code outside the driver: `tick` leaves the wakers, discards and
        // drops it collects for `run_deferred`, which runs after the borrow ends, as does
        // `deliver` (#1467).
        let mut inner = unsafe { UringInner::borrow_mut(&self.inner) };

        // Wakes or discards left by a reap outside park/submit (a push that made room in the SQ):
        // their tasks are not queued yet, so this park must not sleep.
        if !inner.wakes.is_empty() || !inner.discards.is_empty() {
            need_wait = false;
        }

        if need_wait {
            // Install timeout and eventfd for unpark if sync is enabled
            let inner = &mut *inner;

            // 1. alloc spaces
            let mut space = 0;
            #[cfg(feature = "sync")]
            if !inner.eventfd_installed {
                space += 1;
            }
            if timeout.is_some() {
                space += 1;
            }
            if space != 0 {
                Self::flush_space(inner, space)?;
            }

            // 2.1 install eventfd
            #[cfg(feature = "sync")]
            if !inner.eventfd_installed {
                self.install_eventfd(inner, inner.shared_waker.as_raw_fd());
            }

            // 2.2 install timeout and submit_and_wait with timeout
            if let Some(duration) = timeout {
                match inner.ext_arg {
                    // Submit and Wait with timeout in an TimeoutOp way.
                    // Better compatibility(5.4+).
                    false => {
                        self.install_timeout(inner, duration);
                        inner.enter(1, None)?;
                    }
                    // Submit and Wait with enter args.
                    // Better performance(5.11+).
                    true => {
                        let timespec = timespec(duration);
                        if let Err(e) = inner.enter(1, Some(&timespec)) {
                            if e.raw_os_error() != Some(libc::ETIME) {
                                return Err(e);
                            }
                        }
                    }
                }
            } else {
                // Submit and Wait without timeout
                inner.enter(1, None)?;
            }
        } else {
            // Submit only
            inner.enter(0, None)?;
        }

        // Set status as awake
        #[cfg(feature = "sync")]
        inner
            .shared_waker
            .awake
            .store(true, std::sync::atomic::Ordering::Release);

        // `drain_taskrun`: only after a wait. The submit-only branch (`sync`: a foreign waker
        // made a task ready, so the park did not wait) is the cold path under another name, and
        // like `Driver::submit` it does not drain: a task is ready already, the round starts
        // now, and the next enter follows it.
        let drain = if need_wait {
            inner.cfg.drain
        } else {
            TaskrunDrain::Off
        };

        // Process CQ
        inner.tick()?;
        // Task work the kernel queued after (or left over from) the wait we just returned from.
        metric!(if need_wait && inner.uring.submission().taskrun() {
            inner.stats.enter_left_taskrun += 1;
        });
        // Fetch what the wait left behind, so the tasks see it in this round.
        if let TaskrunDrain::AfterTick(max) = drain {
            inner.drain_after_tick(max);
        }
        drop(inner);
        run_deferred(&self.inner);
        super::raw::deliver(&self.inner);

        Ok(())
    }
}

impl Driver for IoUringDriver {
    /// Enter the driver context. This enables using uring types.
    fn with<R>(&self, f: impl FnOnce() -> R) -> R {
        // TODO(ihciah): remove clone
        let inner = Inner(self.inner.clone());
        super::ring::enter(self.thread_id, &inner, f)
    }

    fn submit(&self) -> io::Result<()> {
        // SAFETY: called by the runtime between task polls, so no other reference into the driver
        // state is alive. Nothing under this borrow runs code outside the driver: `tick` leaves
        // wakers, discards and drops to `run_deferred`, which runs after the borrow ends, as do
        // `deliver` and the foreign wakers (#1467).
        let mut inner = unsafe { UringInner::borrow_mut(&self.inner) };
        if inner.nothing_to_enter() {
            // No enter, but the kernel may still pick buffers from task work.
            super::buf_ring::flush_pending();
            metric!(inner.stats.enter_skipped += 1);
        } else {
            inner.submit()?;
        }
        inner.tick()?;
        drop(inner);
        run_deferred(&self.inner);
        super::raw::deliver(&self.inner);
        // Foreign wakers: a ready queue that never empties never parks, so drain them here too.
        #[cfg(feature = "sync")]
        while let Some(w) = self.recv_remote_waker() {
            w.wake();
            metric!(crate::runtime_stats::note_remote_wakes(1));
        }
        Ok(())
    }

    fn park(&self) -> io::Result<()> {
        self.inner_park(None)
    }

    fn park_timeout(&self, duration: Duration) -> io::Result<()> {
        self.inner_park(Some(duration))
    }

    #[cfg(feature = "sync")]
    type Unpark = waker::UnparkHandle;

    #[cfg(feature = "sync")]
    fn unpark(&self) -> Self::Unpark {
        UringInner::unpark(&self.inner)
    }

    fn finish_marked_ops(&self) {
        let start = std::time::Instant::now();
        loop {
            let wakes = {
                // SAFETY: called by the runtime's drop with the runtime entered, from no code of
                // the driver, so no other borrow of its state is alive; the borrow ends with this
                // block. The reap below collects wakers, woken after it (they only queue tasks,
                // which never run); discards and deferred drops are left to the drain.
                let mut inner = unsafe { UringInner::borrow_mut(&self.inner) };
                inner.shutdown_since.get_or_insert(start);
                let (_, finish) = inner.in_flight();
                if finish == 0 || start.elapsed() >= SHUTDOWN_FINISH_WAIT {
                    return;
                }
                inner.wait_cqes(SHUTDOWN_POLL);
                std::mem::take(&mut inner.wakes)
            };
            for (waker, cqe_res) in wakes {
                wake_with_hint(waker, cqe_res);
            }
        }
    }
}

impl UringInner {
    /// Whether the ring was set up with `IORING_SETUP_DEFER_TASKRUN`.
    pub(crate) fn is_defer_taskrun(&self) -> bool {
        self.cfg.setup_flags & SETUP_DEFER_TASKRUN != 0
    }

    #[cfg(feature = "metrics")]
    pub(super) fn stats(&mut self) -> DriverStats {
        // The kernel's own counter: read on demand, not on every tick.
        self.stats.cq_overflow = self.uring.completion().overflow() as u64;
        self.stats
    }

    #[cfg(feature = "metrics")]
    pub(super) fn reset_stats(&mut self) {
        // `cq_overflow` is read from the kernel by `stats`, so it is never cleared.
        self.stats = DriverStats::default();
    }

    /// SQEs the kernel consumed so far (never reset).
    pub(crate) fn sqes_consumed(&self) -> u64 {
        self.sqes_consumed
    }

    fn tick(&mut self) -> io::Result<()> {
        metric!(self.tick = self.tick.wrapping_add(1));
        self.reap();
        Ok(())
    }

    /// Handle the CQEs in the CQ: the body of a tick. A drain pass of `drain_taskrun` calls it
    /// directly: its CQEs belong to the tick of the park (no task ran in between), so the tick
    /// counter behind `op_ticks_by_opcode` stays.
    fn reap(&mut self) {
        #[cfg(feature = "metrics")]
        let mut n = 0_u64;
        // CQEs are taken in batches so that the op slots of the next CQEs can be prefetched
        // while one is handled: with thousands of ops in flight the slots are cold, and handling
        // them one by one stalls on each miss in turn. Like a single pass over the queue, only
        // the CQEs present on entry are handled.
        let mut buf = [const { MaybeUninit::<io_uring::cqueue::Entry>::uninit() }; CQE_BATCH];
        // `RuntimeBuilder::small_io_priority` (0: off).
        let small_io_max = crate::scheduler::small_io_max();
        let mut left = self.uring.completion().len();
        while left > 0 {
            // Taking the batch publishes the new CQ head (the kernel may reuse those entries).
            let batch = self
                .uring
                .completion()
                .fill(&mut buf[..left.min(CQE_BATCH)]);
            if batch.is_empty() {
                break;
            }
            left -= batch.len();
            for cqe in batch.iter().take(PREFETCH_AHEAD) {
                self.ops.prefetch(cqe.user_data());
            }
            for i in 0..batch.len() {
                if let Some(ahead) = batch.get(i + PREFETCH_AHEAD) {
                    self.ops.prefetch(ahead.user_data());
                }
                let cqe = &batch[i];
                self.handle_cqe(cqe, small_io_max);
                metric!(n += 1);
            }
        }
        metric!(
            self.stats.cqes_reaped += n;
            // Buckets 0, 1, 2-3, 4-7, ...: the bit length of `n`.
            let bucket = (u64::BITS - n.leading_zeros()).min(6) as usize;
            self.stats.cqes_per_tick[bucket] += 1;
        );
    }

    /// Dispatch one CQE by its `user_data`.
    #[inline(always)]
    fn handle_cqe(&mut self, cqe: &io_uring::cqueue::Entry, small_io_max: u32) {
        {
            let index = cqe.user_data();
            match index {
                #[cfg(feature = "sync")]
                EVENTFD_USERDATA => {
                    self.eventfd_installed = false;
                    // Futex mode: armed again only while the word is 0. A waker that stores
                    // 1 after this makes the next wait complete at once (EAGAIN).
                    self.shared_waker
                        .futex
                        .store(0, std::sync::atomic::Ordering::Relaxed);
                }
                // Operations of this driver: `user_data` is a slab index (bit 61 clear: the
                // tail of a `send_then_recv` pair lands here too, it is the pair's plain
                // completion).
                _ if index >> 61 == 0 => {
                    let mut res = cqe.result();
                    if cqe.flags() & CQE_F_NOTIF != 0 {
                        metric!(self.stats.zc_notifs += 1);
                        ZC_NOTIFICATIONS.fetch_add(1, Ordering::Relaxed);
                        // The result of a notification is only the usage report: never an
                        // error. Clear it, or bit 31 would read as a negative errno.
                        if res as u32 & NOTIF_USAGE_ZC_COPIED != 0 {
                            ZC_COPIED.fetch_add(1, Ordering::Relaxed);
                        }
                        res = 0;
                    }
                    metric!(if let Some(mut slot) = self.ops.slab.get(index as _) {
                        if let Some((op, bucket)) = slot.take_op_ticks(self.tick) {
                            self.stats.op_ticks_by_opcode[op][bucket] += 1;
                        }
                    });
                    // SAFETY: the CQE comes from the kernel for the op at `index` (`res` is its
                    // result, or 0 for a notification, which carries no fd).
                    let done = unsafe { self.ops.complete(index as _, res, cqe.flags()) };
                    metric!(if let Some(queued) = done.queued {
                        self.stats.multishot_cqes += 1;
                        let hw = &mut self.stats.multishot_queue_high_water;
                        *hw = (*hw).max(queued as u64);
                    });
                    // The waker is woken later, with the class of this CQE (`small_io_priority`).
                    self.post_complete(done, (small_io_max != 0).then_some(res));
                }
                // A skipped member of a chain on a shared slot failed (the head of a
                // `send_then_recv` pair: a reset peer, a short send). Rare.
                _ if index >> 61 == 1 => self.complete_skipped_member(index, cqe, small_io_max),
                // Operations pushed by the user, see `uring::user_data`.
                _ if index >> 62 == 0b10 => self.external.push(index, cqe),
                // Doorbells: a bell rung by another ring, or our own bell message completing.
                _ if matches!(index >> 60, 0b1101 | 0b1110) => {
                    // The bell's waker is woken by `run_deferred` (#1467).
                    if let Some(waker) = self.doorbells.complete(index, cqe.result()) {
                        self.wakes.push((waker, None));
                    }
                }
                // A link timeout of the driver: `-ETIME` means it fired (and cancelled its op),
                // `-ECANCELED` that the op completed first.
                #[cfg(feature = "metrics")]
                LINK_TIMEOUT_USERDATA if cqe.result() == -libc::ETIME => {
                    self.stats.link_timeouts += 1
                }
                // Driver internal (cancel, timeout) or unknown: nothing waits for it.
                _ => (),
            }
        }
    }

    /// The CQE of a skipped member of a chain on a shared slot (`user_data` tagged with
    /// [`SKIP_MEMBER_TAG`]): that member failed, and the members linked after it post nothing
    /// (`REQ_F_SKIP_LINK_CQES`). This is the chain's only CQE, so it completes the slot like
    /// any single-shot completion, with [`MEMBER_CQE_FLAG`] and the member's position in the
    /// stored flags so that the future knows which member reported. Out of line: the hot
    /// path of `handle_cqe` pays one test for it.
    #[cold]
    #[inline(never)]
    fn complete_skipped_member(
        &mut self,
        tagged: u64,
        cqe: &io_uring::cqueue::Entry,
        small_io_max: u32,
    ) {
        let index = (tagged & (u32::MAX as u64)) as usize;
        let member = ((tagged >> TAG_MEMBER_SHIFT) as u32) & MEMBER_FLAG_MASK;
        metric!(if let Some(mut slot) = self.ops.slab.get(index) {
            if let Some((op, bucket)) = slot.take_op_ticks(self.tick) {
                self.stats.op_ticks_by_opcode[op][bucket] += 1;
            }
        });
        let flags = tagged_cqe_flags(cqe.flags()) | MEMBER_CQE_FLAG | member << MEMBER_FLAG_SHIFT;
        // SAFETY: the CQE comes from the kernel for the chain at `index` (never a fd).
        let done = unsafe { self.ops.complete(index, cqe.result(), flags) };
        // A failed member is a small completion (an error, or a short count).
        self.post_complete(done, (small_io_max != 0).then_some(cqe.result()));
    }

    /// Keep what a completion left for [`run_deferred`]: the waker to wake, a CQE to discard
    /// with the data of a dropped multishot op, a finished slot to drop. None of it runs here,
    /// under the borrow of the driver state: all of it may call back into the driver (#1467).
    ///
    /// `cqe_res`: the result of the CQE, when `small_io_priority` is on (the waker is woken
    /// with its class, see [`wake_with_hint`]).
    #[inline(always)]
    fn post_complete(&mut self, done: lifecycle::Completed, cqe_res: Option<i32>) {
        if let Some(waker) = done.wake {
            self.wakes.push((waker, cqe_res));
        }
        if let Some(discard) = done.discard {
            self.discards.push(discard);
        }
        if let Some(slot) = done.deferred {
            self.deferred.push(slot);
        }
    }

    /// Whether `Driver::submit` can skip `io_uring_enter`: opted in, nothing queued, and the
    /// kernel flags no pending task work or CQ overflow.
    fn nothing_to_enter(&mut self) -> bool {
        if !self.cfg.skip_empty_enter {
            return false;
        }
        let sq = self.uring.submission();
        sq.is_empty() && !sq.taskrun() && !sq.cq_overflow()
    }

    /// `uring::set_min_wait`.
    pub(crate) fn set_min_wait(&mut self, wait: Option<Duration>, batch: u32) -> io::Result<()> {
        let supported = self.uring.params().is_feature_min_timeout();
        self.cfg.set_min_wait(supported, wait, batch)
    }

    /// `drain_taskrun` (variant A), after the first tick of a park that waited: while the
    /// kernel flags task work, enter without waiting and reap, at most `max` times.
    ///
    /// Kernel facts (`docs/performance-improvement/round3/r3-probe.md`, KV1): on a
    /// DEFER_TASKRUN ring `enter(to_submit = 0, min_complete = 0, GETEVENTS)` runs one batch of
    /// task work (at most 20 items on Linux 6.13+, everything before) and returns without
    /// sleeping; the flag is set again when items are left.
    ///
    /// An enter that brings no CQE ends the drain: there is nothing new for the tasks, and the
    /// flag may be stale. The kernel clears it once per run, but a run asked for more events
    /// than it has handled (`min_complete` above 1: the batching wait, or the pre-tick drain)
    /// loops, and an item queued during that loop sets the flag again and is then handled by
    /// the same run (`__io_run_local_work`: `atomic_andnot` sits before the `again:` label).
    /// The flag then stays set with nothing pending until the next run.
    ///
    /// Best effort: an enter that fails ends the drain. Nothing is lost by that (queued SQEs and
    /// pending task work stay where they are) and the next enter of the loop reports the error
    /// if it lasts.
    fn drain_after_tick(&mut self, max: u32) {
        let mut n = 0;
        while n < max && self.uring.submission().taskrun() {
            if self.enter_with(0, None, true).is_err() || self.uring.completion().is_empty() {
                break;
            }
            self.reap();
            n += 1;
        }
    }

    /// One `io_uring_enter`: submit the queued SQEs and wait for `want` CQEs, at most until `ts`.
    ///
    /// Same flags as `Submitter::submit_and_wait`/`submit_with_args` of `io-uring`, plus the
    /// registered ring fd, GETEVENTS for a DEFER_TASKRUN ring without the TASKRUN flag, and the
    /// batching wait. Returns the number of SQEs the kernel consumed.
    #[inline]
    fn enter(&mut self, want: u32, ts: Option<&Timespec>) -> io::Result<usize> {
        self.enter_with(want, ts, false)
    }

    /// A drain enter that submits the SQ and runs deferred task work, never waiting (see
    /// [`enter_with`](Self::enter_with)); the CQEs it produces are reaped by the next tick.
    pub(crate) fn drain_enter(&mut self) -> io::Result<usize> {
        self.enter_with(0, None, true)
    }

    /// [`enter`](Self::enter), or with `drain` a drain enter of `drain_taskrun`: GETEVENTS, so
    /// the kernel runs deferred task work, and `want` goes to the kernel as it is. Such an
    /// enter never sleeps as long as `want` is at most the number of CQEs that are in the CQ and
    /// not reaped (0 included): the kernel runs task work once, then returns because that many
    /// CQEs exist (`io_cqring_wait`: `if (__io_cqring_events_user(ctx) >= min_events) return
    /// 0;`). It takes no timeout and no batching wait, so `EXT_ARG` is never set for it.
    fn enter_with(&mut self, want: u32, ts: Option<&Timespec>, drain: bool) -> io::Result<usize> {
        debug_assert!(!drain || ts.is_none());
        // Let the kernel see buffers recycled into batch-mode buffer rings.
        super::buf_ring::flush_pending();

        let sq = self.uring.submission();
        let len = sq.len() as u32;
        let cq_overflow = sq.cq_overflow();
        metric!(if cq_overflow {
            self.stats.cq_overflow_seen += 1;
        });
        let taskrun = sq.taskrun();
        let need_wakeup = self.cfg.setup_flags & SETUP_SQPOLL != 0 && sq.need_wakeup();
        drop(sq);

        let params = self.uring.params();
        let mut flags = EnterFlags::empty();
        if want > 0
            || drain
            || params.is_setup_iopoll()
            || cq_overflow
            || taskrun
            || self.cfg.always_get_events()
        {
            flags.insert(EnterFlags::GETEVENTS);
        }
        if params.is_setup_sqpoll() {
            let need_syscall = (cq_overflow && params.is_feature_nodrop()) || taskrun;
            if need_wakeup {
                flags.insert(EnterFlags::SQ_WAKEUP);
            } else if want == 0 && !need_syscall {
                // The SQ thread is awake and picks the SQEs up.
                return Ok(len as usize);
            }
        }

        let mut want = want;
        // The batching wait is for waiting enters only: a drain enter must come back at once.
        let min_wait = if want > 0 && !drain {
            self.cfg.min_wait_usec
        } else {
            0
        };
        if min_wait != 0 {
            want = self.cfg.min_wait_batch;
        }
        let arg = GetEventsArg {
            sigmask: 0,
            sigmask_sz: 0,
            min_wait_usec: min_wait,
            ts: ts.map_or(0, |ts| ts as *const Timespec as u64),
        };
        let (arg_ptr, arg_size) = if ts.is_some() || min_wait != 0 {
            flags.insert(EnterFlags::EXT_ARG);
            (
                &arg as *const GetEventsArg as *const libc::c_void,
                std::mem::size_of::<GetEventsArg>(),
            )
        } else {
            (std::ptr::null(), std::mem::size_of::<libc::sigset_t>())
        };
        let fd = if self.cfg.ring_index >= 0 {
            flags.insert(EnterFlags::REGISTERED_RING);
            self.cfg.ring_index
        } else {
            self.uring.as_raw_fd()
        };

        metric!(if drain {
            self.stats.drain_enters += 1;
            self.stats.enter_submit += 1;
        } else if want > 0 {
            self.stats.enter_wait += 1;
        } else {
            self.stats.enter_submit += 1;
        });
        // SAFETY: `io_uring_enter` on our ring fd (or its registered index with `REGISTERED_RING`);
        // `arg_ptr` is null or points to `arg`, a live `repr(C)` `io_uring_getevents_arg` of
        // `arg_size` bytes whose `ts` points to `*ts`, and both outlive the call.
        let ret = unsafe {
            libc::syscall(
                libc::SYS_io_uring_enter,
                fd,
                len,
                want,
                flags.bits(),
                arg_ptr,
                arg_size,
            )
        };
        if ret < 0 {
            return Err(io::Error::last_os_error());
        }
        self.sqes_consumed += ret as u64;
        metric!(self.stats.sqes_submitted += ret as u64);
        Ok(ret as usize)
    }

    /// Make room for one SQE: flush the SQ (and reap CQEs) while it is full, a few times.
    #[inline]
    pub(crate) fn reserve_sqe(&mut self) -> io::Result<()> {
        let limit = self.cfg.sq_limit;
        let sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, 1) > 0 {
            return Ok(());
        }
        drop(sq);
        self.reserve_sqes(1)
    }

    /// Make room for `n` SQEs pushed back to back: flush the SQ (and reap CQEs) while it has
    /// less free space, a few times. `InvalidInput` if `n` is larger than the SQ.
    ///
    /// The slow path of the push functions, which check for room themselves on the SQ view they
    /// push through.
    #[cold]
    #[inline(never)]
    fn reserve_sqes(&mut self, n: usize) -> io::Result<()> {
        let free = |inner: &mut Self| {
            let limit = inner.cfg.sq_limit;
            let sq = inner.uring.submission();
            sq_free(sq.len(), sq.capacity(), limit, n)
        };
        if n > self.uring.submission().capacity() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "more SQEs than the submission queue holds",
            ));
        }
        for _ in 0..PUSH_RETRIES {
            if free(self) >= n {
                return Ok(());
            }
            metric!(self.stats.sq_full_flushes += 1);
            if self.cfg.setup_flags & SETUP_SQPOLL != 0 {
                // The SQ thread consumes SQEs on its own; wait until it did.
                self.uring.submitter().squeue_wait()?;
            } else {
                self.submit()?;
            }
            self.tick()?;
        }
        if free(self) < n {
            return Err(io::Error::from_raw_os_error(libc::EBUSY));
        }
        Ok(())
    }

    /// Push an AsyncCancel for the operation at `index`, if it is still in flight. Counts a lost
    /// cancel instead of failing; `false` then (`true`: pushed, or nothing left to cancel).
    fn push_cancel(&mut self, index: usize) -> bool {
        if self.reserve_sqe().is_err() {
            metric!(self.stats.cancels_lost += 1);
            return false;
        }
        // Reaping CQEs to make room may have completed (and freed) the operation.
        if self.ops.slab.get(index).is_none() {
            return true;
        }
        let cancel = opcode::AsyncCancel::new(index as u64)
            .build()
            .user_data(u64::MAX);
        // SAFETY: a cancel points at no memory. Can't fail: `reserve_sqe` made room.
        let pushed = unsafe { self.uring.submission().push(&cancel) }.is_ok();
        if pushed {
            metric!(self.stats.cancels_pushed += 1);
        } else {
            metric!(self.stats.cancels_lost += 1);
        }
        pushed
    }

    fn submit(&mut self) -> io::Result<()> {
        loop {
            match self.enter(0, None) {
                #[cfg(feature = "unstable")]
                Err(ref e)
                    if matches!(e.kind(), io::ErrorKind::Other | io::ErrorKind::ResourceBusy) =>
                {
                    metric!(self.stats.busy_retries += 1);
                    self.tick()?;
                }
                #[cfg(not(feature = "unstable"))]
                Err(ref e)
                    if matches!(e.raw_os_error(), Some(libc::EAGAIN) | Some(libc::EBUSY)) =>
                {
                    // This error is constructed with io::Error::last_os_error():
                    // https://github.com/tokio-rs/io-uring/blob/01c83bbce965d4aaf93ebfaa08c3aa8b7b0f5335/src/sys/mod.rs#L32
                    // So we can use https://doc.rust-lang.org/nightly/std/io/struct.Error.html#method.raw_os_error
                    // to get the raw error code.
                    metric!(self.stats.busy_retries += 1);
                    self.tick()?;
                }
                e => return e.map(|_| ()),
            }
        }
    }

    /// A push failed although the SQ had room (not reachable): free the slots taken for it.
    #[cold]
    #[inline(never)]
    fn push_failed(&mut self, slots: &[usize]) -> io::Error {
        for &index in slots {
            if let Some(slot) = self.ops.slab.get(index) {
                slot.remove();
            }
        }
        io::Error::from_raw_os_error(libc::EBUSY)
    }

    /// Reserve SQ space, allocate a slab slot for the op `T` and push `sqe`, built by its
    /// `uring_op`. Returns the slot index. On failure nothing is left behind.
    ///
    /// The caller builds `sqe` before it borrows the driver state: `uring_op` runs buffer methods
    /// (user code), which must be free to call into the driver (#1467).
    fn push_op<T: OpAble>(&mut self, sqe: squeue::Entry) -> io::Result<usize> {
        // One SQ view for the room check and the push: every view loads the kernel's head when
        // it is made and stores the tail when it is dropped.
        let limit = self.cfg.sq_limit;
        let mut sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, 1) == 0 {
            // Flush the queue to the kernel (and reap CQEs), a few times.
            drop(sq);
            self.reserve_sqes(1)?;
            sq = self.uring.submission();
        }

        let index = self.ops.insert(T::RET_IS_FD, T::KIND);
        let sqe = sqe.user_data(index as _);

        // SAFETY: the SQE points into the op data (built by its `uring_op`); the caller keeps the
        // data in the op handle until the CQE and, if it drops it earlier, hands it to the slot
        // (`drop_op`), which keeps it until the last CQE. Can't fail: there is room; if it does,
        // free the slot again.
        let pushed = unsafe { sq.push(&sqe) };
        drop(sq);
        if pushed.is_err() {
            return Err(self.push_failed(&[index]));
        }
        metric!(
            let opcode = (sqe.get_opcode() as usize).min(63);
            self.stats.ops_by_opcode[opcode] += 1;
            if T::KIND == OpKind::ZeroCopy {
                self.stats.zc_sends += 1;
            }
            if let Some(mut slot) = self.ops.slab.get(index) {
                slot.set_submit_tick(sqe.get_opcode(), self.tick);
            }
        );

        // The SQE is visible to the kernel once the tail is published. We don't enter now: the
        // runtime submits on `park` (or `submit`) when it waits for IO.
        Ok(index)
    }

    /// Push `sqes` back to back (nothing is submitted in between, so a linked chain stays
    /// whole), each with a new single-shot slab slot. Returns the slot indices. On failure
    /// nothing is left behind.
    fn push_chain<const N: usize>(&mut self, sqes: [squeue::Entry; N]) -> io::Result<[usize; N]> {
        // One SQ view for the room check and the push, see `push_op`.
        let limit = self.cfg.sq_limit;
        let mut sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, N) < N {
            drop(sq);
            self.reserve_sqes(N)?;
            sq = self.uring.submission();
        }
        let mut slots = [usize::MAX; N];
        let mut i = 0;
        let ops = &mut self.ops;
        let sqes = sqes.map(|sqe| {
            let index = ops.insert(false, OpKind::Single);
            slots[i] = index;
            i += 1;
            sqe.user_data(index as _)
        });
        // SAFETY: the SQEs come from `raw::submit_chain`, whose contract makes every pointer point
        // into heap memory of the `data` that `ChainOp` then owns until the CQEs (or hands to the
        // slots on drop). Can't fail: there is room for all; if it does, free the slots again.
        let pushed = unsafe { sq.push_multiple(&sqes) };
        drop(sq);
        if pushed.is_err() {
            return Err(self.push_failed(&slots));
        }
        metric!(
            for (sqe, index) in sqes.iter().zip(slots) {
                self.stats.ops_by_opcode[(sqe.get_opcode() as usize).min(63)] += 1;
                if let Some(mut slot) = self.ops.slab.get(index) {
                    slot.set_submit_tick(sqe.get_opcode(), self.tick);
                }
            }
            self.stats.chains_submitted += 1;
        );
        Ok(slots)
    }

    /// Push the SQE of `data` with `IO_LINK`, directly followed by a `LINK_TIMEOUT` SQE for
    /// `ts` (one reservation, so the pair is never split). Returns the slot index of `data`.
    ///
    /// `ts` must stay valid until the kernel consumed the SQEs (it copies the timespec when it
    /// prepares the timeout); the callers keep it with the op data until the op completed.
    ///
    /// `sqe` is the op's `uring_op`, built before the driver state was borrowed (see `push_op`).
    fn push_op_with_timeout<T: OpAble>(
        &mut self,
        sqe: squeue::Entry,
        ts: *const Timespec,
    ) -> io::Result<usize> {
        debug_assert!(T::KIND != OpKind::Multishot);
        let sqe = sqe.flags(squeue::Flags::IO_LINK);
        let timeout = opcode::LinkTimeout::new(ts)
            .build()
            .user_data(LINK_TIMEOUT_USERDATA);

        // One SQ view for the room check and the push, see `push_op`.
        let limit = self.cfg.sq_limit;
        let mut sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, 2) < 2 {
            drop(sq);
            self.reserve_sqes(2)?;
            sq = self.uring.submission();
        }

        let index = self.ops.insert(T::RET_IS_FD, T::KIND);
        let sqe = sqe.user_data(index as _);

        #[cfg(feature = "metrics")]
        let opcode = (sqe.get_opcode() as usize).min(63);

        // SAFETY: the op SQE points into the op data, kept by the caller as for `push_op`; the link
        // timeout points at `ts`, which the callers keep boxed with the op data until it completed
        // (see the doc above). Can't fail: there is room for both; if it does, free the slot again.
        let pushed = unsafe { sq.push_multiple(&[sqe, timeout]) };
        drop(sq);
        if pushed.is_err() {
            return Err(self.push_failed(&[index]));
        }
        metric!(
            self.stats.ops_by_opcode[opcode] += 1;
            if let Some(mut slot) = self.ops.slab.get(index) {
                slot.set_submit_tick(opcode as u32, self.tick);
            }
        );
        Ok(index)
    }

    /// Push the two SQEs of a `send_then_recv` pair (`op/send_recv.rs`) back to back, with one
    /// reservation so the link is never split, **both on one slab slot**: the head (the send,
    /// `IO_LINK | CQE_SKIP_SUCCESS`) with the tagged `user_data` of member 0, the tail (the
    /// receive) with `user_data = index`. Exactly one of them posts a CQE (KV2), which
    /// completes the slot. Returns the slot index; on failure nothing is left behind.
    ///
    /// `head` and `tail` are the pair's `head_sqe` and `uring_op`, built before the driver state
    /// was borrowed (see `push_op`).
    fn push_pair(&mut self, head: squeue::Entry, tail: squeue::Entry) -> io::Result<usize> {
        // One SQ view for the room check and the push, see `push_op`.
        let limit = self.cfg.sq_limit;
        let mut sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, 2) < 2 {
            drop(sq);
            self.reserve_sqes(2)?;
            sq = self.uring.submission();
        }

        let index = self.ops.insert(false, OpKind::Single);
        if let Some(mut slot) = self.ops.slab.get(index) {
            slot.set_shared_members(2);
        }
        let head = head.user_data(tagged_user_data(index, 0));
        let tail = tail.user_data(index as u64);

        #[cfg(feature = "metrics")]
        let opcodes = (head.get_opcode(), tail.get_opcode());

        // SAFETY: both SQEs point into the pair's data (`head_sqe`, `uring_op`), which the caller keeps
        // until the pair's one CQE or hands to the slot on drop (`drop_shared`). Can't fail: there
        // is room for both; if it does, free the slot again.
        let pushed = unsafe { sq.push_multiple(&[head, tail]) };
        drop(sq);
        if pushed.is_err() {
            return Err(self.push_failed(&[index]));
        }
        metric!(
            self.stats.ops_by_opcode[(opcodes.0 as usize).min(63)] += 1;
            self.stats.ops_by_opcode[(opcodes.1 as usize).min(63)] += 1;
            if let Some(mut slot) = self.ops.slab.get(index) {
                // The tail's opcode: in the normal case its CQE is the pair's.
                slot.set_submit_tick(opcodes.1, self.tick);
            }
        );
        Ok(index)
    }

    /// Push `data` as a `send_then_recv` pair and return its slot index; the caller keeps
    /// `data` (see `op/send_recv.rs`).
    pub(crate) fn submit_pair<T: super::op::send_recv::PairAble>(
        this: &Rc<UnsafeCell<UringInner>>,
        data: &mut T,
    ) -> io::Result<usize> {
        // Built before the driver state is borrowed, see `push_op`.
        let head = data.head_sqe();
        let tail = data.uring_op();
        // SAFETY: called from an op future/handle of a task (or the runtime), never from inside
        // park/tick/reap, so no other reference into the driver state is alive (single thread,
        // `Rc`). Nothing under it runs code outside the driver: a reap to make room leaves its
        // wakers and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_pair(head, tail);
        drop(inner);
        run_deferred(this);
        res
    }

    /// Push a chain of the skip shape (`chain.rs`: `IO_LINK | CQE_SKIP_SUCCESS` on every SQE
    /// but the last, validated by the caller) back to back with one reservation, **all on one
    /// slab slot**: member `i < N - 1` gets the tagged `user_data` of member `i`, the last
    /// `index`. Exactly one member posts a CQE (KV2): the last on success, else the first that
    /// failed; it completes the slot. Returns the slot index; on failure nothing is left behind.
    fn push_shared_chain<const N: usize>(&mut self, sqes: [squeue::Entry; N]) -> io::Result<usize> {
        // One SQ view for the room check and the push, see `push_op`.
        let limit = self.cfg.sq_limit;
        let mut sq = self.uring.submission();
        if sq_free(sq.len(), sq.capacity(), limit, N) < N {
            drop(sq);
            self.reserve_sqes(N)?;
            sq = self.uring.submission();
        }
        let index = self.ops.insert(false, OpKind::Single);
        if let Some(mut slot) = self.ops.slab.get(index) {
            slot.set_shared_members(N);
        }
        let mut i = 0;
        let sqes = sqes.map(|sqe| {
            i += 1;
            if i < N {
                sqe.user_data(tagged_user_data(index, i - 1))
            } else {
                sqe.user_data(index as u64)
            }
        });
        // SAFETY: the SQEs come from `raw::submit_chain` (pointers into heap memory of the `data`
        // that `ChainOp` owns until the chain's CQE, or hands to the slot on drop). Can't fail:
        // there is room for all; if it does, free the slot again.
        let pushed = unsafe { sq.push_multiple(&sqes) };
        drop(sq);
        if pushed.is_err() {
            return Err(self.push_failed(&[index]));
        }
        metric!(
            for sqe in &sqes {
                self.stats.ops_by_opcode[(sqe.get_opcode() as usize).min(63)] += 1;
            }
            if let (Some(last), Some(mut slot)) = (sqes.last(), self.ops.slab.get(index)) {
                slot.set_submit_tick(last.get_opcode(), self.tick);
            }
            self.stats.chains_submitted += 1;
        );
        Ok(index)
    }

    /// Submit a chain of the skip shape on one slot, see
    /// [`push_shared_chain`](Self::push_shared_chain).
    pub(crate) fn submit_shared_chain<const N: usize>(
        this: &Rc<UnsafeCell<UringInner>>,
        sqes: [squeue::Entry; N],
    ) -> io::Result<usize> {
        // SAFETY: called from an op future/handle of a task (or the runtime), never from inside
        // park/tick/reap, so no other reference into the driver state is alive. A reap to make room
        // leaves its wakers and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_shared_chain(sqes);
        drop(inner);
        run_deferred(this);
        res
    }

    /// The future of a chain on a shared slot (a `send_then_recv` pair, a skip-shape
    /// `ChainOp`) with `members` SQEs is dropped: [`drop_op`](Self::drop_op) (the slot keeps
    /// `data` until the chain's one CQE) and, with `async-cancel`, a cancel for each member.
    pub(crate) fn drop_shared<T: 'static>(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        data: &mut Option<T>,
        members: usize,
    ) {
        Self::drop_op(this, index, data, true);
        #[cfg(feature = "async-cancel")]
        Self::cancel_shared(this, index, members);
        #[cfg(not(feature = "async-cancel"))]
        let _ = members;
    }

    /// Push an `AsyncCancel` for each of the `members` SQEs of the chain on the shared slot
    /// `index`, if it is still in flight. A cancel by `user_data` finds only the member the
    /// kernel is running (the others answer `-ENOENT`, which nobody reads), so every value is
    /// tried. Counts lost cancels instead of failing, like [`push_cancel`](Self::push_cancel).
    pub(crate) fn cancel_shared(this: &Rc<UnsafeCell<UringInner>>, index: usize, members: usize) {
        // SAFETY: called from `drop_shared` after `drop_op` released its borrow (or from a chain
        // handle), never from inside park/tick/reap, so no other reference into the driver state is
        // alive. A reap to make room leaves its wakers and drops to `run_deferred`, after the
        // borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let _ = inner.push_cancel_shared(index, members);
        drop(inner);
        run_deferred(this);
    }

    /// See [`cancel_shared`](Self::cancel_shared); `false` if the cancels were lost.
    fn push_cancel_shared(&mut self, index: usize, members: usize) -> bool {
        if self.reserve_sqes(members).is_err() {
            metric!(self.stats.cancels_lost += members as u64);
            return false;
        }
        // Reaping CQEs to make room may have completed (and freed) the chain.
        if self.ops.slab.get(index).is_none() {
            return true;
        }
        let cancel = |target: u64| opcode::AsyncCancel::new(target).build().user_data(u64::MAX);
        let mut sq = self.uring.submission();
        // SAFETY: cancels point at no memory. Can't fail: `reserve_sqes` made room.
        let mut pushed = unsafe { sq.push(&cancel(index as u64)) }.is_ok();
        for member in 0..members - 1 {
            // SAFETY: as above.
            pushed &= unsafe { sq.push(&cancel(tagged_user_data(index, member))) }.is_ok();
        }
        drop(sq);
        if pushed {
            metric!(self.stats.cancels_pushed += members as u64);
        } else {
            metric!(self.stats.cancels_lost += members as u64);
        }
        pushed
    }

    /// Submit a chain of raw SQEs, see `uring::submit_chain`.
    pub(crate) fn submit_chain<const N: usize>(
        this: &Rc<UnsafeCell<UringInner>>,
        sqes: [squeue::Entry; N],
    ) -> io::Result<[usize; N]> {
        // SAFETY: called from `ChainOp::submit_in`, task code, never from inside park/tick/reap, so
        // no other reference into the driver state is alive. A reap to make room leaves its wakers
        // and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_chain(sqes);
        drop(inner);
        run_deferred(this);
        res
    }

    /// Submit `data` as a new operation, cancelled by a link timeout `ts` (see
    /// [`push_op_with_timeout`](Self::push_op_with_timeout) for how long `ts` must live). Hands
    /// `data` back on failure.
    pub(crate) fn try_submit_with_timeout<T: OpAble>(
        this: &Rc<UnsafeCell<UringInner>>,
        mut data: T,
        ts: *const Timespec,
    ) -> Result<Op<T>, (io::Error, T)> {
        // Built before the driver state is borrowed, see `push_op`.
        let sqe = data.uring_op();
        // SAFETY: called from an op future/handle of a task (or the runtime), never from inside
        // park/tick/reap, so no other reference into the driver state is alive. A reap to make room
        // leaves its wakers and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_op_with_timeout::<T>(sqe, ts);
        drop(inner);
        run_deferred(this);
        match res {
            Ok(index) => Ok(Op {
                driver: Inner(this.clone()),
                index,
                data: Some(data),
            }),
            Err(e) => Err((e, data)),
        }
    }

    /// Submit `data` as a new operation.
    pub(crate) fn submit_with_data<T>(
        this: &Rc<UnsafeCell<UringInner>>,
        data: T,
    ) -> io::Result<Op<T>>
    where
        T: OpAble,
    {
        Self::try_submit_with_data(this, data).map_err(|(e, _)| e)
    }

    /// Like [`submit_with_data`](Self::submit_with_data), but hands `data` back on failure (the
    /// SQ stayed full).
    pub(crate) fn try_submit_with_data<T>(
        this: &Rc<UnsafeCell<UringInner>>,
        mut data: T,
    ) -> Result<Op<T>, (io::Error, T)>
    where
        T: OpAble,
    {
        // Multishot ops are driven by `MultishotOp`, which uses `submit_index`.
        debug_assert!(T::KIND != OpKind::Multishot);
        match Self::submit_index(this, &mut data) {
            Ok(index) => Ok(Op {
                driver: Inner(this.clone()),
                index,
                data: Some(data),
            }),
            Err(e) => Err((e, data)),
        }
    }

    /// Push the SQE of `data` and return its slot index; the caller keeps `data`.
    pub(crate) fn submit_index<T: OpAble>(
        this: &Rc<UnsafeCell<UringInner>>,
        data: &mut T,
    ) -> io::Result<usize> {
        // Built before the driver state is borrowed: `uring_op` runs buffer methods (user code),
        // which may call into the driver (#1467).
        let sqe = data.uring_op();
        // SAFETY: called from an op future/handle of a task (or the runtime), never from inside
        // park/tick/reap, so no other reference into the driver state is alive. Nothing under it
        // runs code outside the driver: a reap to make room leaves its wakers and drops to
        // `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_op::<T>(sqe);
        drop(inner);
        run_deferred(this);
        res
    }

    pub(crate) fn poll_op(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<CompletionMeta> {
        // A waker the slot replaces, dropped after the borrow (declared first: dropped last).
        let mut retired = None;
        // SAFETY: called from an op future's `poll`, task code, never from inside park/tick/reap,
        // so no other reference into the driver state is alive. Under the borrow `poll_op` only
        // clones the task's waker (a vtable call, unavoidable); a waker it replaces is moved to
        // `retired` and dropped after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        // `index` comes from an op future (`Op`, a chain or a send/recv op) that owns the slab
        // entry until its drop, so it is present; a stale index panics here instead of UB.
        let lifecycle = inner
            .ops
            .slab
            .get(index)
            .expect("poll_op: op index is not in the driver slab");
        let res = lifecycle.poll_op(cx, &mut retired);
        drop(inner);
        drop(retired);
        res
    }

    pub(crate) fn drop_op<T: 'static>(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        data: &mut Option<T>,
        skip_cancel: bool,
    ) {
        Self::drop_op_with(this, index, data, skip_cancel, IgnoredData::new::<T>)
    }

    /// [`drop_op`](Self::drop_op), keeping `data` in the slot as `keep` stores it
    /// ([`IgnoredData::new_op`] for an `Op`'s data, so that a zero-copy send gives up its socket
    /// guard at its send result).
    pub(crate) fn drop_op_with<T: 'static>(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        data: &mut Option<T>,
        _skip_cancel: bool,
        keep: fn(T) -> IgnoredData,
    ) {
        if index == usize::MAX {
            // already finished
            return;
        }
        let (fd_guard, waker) = {
            // SAFETY: called from the drop of an op's handle (`Op`, `ChainOp`, `drop_shared`),
            // never while the driver state is borrowed (as every borrow of the op entry points);
            // the borrow ends with this block. `drop_op_with` moves `data` into the slot without
            // dropping it and hands the slot's waker out (`Dropped::waker`, dropped below), and
            // a reap in `push_cancel` leaves its wakers and drops to `run_deferred` (#1467).
            let mut inner = unsafe { Self::borrow_mut(this) };
            let Some(lifecycle) = inner.ops.slab.get(index) else {
                return;
            };
            // Unread when both `metrics` and `async-cancel` are off.
            #[allow(unused_variables)]
            let dropped = lifecycle.drop_op_with(data, keep);
            metric!(match dropped.kept_inline {
                Some(true) => inner.stats.ignored_inline += 1,
                Some(false) => inner.stats.ignored_boxed += 1,
                None => {}
            });
            #[cfg(feature = "async-cancel")]
            if dropped.cancel && !_skip_cancel {
                let _ = inner.push_cancel(index);
            }
            (dropped.fd_guard, dropped.waker)
        };
        // A zero-copy send that has its result: the socket guard goes now (the buffer stays in
        // the slot until the notification). Dropped after the borrow above: the last handle of
        // a file closes it through the ring.
        drop(fd_guard);
        // The waker the op's future had stored: its drop is code outside the driver.
        drop(waker);
        run_deferred(this);
    }

    /// Let the op at `index` finish when the driver shuts down, see
    /// `MaybeFdLifecycle::set_finish_on_shutdown`.
    pub(crate) fn finish_on_shutdown(this: &Rc<UnsafeCell<UringInner>>, index: usize) {
        // SAFETY: called from an op's method, never while the driver state is borrowed (as
        // every `this.get()` of the op entry points).
        let mut inner = unsafe { Self::borrow_mut(this) };
        if let Some(mut slot) = inner.ops.slab.get(index) {
            slot.set_finish_on_shutdown();
        }
    }

    /// Two-step zero-copy send: the result of the first CQE, see `Ref::poll_zc_first`.
    pub(crate) fn poll_zc_first(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<ZcFirst> {
        let mut retired = None;
        // SAFETY: called from a zero-copy send's `poll`, task code, never from inside the driver,
        // so no other reference into its state is alive. The slot only clones the task's waker
        // under the borrow; a waker it no longer needs goes to `retired`, dropped after the
        // borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = match inner.ops.slab.get(index) {
            Some(slot) => slot.poll_zc_first(cx, &mut retired),
            // Not reachable: the slot lives until the notification was seen.
            None => Poll::Ready(ZcFirst {
                meta: CompletionMeta {
                    result: Err(io::Error::other("zero-copy op slot gone")),
                    flags: 0,
                },
                done: true,
            }),
        };
        drop(inner);
        drop(retired);
        res
    }

    /// Two-step zero-copy send: ready once the notification CQE arrived, see
    /// `Ref::poll_zc_notif`.
    pub(crate) fn poll_zc_notif(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        let mut retired = None;
        // SAFETY: called from a zero-copy send's `poll`, task code, never from inside the driver,
        // so no other reference into its state is alive. The slot only stores a clone of the
        // task's waker (a replaced one goes to `retired`, dropped after the borrow, #1467) or
        // frees itself (holding no waker or op data then).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = match inner.ops.slab.get(index) {
            Some(slot) => slot.poll_zc_notif(cx, &mut retired),
            None => Poll::Ready(()),
        };
        drop(inner);
        drop(retired);
        res
    }

    /// Two-step zero-copy send: whether the notification arrived, see `Ref::zc_released`.
    pub(crate) fn zc_released(this: &Rc<UnsafeCell<UringInner>>, index: usize) -> bool {
        // SAFETY: called from a zero-copy send, task code, never from inside the driver, so no
        // other reference into its state is alive; the borrow only reads the slot state.
        let mut inner = unsafe { Self::borrow_mut(this) };
        match inner.ops.slab.get(index) {
            Some(slot) => slot.zc_released(),
            None => true,
        }
    }

    /// Push one `AsyncCancel` matching every in-flight request on `target`
    /// (`IORING_ASYNC_CANCEL_FD | IORING_ASYNC_CANCEL_ALL`, kernel 5.19+; older kernels fail
    /// the cancel with `EINVAL`, which nobody sees). Errors if the SQ stayed full.
    pub(crate) fn cancel_fd(
        this: &Rc<UnsafeCell<UringInner>>,
        target: CancelTarget,
    ) -> io::Result<()> {
        // SAFETY: called from task code (`cancel_fd` users), never from inside park/tick/reap, so
        // no other reference into the driver state is alive. A reap in `reserve_sqe` leaves its
        // wakers and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = inner.push_cancel_fd(target);
        drop(inner);
        run_deferred(this);
        res
    }

    /// See [`cancel_fd`](Self::cancel_fd).
    fn push_cancel_fd(&mut self, target: CancelTarget) -> io::Result<()> {
        let inner = self;
        inner.reserve_sqe()?;
        let builder = match target {
            CancelTarget::Fd(fd) => types::CancelBuilder::fd(types::Fd(fd)),
            CancelTarget::Fixed(slot) => types::CancelBuilder::fd(types::Fixed(slot)),
        };
        let cancel = opcode::AsyncCancel2::new(builder.all())
            .build()
            .user_data(u64::MAX);
        // SAFETY: an `AsyncCancel2` by fd carries the fd number only and points at no memory. Can't
        // fail: `reserve_sqe` made room.
        unsafe { inner.uring.submission().push(&cancel) }
            .map_err(|_| io::Error::from_raw_os_error(libc::EBUSY))?;
        metric!(inner.stats.cancel_fd_pushed += 1);
        Ok(())
    }

    /// Hand what is queued in the SQ to the kernel now, and let it run its task work, on a ring
    /// that is not being driven (its runtime is not inside `block_on`, see
    /// `ring::flush_idle`). An idle ring only enters the kernel at its runtime's next
    /// `block_on`; until then an `AsyncCancel` or a `Close` pushed into it does nothing, and
    /// the file reference of the op it targets keeps the socket open (no FIN to the peer).
    ///
    /// One enter without waiting (GETEVENTS with no CQE wanted: it runs the deferred task work
    /// that completes a cancelled poll and drops its file reference; counted in
    /// `drain_enters`), skipped when nothing is queued. Nothing is reaped: the CQEs wait in the
    /// CQ for the runtime's next tick, so many drops on a ring that stays idle can overflow its
    /// CQ; the kernel keeps the overflowed CQEs (`IORING_FEAT_NODROP`, every supported kernel)
    /// and the next tick reaps them. An error (e.g. `EBUSY`) leaves the SQEs queued for that
    /// tick, as before.
    ///
    /// Also used on the current ring, from task code (`ring::flush_current`), where an SQE
    /// must take effect before the caller goes on (`SharedFd::try_unwrap`). Observed on Linux
    /// 7.0 (issue #141): on a `DEFER_TASKRUN` ring a submit alone posts the `AsyncCancel`'s own
    /// CQE but leaves the cancelled poll armed, holding its file, until task work runs; the
    /// GETEVENTS of this enter runs it, and the poll's final CQE is in the CQ when it returns.
    pub(crate) fn flush_idle(this: &Rc<UnsafeCell<UringInner>>) {
        // SAFETY: called from code that runs on the ring's thread (`ring::with_ring`) and not
        // inside the driver: on a ring that is not the current one (its runtime is not
        // driving it), or on the current one from a task (`ring::flush_current`), never from
        // park/tick/reap. So nobody holds a borrow of its state, and the enter is a plain
        // syscall (no tick, no waker, no drop of op data, so no re-entry).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let sq = inner.uring.submission();
        let idle = sq.is_empty() && !sq.taskrun();
        drop(sq);
        if !idle {
            let _ = inner.enter_with(0, None, true);
        }
    }

    /// Push an `AsyncCancel` for the op at `index` (counted as lost if the SQ stays full).
    ///
    /// # Safety
    /// - `index` must be the slot of an op the caller owns and has not released (a multishot
    ///   handle, an `OpCanceller` of a live `Op`): for a stale index the cancel would hit
    ///   whatever op reuses the slot.
    /// - It must not be called while the driver state is borrowed (from code the driver runs:
    ///   park, tick, a waker or drop it runs under its borrow); the op handles call it from task
    ///   code.
    pub(crate) unsafe fn cancel_op(this: &Rc<UnsafeCell<UringInner>>, index: usize) {
        // SAFETY: no borrow of the driver state is alive (the caller's contract above); a reap in
        // `push_cancel` leaves its wakers and drops to `run_deferred`, after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let _ = inner.push_cancel(index);
        drop(inner);
        run_deferred(this);
    }

    /// Next CQE of the multishot op at `index`, see `Ref::poll_multi`.
    pub(crate) fn poll_multi(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Cqe>> {
        let mut retired = MultiLeftovers::default();
        // SAFETY: called from a multishot handle's `poll`, task code, never from inside the driver,
        // so no other reference into its state is alive. Under the borrow the slot pops a CQE,
        // stores a clone of the task's waker, or frees itself (no op data: the handle keeps
        // that); a replaced waker and a freed slot go to `retired`, dropped after the borrow
        // (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = match inner.ops.slab.get(index) {
            Some(slot) => slot.poll_multi(cx, &mut retired),
            None => Poll::Ready(None),
        };
        drop(inner);
        drop(retired);
        res
    }

    /// [`poll_multi`](Self::poll_multi) with the buffers taken at reap time, see
    /// `Ref::poll_multi_taken`.
    pub(crate) fn poll_multi_taken(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        cx: &mut Context<'_>,
    ) -> Poll<Option<(Cqe, Option<lifecycle::Taken>)>> {
        let mut retired = MultiLeftovers::default();
        // SAFETY: as in `poll_multi`: task code, no other reference into the driver state is alive.
        // A replaced waker and a freed slot go to `retired`, dropped after the borrow (#1467).
        let mut inner = unsafe { Self::borrow_mut(this) };
        let res = match inner.ops.slab.get(index) {
            Some(slot) => slot.poll_multi_taken(cx, &mut retired),
            None => Poll::Ready(None),
        };
        drop(inner);
        drop(retired);
        res
    }

    /// Take the provided buffers of the CQEs of the multishot op at `index` at reap time, see
    /// `Ref::set_pretake`.
    pub(crate) fn set_pretake(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        pre: lifecycle::PreTake,
    ) {
        // SAFETY: called right after the submit by the multishot handle, task code, never from
        // inside the driver, so no other reference into its state is alive; only a field is stored.
        let mut inner = unsafe { Self::borrow_mut(this) };
        if let Some(slot) = inner.ops.slab.get(index) {
            slot.set_pretake(pre);
        }
    }

    /// Coalesce the queued CQEs of the multishot op at `index`, see `Ref::set_coalesce`.
    pub(crate) fn set_coalesce(this: &Rc<UnsafeCell<UringInner>>, index: usize) {
        // SAFETY: called right after the submit by the multishot handle, task code, never from
        // inside the driver, so no other reference into its state is alive; only a flag is set.
        let mut inner = unsafe { Self::borrow_mut(this) };
        if let Some(slot) = inner.ops.slab.get(index) {
            slot.set_coalesce();
        }
    }

    /// The handle of the multishot op at `index` is dropped. Discards its queued CQEs; if it is
    /// still running, keeps `data` until the final CQE and asks the kernel to cancel it.
    ///
    /// Unlike single ops the cancel is pushed even without `async-cancel`: a multishot op
    /// (accept, recv) may never end on its own.
    pub(crate) fn drop_multi<T: OpAble + 'static>(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        data: &mut Option<T>,
    ) {
        loop {
            let step = {
                // SAFETY: called from the drop of a multishot handle, never from inside
                // park/tick/reap, so no other reference into the driver state is alive. Under the
                // borrow the slot only moves its leftovers (waker, pre-taken buffers, queued CQEs)
                // out, or moves `data` in; the borrow ends with this block, before they are
                // dropped or discarded with `discard_cqe` (op code), which may call back into the
                // driver (#1467).
                let mut inner = unsafe { Self::borrow_mut(this) };
                match inner.ops.slab.get(index) {
                    Some(slot) => slot.drop_multi(data),
                    None => return,
                }
            };
            match step {
                // More CQEs may have come while the leftovers were released: look again.
                DropMulti::Leftovers(left) => left.release(data.as_mut()),
                DropMulti::Done { slot, cancel } => {
                    drop(slot);
                    if cancel {
                        // SAFETY: as above; the borrow ends with this block. A reap in
                        // `push_cancel` leaves its wakers and drops to `run_deferred`.
                        let _ = unsafe { Self::borrow_mut(this) }.push_cancel(index);
                    }
                    run_deferred(this);
                    return;
                }
            }
        }
    }

    /// If the kernel is done with the multishot op at `index`, free its slot (discarding the
    /// CQEs not taken) and return true.
    pub(crate) fn finish_multi<T: OpAble>(
        this: &Rc<UnsafeCell<UringInner>>,
        index: usize,
        data: &mut T,
    ) -> bool {
        let leftovers = {
            // SAFETY: called by the multishot handle (task code), never from inside the driver, so
            // no other reference into its state is alive. Under the borrow the slot of a finished
            // op is only freed and moved out with its leftovers; the borrow ends with this block,
            // before they are dropped or discarded with `discard_cqe` (op code, #1467).
            let mut inner = unsafe { Self::borrow_mut(this) };
            match inner.ops.slab.get(index) {
                Some(slot) => slot.finish_multi(),
                None => return true,
            }
        };
        match leftovers {
            Some(left) => {
                left.release(Some(data));
                true
            }
            None => false,
        }
    }

    /// Whether the kernel posted the final CQE of the multishot op at `index`.
    pub(crate) fn multi_finished(this: &Rc<UnsafeCell<UringInner>>, index: usize) -> bool {
        // SAFETY: called by the multishot handle (task code), never from inside the driver, so no
        // other reference into its state is alive; the borrow only reads the slot state.
        let mut inner = unsafe { Self::borrow_mut(this) };
        match inner.ops.slab.get(index) {
            Some(slot) => slot.multi_finished(),
            None => true,
        }
    }

    #[cfg(feature = "sync")]
    pub(crate) fn unpark(this: &Rc<UnsafeCell<UringInner>>) -> waker::UnparkHandle {
        // SAFETY: called by the runtime (`Driver::unpark`), never while the driver borrows its
        // state mutably; a shared borrow that only clones a `Weak` of `shared_waker`.
        let inner = unsafe { &*this.get() };
        let weak = std::sync::Arc::downgrade(&inner.shared_waker);
        waker::UnparkHandle(weak)
    }
}

/// Driver shutdown: drain the ring before its op table and the op data go.
///
/// The kernel owns an in-flight op's buffers (and fds) until the op's last CQE. Before this,
/// dropping the driver closed the ring without waiting ("the kernel cleans up"), and the slab
/// was freed with it, so a late write could land in freed memory. And it often did not happen
/// at all: a task parked on an op is owned by the waker in the op's slot, its future holds the
/// op, and the op holds the driver's `Rc` (as does a `BufRing` kept in a dropped op's data), so
/// the `Rc` never reached zero and the ring, its tasks, buffers and fds leaked.
///
/// [`IoUringDriver::drop`] now drains (`shutdown`), and [`UringInner::drop`] checks once more
/// (`final_drain`). Invariants:
/// - the data of an op the kernel may still use ([`MaybeFdLifecycle::kernel_owned`]) is never
///   freed: it is dropped after the op's last CQE, or leaked if that never comes in time;
/// - nothing is woken: there is no runtime to schedule a woken task on. Wakers are taken out of
///   the slots ([`MaybeFdLifecycle::take_waker`]), the bells and the remote queue, and dropped;
///   that drops the parked tasks, their futures and ops, which breaks the cycles above;
/// - no `&mut UringInner` is alive while wakers or op data are dropped: those drops call back
///   into the driver (`drop_op`, cancels, readiness release);
/// - ops marked to finish (staged file writes) are not cancelled while they run, and their tasks
///   are kept (an op dropped with its task would be cancelled by `drop_op`); every other op is
///   cancelled at once;
/// - it ends: [`SHUTDOWN_FINISH_WAIT`] for the marked ops, then [`SHUTDOWN_CANCEL_WAIT`].
impl UringInner {
    /// In-flight ops: all of them, and those marked to finish.
    fn in_flight(&mut self) -> (usize, usize) {
        let (mut all, mut finish) = (0, 0);
        self.ops.slab.for_each_mut(|_, slot| {
            if slot.kernel_owned() {
                all += 1;
                if slot.finish_on_shutdown() {
                    finish += 1;
                }
            }
        });
        (all, finish)
    }

    /// The eventfd read (or futex wait) of the remote wakeups is in flight: it writes into this
    /// struct.
    fn waker_op_in_flight(&self) -> bool {
        #[cfg(feature = "sync")]
        return self.eventfd_installed;
        #[cfg(not(feature = "sync"))]
        false
    }

    /// Take every waker the driver holds, without waking: those of in-flight ops marked to
    /// finish go to `finish` (the caller keeps them until the ops are done), all others to
    /// `rest`.
    fn take_wakers(
        &mut self,
        finish: &mut Vec<std::task::Waker>,
        rest: &mut Vec<std::task::Waker>,
    ) {
        self.ops.slab.for_each_mut(|_, slot| {
            let keep = slot.kernel_owned() && slot.finish_on_shutdown();
            if let Some(waker) = slot.take_waker() {
                if keep {
                    finish.push(waker);
                } else {
                    rest.push(waker);
                }
            }
        });
        self.doorbells.take_wakers(rest);
        #[cfg(feature = "sync")]
        while let Some(waker) = self.waker_rx.try_recv() {
            rest.push(waker);
        }
    }

    /// Push an `AsyncCancel` for each in-flight op that has none from the shutdown yet (with
    /// `force`, also for those that have one), skipping those marked to finish unless `all`;
    /// a chain on one slot gets one per member. And one for the eventfd read or futex wait. A
    /// cancel that could not be pushed (full SQ) is tried again by the next call.
    fn cancel_in_flight(&mut self, all: bool, force: bool) {
        let mut targets = Vec::new();
        self.ops.slab.for_each_mut(|index, slot| {
            if slot.kernel_owned()
                && (all || !slot.finish_on_shutdown())
                && (slot.mark_cancelled() || force)
            {
                targets.push((index, slot.shared_members()));
            }
        });
        for (index, members) in targets {
            let pushed = if members > 1 {
                self.push_cancel_shared(index, members)
            } else {
                self.push_cancel(index)
            };
            if !pushed {
                if let Some(mut slot) = self.ops.slab.get(index) {
                    slot.unmark_cancelled();
                }
            }
        }
        #[cfg(feature = "sync")]
        if self.waker_op_in_flight() && self.reserve_sqe().is_ok() {
            let cancel = opcode::AsyncCancel::new(EVENTFD_USERDATA)
                .build()
                .user_data(u64::MAX);
            // SAFETY: a cancel points at no memory. Can't fail: `reserve_sqe` made room.
            let _ = unsafe { self.uring.submission().push(&cancel) };
        }
    }

    /// Submit, wait up to `max` for a CQE, and reap (nothing is woken: the wakers were taken).
    fn wait_cqes(&mut self, max: Duration) {
        let _ = self.submit();
        if self.uring.completion().is_empty() {
            if self.ext_arg {
                let ts = timespec(max);
                // `ETIME` on timeout, `EINTR` on a signal: both just end this wait.
                let _ = self.enter(1, Some(&ts));
            } else {
                // No timeout argument for the enter (Linux < 5.11): sleep, then look.
                std::thread::sleep(max.min(Duration::from_millis(1)));
                let _ = self.enter(0, None);
            }
        }
        self.reap();
    }

    /// Drain the ring, see the impl docs. Called by [`IoUringDriver::drop`], which holds an `Rc`
    /// of the driver, so the drops below cannot free it.
    fn shutdown(this: &Rc<UnsafeCell<UringInner>>, runtime: usize) {
        // The whole drain runs with this runtime's wakes dropped: the wakers it took, and any
        // wake a drop below causes (a `SharedFd` notifying a `close()` waiter, a `BufRing`
        // handing a buffer back to a waiting task, ...) would otherwise schedule a task on a
        // runtime that is gone (a panic without `sync`).
        crate::task::drop_wakes_of(runtime, || Self::shutdown_inner(this));
    }

    fn shutdown_inner(this: &Rc<UnsafeCell<UringInner>>) {
        // The marked ops had their time from the start of `finish_marked_ops` (the runtime's
        // drop), if it ran: one deadline for both waits.
        let start = {
            // SAFETY: as below, nothing else borrows the driver state here.
            let inner = unsafe { &*this.get() };
            inner.shutdown_since.unwrap_or_else(std::time::Instant::now)
        };
        // Wakers of in-flight ops marked to finish: kept (with their tasks) until those finish.
        let mut held = Vec::new();
        let mut wakers = Vec::new();
        // Set once the marked ops are done (or their time is up): from then on all is cancelled.
        let mut cancel_all_since = None;
        loop {
            let (all, finish) = {
                // SAFETY: no other reference to the driver state is alive here (it is not
                // borrowed across the drops below).
                let mut inner = unsafe { Self::borrow_mut(this) };
                inner.take_wakers(&mut held, &mut wakers);
                let (all, finish) = inner.in_flight();
                (all + inner.waker_op_in_flight() as usize, finish)
            };
            if cancel_all_since.is_none()
                && (finish == 0 || start.elapsed() >= SHUTDOWN_FINISH_WAIT)
            {
                cancel_all_since = Some(std::time::Instant::now());
                // The marked ops are done: their tasks may go. If they are not, dropping the
                // tasks cancels them (`drop_op`), as the cancel below would.
                wakers.append(&mut held);
            }
            // Drop the parked tasks (and with them their futures, ops and handles) and the data
            // of the ops that completed. These drops call back into the driver.
            let dropped = !wakers.is_empty();
            // Woken (this runtime's wakes are dropped, see `shutdown`): a task waker just goes,
            // and a waker that forwards (a readiness poll's waiter list) lets go of the task
            // wakers it holds, which a plain drop of it would not.
            for waker in wakers.drain(..) {
                waker.wake();
            }
            let dropped = crate::task::flush_dropped_wakes() || dropped;
            let deferred = {
                // SAFETY: as above.
                let inner = unsafe { Self::borrow_mut(this) };
                !inner.deferred.is_empty() || !inner.wakes.is_empty() || !inner.discards.is_empty()
            };
            // Wakes (dropped, see above), discards and drops the reaps left behind.
            run_deferred(this);
            let dropped = crate::task::flush_dropped_wakes() || dropped;
            if all == 0 && !dropped && !deferred {
                break;
            }
            // SAFETY: as above; the borrow ends with the loop body. A reap under it (to make room
            // for a cancel, `wait_cqes`) leaves its wakers and drops to the next round's
            // `run_deferred`.
            let mut inner = unsafe { Self::borrow_mut(this) };
            inner.cancel_in_flight(cancel_all_since.is_some(), false);
            if let Some(since) = cancel_all_since {
                if since.elapsed() >= SHUTDOWN_CANCEL_WAIT {
                    inner.drain_timed_out = true;
                    trace!(
                        "MONOIO DEBUG[IoUringDriver]: {} ops still in flight at shutdown, leaked",
                        all
                    );
                    break;
                }
            }
            if all > 0 {
                inner.wait_cqes(SHUTDOWN_POLL);
            }
        }
        // What the loop left: wakers taken in its last round (none if it ended normally).
        drop(held);
    }

    /// Before the ring closes ([`UringInner::drop`]): ops still in flight are those the
    /// shutdown left at its deadline, or ops dropped after it (an op future that outlived its
    /// runtime). Cancel them, wait a little, and leak the data of those still in flight: closing
    /// the ring does not wait for them.
    ///
    /// No `Rc` of the driver is left, so the drops here cannot reach it.
    fn final_drain(&mut self) {
        let runtime = self.runtime_id;
        crate::task::drop_wakes_of(runtime, || self.final_drain_inner());
    }

    fn final_drain_inner(&mut self) {
        let mut wakers = Vec::new();
        self.take_wakers(&mut Vec::new(), &mut wakers);
        // Every op gets a cancel once more (one the shutdown pushed may have been lost, or the
        // op was dropped after it). If the shutdown already waited out its deadline, there is
        // no second wait: what is in flight is leaked at once.
        let mut force = true;
        let start = std::time::Instant::now();
        loop {
            let (all, _) = self.in_flight();
            if all == 0 && !self.waker_op_in_flight() {
                break;
            }
            if self.drain_timed_out || start.elapsed() >= SHUTDOWN_CANCEL_WAIT {
                if force {
                    // For the kernel's own cleanup; the memory is leaked below anyway.
                    self.cancel_in_flight(true, true);
                    let _ = self.submit();
                }
                let mut leak = Vec::new();
                self.ops.slab.for_each_mut(|index, slot| {
                    if slot.kernel_owned() {
                        leak.push(index);
                    }
                });
                trace!(
                    "MONOIO DEBUG[UringInner]: {} ops still in flight at ring close, leaked",
                    leak.len()
                );
                for index in leak {
                    if let Some(slot) = self.ops.slab.get(index) {
                        std::mem::forget(slot.remove());
                    }
                }
                // The eventfd read writes into this box: leak it too if the read is still on.
                #[cfg(feature = "sync")]
                if self.eventfd_installed {
                    std::mem::forget(std::mem::replace(
                        &mut self.eventfd_read_dst,
                        Box::new([0; 8]),
                    ));
                }
                break;
            }
            self.cancel_in_flight(true, force);
            force = false;
            self.wait_cqes(SHUTDOWN_POLL);
        }
        // No `Rc` of the driver is left, so nothing below can reach it while `self` is
        // borrowed. Discards first: they run on the data the deferred slots may share.
        for (data, cqe) in std::mem::take(&mut self.discards) {
            data.borrow_mut().discard(cqe);
        }
        drop(std::mem::take(&mut self.deferred));
        // Woken, as in the shutdown (this runtime's wakes are dropped).
        wakers.extend(self.wakes.drain(..).map(|(waker, _)| waker));
        for waker in wakers {
            waker.wake();
        }
    }
}

impl AsRawFd for IoUringDriver {
    fn as_raw_fd(&self) -> RawFd {
        // SAFETY: user code calls this on the driver handle, never while the driver borrows its
        // state (single thread); a shared borrow that only reads the ring fd.
        unsafe { (*self.inner.get()).uring.as_raw_fd() }
    }
}

impl Drop for IoUringDriver {
    fn drop(&mut self) {
        trace!("MONOIO DEBUG[IoUringDriver]: drop");

        // Deregister thread id
        #[cfg(feature = "sync")]
        {
            crate::driver::thread::unregister_waker_sender(self.thread_id);
        }
        super::ring::unregister(self.thread_id);

        // Then drain the ring. From here no other thread can post a waker to it, and code that
        // looks the ring up (`ring::run_on`) finds it gone, as it will be: a readiness poll or a
        // fixed slot released that way is left in the tables, and the drain cancels the poll.
        UringInner::shutdown(&self.inner, self.thread_id);
    }
}

impl Drop for UringInner {
    fn drop(&mut self) {
        // Wakers on other threads post into the ring by its fd: stop them before it closes.
        #[cfg(feature = "sync")]
        self.shared_waker.close_ring();
        // Nothing the kernel may still use is freed with the slab below (see `final_drain`).
        self.final_drain();
        let _ = self.uring.submitter().submit();
        if self.cfg.ring_index >= 0 {
            let up = RsrcUpdate {
                offset: self.cfg.ring_index as u32,
                resv: 0,
                data: 0,
            };
            // SAFETY: `io_uring_register(IORING_UNREGISTER_RING_FDS)` with `nr_args = 1` reads one
            // `struct io_uring_rsrc_update`; `up` is a live `repr(C)` local of that layout, and the
            // ring fd is still open (`self.uring` is dropped below).
            unsafe {
                libc::syscall(
                    libc::SYS_io_uring_register,
                    self.uring.as_raw_fd(),
                    UNREGISTER_RING_FDS,
                    &up as *const RsrcUpdate,
                    1,
                )
            };
        }
        // SAFETY: `uring` is dropped exactly once, here, as the last use in `drop`; `final_drain`
        // leaked the data of ops still in flight, so closing the ring frees nothing the kernel
        // uses.
        unsafe {
            ManuallyDrop::drop(&mut self.uring);
        }
    }
}

impl Ops {
    const fn new() -> Self {
        Ops { slab: Slab::new() }
    }

    /// Prefetch the slot of a driver op CQE (`user_data` is a slab index below 2^61; a tagged
    /// skipped member, see [`SKIP_MEMBER_TAG`], is rare and skipped).
    #[inline]
    fn prefetch(&self, user_data: u64) {
        if user_data >> 61 == 0 {
            self.slab.prefetch(user_data as usize);
        }
    }

    // Insert a new operation
    #[inline]
    pub(crate) fn insert(&mut self, is_fd: bool, kind: OpKind) -> usize {
        self.slab.insert(MaybeFdLifecycle::new(is_fd, kind))
    }

    // Complete an operation. A CQE for a free slot (which the kernel never posts) is ignored.
    // # Safety
    // Caller must make sure the result is valid.
    #[inline]
    unsafe fn complete(&mut self, index: usize, res: i32, flags: u32) -> lifecycle::Completed {
        match self.slab.get(index) {
            Some(lifecycle) => lifecycle.complete(res, flags),
            None => {
                trace!("MONOIO DEBUG[IoUringDriver]: CQE for free slot {}", index);
                lifecycle::Completed::default()
            }
        }
    }
}

/// The driver state borrowed from its `UnsafeCell`, see [`UringInner::borrow_mut`].
pub(crate) struct InnerMut<'a> {
    inner: &'a mut UringInner,
    #[cfg(debug_assertions)]
    key: usize,
}

impl std::ops::Deref for InnerMut<'_> {
    type Target = UringInner;

    #[inline]
    fn deref(&self) -> &UringInner {
        self.inner
    }
}

impl std::ops::DerefMut for InnerMut<'_> {
    #[inline]
    fn deref_mut(&mut self) -> &mut UringInner {
        self.inner
    }
}

#[cfg(debug_assertions)]
impl Drop for InnerMut<'_> {
    fn drop(&mut self) {
        borrow_track::release(self.key);
    }
}

impl UringInner {
    /// Borrow the driver state from the `UnsafeCell` the driver and its op handles share.
    ///
    /// With debug assertions the borrow is recorded (per ring, thread-local) until the guard is
    /// dropped, and borrowing the same ring again meanwhile panics: that is code the driver ran
    /// under its borrow (a waker, a drop, op code) calling back into the driver, which would
    /// otherwise make a second `&mut` to the same state (#1467). Release builds check nothing.
    ///
    /// # Safety
    /// No other reference into the state of `cell` may be alive while the guard lives, and the
    /// guard must be dropped before code that may reach the driver through another handle runs
    /// (wakers, op data drops, op code, the CQE hook): the driver hands such work to
    /// [`run_deferred`] instead.
    #[inline]
    pub(crate) unsafe fn borrow_mut(cell: &UnsafeCell<UringInner>) -> InnerMut<'_> {
        #[cfg(debug_assertions)]
        let key = borrow_track::acquire(cell.get() as usize);
        InnerMut {
            // SAFETY: no other reference into the state is alive (the caller's contract, checked
            // just above with debug assertions); the `&mut` lives as long as the guard.
            inner: unsafe { &mut *cell.get() },
            #[cfg(debug_assertions)]
            key,
        }
    }
}

/// Debug check of [`UringInner::borrow_mut`]: the rings whose state is borrowed on this thread.
#[cfg(debug_assertions)]
mod borrow_track {
    use std::cell::RefCell;

    thread_local! {
        /// Addresses of the borrowed rings' `UnsafeCell`s (a ring is pinned in its `Rc`).
        static BORROWED: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
    }

    /// Record a borrow of the ring at `key`; panics if it is borrowed already.
    pub(super) fn acquire(key: usize) -> usize {
        // `try_with`: not recorded while the thread's locals are torn down.
        let _ = BORROWED.try_with(|borrowed| {
            let mut borrowed = borrowed.borrow_mut();
            if borrowed.contains(&key) {
                drop(borrowed);
                panic!(
                    "re-entrant borrow of the io_uring driver state (#1467): code the driver ran \
                     under its borrow (a waker, a drop, op code) called back into the driver"
                );
            }
            borrowed.push(key);
        });
        key
    }

    /// The guard of the borrow at `key` is dropped.
    pub(super) fn release(key: usize) {
        let _ = BORROWED.try_with(|borrowed| {
            let mut borrowed = borrowed.borrow_mut();
            if let Some(at) = borrowed.iter().rposition(|&k| k == key) {
                borrowed.swap_remove(at);
            }
        });
    }
}

/// Run what the driver left for after its borrow (#1467): wake the wakers of completed ops, discard
/// the CQEs of dropped multishot ops with their data, and drop the finished slots of dropped ops.
/// Each of these may call back into the driver (submit, cancel, reap: more of the same), so this
/// runs with the state not borrowed and loops until nothing is left.
///
/// Called by `park` and `submit` after the tick, by every entry point that may reap after its
/// borrow, and by the shutdown.
#[inline]
fn run_deferred(cell: &UnsafeCell<UringInner>) {
    let pending = {
        // SAFETY: called by the driver once it holds no borrow of its state (see above), so no
        // other reference into it is alive; the borrow ends with this block.
        let inner = unsafe { UringInner::borrow_mut(cell) };
        !inner.wakes.is_empty() || !inner.discards.is_empty() || !inner.deferred.is_empty()
    };
    if pending {
        run_deferred_slow(cell);
    }
}

/// Wake a waker the tick collected. `cqe_res` is the result of the CQE that completed its op
/// when `small_io_priority` is on: the scheduler classifies the wake by it (a small completion
/// goes to the priority queue), as it did when the tick woke under the CQE (#1467 moved the wake
/// here).
#[inline]
fn wake_with_hint(waker: std::task::Waker, cqe_res: Option<i32>) {
    match cqe_res {
        None => waker.wake(),
        Some(res) => {
            crate::scheduler::set_cqe_hint(res, crate::scheduler::small_io_max());
            waker.wake();
            crate::scheduler::clear_cqe_hint();
        }
    }
}

impl UringInner {
    /// [`run_deferred`] for driver code outside this module that borrowed the state and may
    /// have reaped under that borrow (`doorbell::ring_from_current`): call it once the borrow
    /// ended.
    pub(in crate::driver) fn run_deferred(cell: &UnsafeCell<UringInner>) {
        run_deferred(cell);
    }
}

/// See [`run_deferred`].
///
/// A CQE whose op data is busy (a `run_deferred` up the stack is discarding with it, and the call
/// back into the driver came from that discard) is left, in order, for that outer call; this call
/// returns once a round made no progress.
///
/// The discards of one op run in CQ order only as far as nesting allows (best effort): while an
/// outer call runs the discard of one op, a nested call (that discard calling back into the
/// driver, whose reap brings a later CQE of a *second* op) can run the second op's later CQE
/// before the outer call reaches that op's earlier one. Every `discard_cqe` must therefore be
/// order-insensitive, as the current ones are (a provided buffer back to its ring, a fd
/// closed); each pending discard holds its own `Rc` of the data, so none outlives it.
///
/// Not `#[cold]`: every park or submit that completed an op comes here.
fn run_deferred_slow(cell: &UnsafeCell<UringInner>) {
    loop {
        let (mut wakes, mut discards, mut slots) = {
            // SAFETY: as in `run_deferred`; the borrow ends with this block, before anything taken
            // out runs or is dropped.
            let mut inner = unsafe { UringInner::borrow_mut(cell) };
            if inner.wakes.is_empty() && inner.discards.is_empty() && inner.deferred.is_empty() {
                return;
            }
            (
                std::mem::take(&mut inner.wakes),
                std::mem::take(&mut inner.discards),
                std::mem::take(&mut inner.deferred),
            )
        };
        let mut progress = !wakes.is_empty() || !slots.is_empty();
        // With many ops completing at once the tasks are cold: prefetch the task (header) a
        // waker wakes a few wakes before waking it.
        for (waker, _) in wakes.iter().take(PREFETCH_TASK_AHEAD) {
            crate::utils::slab::prefetch_read(waker.data());
        }
        let mut drain = wakes.drain(..);
        while let Some((waker, cqe_res)) = drain.next() {
            // `as_slice()[0]` is the next wake: index `PREFETCH_TASK_AHEAD - 1` is the one
            // `PREFETCH_TASK_AHEAD` after this.
            if let Some((ahead, _)) = drain.as_slice().get(PREFETCH_TASK_AHEAD - 1) {
                crate::utils::slab::prefetch_read(ahead.data());
            }
            wake_with_hint(waker, cqe_res);
        }
        drop(drain);
        let mut busy = Vec::new();
        for (data, cqe) in discards.drain(..) {
            let ran = match data.try_borrow_mut() {
                Ok(mut discarder) => {
                    discarder.discard(cqe);
                    true
                }
                Err(_) => false,
            };
            if ran {
                progress = true;
            } else {
                busy.push((data, cqe));
            }
        }
        slots.clear();
        // SAFETY: as above; what ran has returned and nothing else borrows the state. Gives the
        // allocations back unless new work came meanwhile, and puts the busy discards in front
        // of new ones (CQ order for their op, best effort: see the doc above).
        let mut inner = unsafe { UringInner::borrow_mut(cell) };
        if inner.wakes.is_empty() {
            inner.wakes = wakes;
        }
        if inner.deferred.is_empty() {
            inner.deferred = slots;
        }
        if busy.is_empty() {
            if inner.discards.is_empty() {
                inner.discards = discards;
            }
        } else {
            busy.append(&mut inner.discards);
            inner.discards = busy;
        }
        if !progress {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::{Context, Waker};

    use super::*;

    const SETUP_SINGLE_ISSUER: u32 = 1 << 12;

    // R22: `setup_flags` must read `io_uring_params.flags`, not a neighbouring field.
    #[test]
    fn setup_flags_reads_the_kernel_flags() {
        let plain = IoUring::<squeue::Entry>::new(8).unwrap();
        assert_eq!(setup_flags(plain.params()), 0);

        let ring = IoUring::<squeue::Entry>::builder()
            .setup_coop_taskrun()
            .setup_single_issuer()
            .build(8)
            .unwrap();
        let flags = setup_flags(ring.params());
        assert_eq!(flags, SETUP_COOP_TASKRUN | SETUP_SINGLE_ISSUER);
        assert!(ring.params().is_setup_single_issuer());
    }

    // R15: a stale op index is a panic, not undefined behaviour.
    #[test]
    #[should_panic(expected = "op index is not in the driver slab")]
    fn poll_op_with_a_stale_index_panics() {
        crate::builder::BUILD_THREAD_ID.set(&usize::MAX, || {
            let driver = IoUringDriver::new_with_entries(
                &io_uring::IoUring::builder(),
                Some(8),
                DriverOptions::default(),
            )
            .unwrap();
            let mut cx = Context::from_waker(Waker::noop());
            let _ = UringInner::poll_op(&driver.inner, 4242, &mut cx);
        });
    }

    /// #1467: code the driver runs on behalf of ops (a waker, a waker's drop, `uring_op`,
    /// `discard_cqe`) may call back into the driver. The driver must not hold `&mut UringInner`
    /// while it runs such code: in debug builds `UringInner::borrow_mut` panics on the second
    /// borrow ("re-entrant borrow"), where a release build would alias the `&mut` (UB). Miri
    /// can't run the ring, so this check is the guard; the lifecycle halves run under miri.
    mod reentry {
        use std::{
            cell::{Cell, RefCell},
            task::{Poll, RawWaker, RawWakerVTable},
        };

        use super::*;

        thread_local! {
            static DRIVER: RefCell<Option<Rc<UnsafeCell<UringInner>>>> =
                const { RefCell::new(None) };
            static REENTERED: Cell<usize> = const { Cell::new(0) };
        }

        fn reentered() -> usize {
            REENTERED.with(Cell::get)
        }

        /// Call into the driver as user code may: submit a NOP and drop its op at once (a
        /// cancel, a dropped op's slot).
        fn reenter() {
            let Some(driver) = DRIVER.with(|d| d.borrow().clone()) else {
                return;
            };
            REENTERED.with(|n| n.set(n.get() + 1));
            let op = UringInner::submit_with_data(&driver, Nop).expect("re-entrant submit");
            drop(op);
        }

        struct Nop;

        impl OpAble for Nop {
            fn uring_op(&mut self) -> squeue::Entry {
                opcode::Nop::new().build()
            }
        }

        /// A NOP whose `uring_op` calls into the driver.
        struct ReenterOnBuild;

        impl OpAble for ReenterOnBuild {
            fn uring_op(&mut self) -> squeue::Entry {
                reenter();
                opcode::Nop::new().build()
            }
        }

        /// A multishot timeout (every 1 ms) whose `discard_cqe` calls into the driver.
        struct Ticker {
            ts: Box<Timespec>,
            discarded: Rc<Cell<usize>>,
        }

        impl Ticker {
            fn new(discarded: &Rc<Cell<usize>>) -> Self {
                Self {
                    ts: Box::new(Timespec::new().nsec(1_000_000)),
                    discarded: discarded.clone(),
                }
            }
        }

        impl OpAble for Ticker {
            const KIND: OpKind = OpKind::Multishot;

            fn uring_op(&mut self) -> squeue::Entry {
                opcode::Timeout::new(&*self.ts)
                    .flags(types::TimeoutFlags::MULTISHOT)
                    .build()
            }

            fn discard_cqe(&mut self, _cqe: Cqe) {
                self.discarded.set(self.discarded.get() + 1);
                reenter();
            }
        }

        /// A waker that calls into the driver when it is woken and when it is dropped.
        fn reentering_waker() -> Waker {
            // A `static`: one address, so `will_wake` holds for clones (a waker that does not
            // match, which the slot replaces, is covered by `repolled_*`).
            static VTABLE: RawWakerVTable = RawWakerVTable::new(
                |_| RawWaker::new(std::ptr::null(), &VTABLE),
                |_| reenter(),
                |_| reenter(),
                |_| reenter(),
            );
            // SAFETY: the vtable's functions ignore the (null) data pointer, and `clone` returns a
            // waker with the same vtable; nothing is shared across threads (the test's thread).
            unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
        }

        fn in_flight(driver: &IoUringDriver) -> usize {
            // SAFETY: test code between driver calls: no other borrow of the state is alive.
            unsafe { UringInner::borrow_mut(&driver.inner) }
                .in_flight()
                .0
        }

        /// Park until `done` or 5 s.
        fn park_until(driver: &IoUringDriver, mut done: impl FnMut() -> bool) {
            let start = std::time::Instant::now();
            while !done() {
                assert!(start.elapsed() < Duration::from_secs(5), "timed out");
                driver.park_timeout(Duration::from_millis(5)).unwrap();
            }
        }

        fn with_driver(f: impl FnOnce(&IoUringDriver)) {
            crate::builder::BUILD_THREAD_ID.set(&usize::MAX, || {
                let driver = IoUringDriver::new_with_entries(
                    &io_uring::IoUring::builder(),
                    Some(64),
                    DriverOptions::default(),
                )
                .unwrap();
                DRIVER.with(|d| *d.borrow_mut() = Some(driver.inner.clone()));
                REENTERED.with(|n| n.set(0));
                f(&driver);
                // The re-entrant NOPs (dropped at once) finish too.
                park_until(&driver, || in_flight(&driver) == 0);
                DRIVER.with(|d| d.borrow_mut().take());
            });
        }

        /// Single-shot op: `uring_op` (`push_op`) and the waker the tick hands out (woken after
        /// its borrow, which consumes it) call into the driver.
        #[test]
        fn waker_and_uring_op_reenter_the_driver() {
            with_driver(|driver| {
                let mut op = UringInner::submit_with_data(&driver.inner, ReenterOnBuild).unwrap();
                assert_eq!(reentered(), 1, "uring_op called into the driver");

                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(op.poll_meta(&mut cx).is_pending());
                // The NOP completes at the next enter: the tick hands the waker out, and it is
                // woken after the borrow (`run_deferred`).
                park_until(driver, || reentered() >= 2);
                assert!(matches!(op.poll_meta(&mut cx), Poll::Ready(_)));
                let _ = cx;
                drop(waker);
            });
        }

        /// A dropped op whose future had stored a waker: `drop_op_with` hands the waker out and
        /// drops it after the borrow (review #1098 M1, case a).
        #[test]
        fn dropped_op_drops_its_waker_after_the_borrow() {
            with_driver(|driver| {
                let mut op = UringInner::submit_with_data(&driver.inner, Nop).unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(op.poll_meta(&mut cx).is_pending());
                let before = reentered();
                // `Waiting(waker)` -> `Ignored`: the stored clone is dropped after the borrow.
                drop(op);
                assert!(reentered() > before, "the stored waker was dropped");
                let _ = cx;
                drop(waker);
            });
        }

        /// An op polled again with another waker: the replaced waker is dropped after the poll's
        /// borrow (review #1098 M1, case b).
        #[test]
        fn repolled_op_drops_the_replaced_waker_after_the_borrow() {
            with_driver(|driver| {
                let mut op = UringInner::submit_with_data(&driver.inner, Nop).unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(op.poll_meta(&mut cx).is_pending());
                let before = reentered();
                let mut other = Context::from_waker(Waker::noop());
                assert!(op.poll_meta(&mut other).is_pending());
                assert!(reentered() > before, "the replaced waker was dropped");
                park_until(driver, || {
                    matches!(op.poll_meta(&mut other), Poll::Ready(_))
                });
                let _ = cx;
                drop(waker);
            });
        }

        /// A multishot op polled again with another waker: the replaced waker is dropped after
        /// the poll's borrow (review #1098 M1, `poll_multi`).
        #[test]
        fn repolled_multishot_drops_the_replaced_waker_after_the_borrow() {
            with_driver(|driver| {
                let rc = &driver.inner;
                let discarded = Rc::new(Cell::new(0));
                let mut t = Ticker::new(&discarded);
                let index = UringInner::submit_index(rc, &mut t).unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(UringInner::poll_multi(rc, index, &mut cx).is_pending());
                let before = reentered();
                let mut other = Context::from_waker(Waker::noop());
                assert!(UringInner::poll_multi(rc, index, &mut other).is_pending());
                assert!(reentered() > before, "the replaced waker was dropped");
                UringInner::drop_multi(rc, index, &mut Some(t));
                park_until(driver, || in_flight(driver) == 0);
                let _ = cx;
                drop(waker);
            });
        }

        /// Push NOPs (kept in flight: their ops are returned, not dropped) until the SQ is
        /// full, so that the next push has to flush it and reap (`reserve_sqes`).
        fn fill_sq(driver: &IoUringDriver) -> Vec<Op<Nop>> {
            let rc = &driver.inner;
            let mut ops = Vec::new();
            loop {
                let full = {
                    // SAFETY: test code between driver calls: no other borrow of the state is
                    // alive; the borrow ends with this block.
                    let mut inner = unsafe { UringInner::borrow_mut(rc) };
                    let limit = inner.cfg.sq_limit;
                    let sq = inner.uring.submission();
                    sq_free(sq.len(), sq.capacity(), limit, 2) < 2
                };
                if full {
                    return ops;
                }
                ops.push(UringInner::submit_with_data(rc, Nop).unwrap());
            }
        }

        /// `push_op_with_timeout`: the op's `uring_op` calls into the driver, and the reap the
        /// push runs to make room for its two SQEs wakes a waker that does too, after the
        /// push's borrow (review #1098 m5).
        #[test]
        fn timeout_push_and_its_reap_reenter_the_driver() {
            with_driver(|driver| {
                let rc = &driver.inner;
                let mut first = UringInner::submit_with_data(rc, Nop).unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(first.poll_meta(&mut cx).is_pending());
                let filler = fill_sq(driver);
                assert_eq!(reentered(), 0);
                let ts = Box::new(Timespec::new().sec(5));
                let op = UringInner::try_submit_with_timeout(rc, ReenterOnBuild, &*ts)
                    .map_err(|(e, _)| e)
                    .unwrap();
                // 1: `uring_op`; 2: `first`'s waker, handed out by the reap that made room and
                // woken after the push's borrow.
                assert!(reentered() >= 2, "reentered {}", reentered());
                assert!(matches!(first.poll_meta(&mut cx), Poll::Ready(_)));
                drop(filler);
                drop(op);
                // The kernel read `ts` when it took the SQEs; wait for every CQE anyway.
                park_until(driver, || in_flight(driver) == 0);
                drop(ts);
                let _ = cx;
                drop(waker);
            });
        }

        /// A doorbell rung from its own ring (`doorbell::ring_from_current`, through an
        /// `event_channel` send on the receiver's thread): its waker is woken after the borrow
        /// and may call into the driver (review #1098 M2).
        #[test]
        fn doorbell_rung_from_the_current_ring_wakes_after_the_borrow() {
            use std::future::Future;

            let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
                .build()
                .unwrap();
            rt.block_on(async {
                crate::driver::CURRENT.with(|inner| {
                    DRIVER.with(|d| *d.borrow_mut() = Some(inner.0.clone()));
                });
                REENTERED.with(|n| n.set(0));
                let (tx, mut rx) = crate::driver::msg_ring::event_channel::<u32>().unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                {
                    let mut recv = std::pin::pin!(rx.recv());
                    // Publishes the bell with this waker.
                    assert!(recv.as_mut().poll(&mut cx).is_pending());
                    let before = reentered();
                    tx.send(7).unwrap();
                    assert!(reentered() > before, "the bell's waker was woken");
                    let mut other = Context::from_waker(Waker::noop());
                    assert_eq!(recv.as_mut().poll(&mut other), Poll::Ready(Some(7)));
                }
                drop(rx);
                drop(tx);
                let _ = cx;
                drop(waker);
                DRIVER.with(|d| d.borrow_mut().take());
            });
        }

        thread_local! {
            /// Panic messages `reenter_caught` caught (see there).
            static CAUGHT: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
        }

        /// [`reenter`], with a panic caught and recorded for the test to assert on: the debug
        /// check's "re-entrant borrow" panic unwinding out of a waker the driver drops would
        /// unwind through `block_on` and abort the test binary (a panic in a drop while
        /// unwinding) instead of failing the one test.
        fn reenter_caught() {
            if let Err(payload) = std::panic::catch_unwind(reenter) {
                let msg = payload
                    .downcast_ref::<&str>()
                    .map(|s| s.to_string())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "(non-string panic)".to_string());
                CAUGHT.with(|c| c.borrow_mut().push(msg));
            }
        }

        /// Fail the test if a re-entry from a waker panicked.
        fn assert_no_caught_panic() {
            let caught = CAUGHT.with(|c| std::mem::take(&mut *c.borrow_mut()));
            assert!(
                caught.is_empty(),
                "a waker's call into the driver panicked: {caught:?}"
            );
        }

        /// Like [`reentering_waker`], but a panic of the re-entry is caught ([`reenter_caught`]).
        fn catching_waker() -> Waker {
            static VTABLE: RawWakerVTable = RawWakerVTable::new(
                |_| RawWaker::new(std::ptr::null(), &VTABLE),
                |_| reenter_caught(),
                |_| reenter_caught(),
                |_| reenter_caught(),
            );
            // SAFETY: the vtable's functions ignore the (null) data pointer, and `clone` returns a
            // waker with the same vtable; nothing is shared across threads (the test's thread).
            unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
        }

        /// Run `f` on a runtime whose driver `reenter` calls into.
        fn with_runtime(f: impl FnOnce()) {
            let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
                .build()
                .unwrap();
            rt.block_on(async {
                crate::driver::CURRENT.with(|inner| {
                    DRIVER.with(|d| *d.borrow_mut() = Some(inner.0.clone()));
                });
                REENTERED.with(|n| n.set(0));
                CAUGHT.with(|c| c.borrow_mut().clear());
                f();
                DRIVER.with(|d| d.borrow_mut().take());
            });
        }

        /// A doorbell polled with a waker that does not match the one it holds
        /// (`Doorbell::poll`): the waker it replaces is dropped after the borrow, and its drop
        /// may call into the driver (#1479).
        #[test]
        fn doorbell_poll_drops_the_replaced_waker_after_the_borrow() {
            with_runtime(|| {
                let bell = crate::driver::doorbell::Doorbell::register().unwrap();
                let waker = catching_waker();
                // The bell keeps a clone of `waker`.
                assert!(bell.poll(&mut Context::from_waker(&waker)).is_pending());
                let before = reentered();
                // A waker that does not `will_wake` the kept one: the clone is replaced.
                assert!(bell
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending());
                assert!(reentered() > before, "the replaced waker was dropped");
                assert_no_caught_panic();
                drop(bell);
                drop(waker);
                assert_no_caught_panic();
            });
        }

        /// A doorbell dropped while it holds a waker (`Drop for Doorbell`): the waker is dropped
        /// after the borrow, and its drop may call into the driver (#1479).
        #[test]
        fn doorbell_drop_drops_its_waker_after_the_borrow() {
            with_runtime(|| {
                let bell = crate::driver::doorbell::Doorbell::register().unwrap();
                let waker = catching_waker();
                assert!(bell.poll(&mut Context::from_waker(&waker)).is_pending());
                let before = reentered();
                drop(bell);
                assert!(reentered() > before, "the bell's waker was dropped");
                assert_no_caught_panic();
                // The slot is free again: a new bell reuses it, with no waker left in it.
                let bell = crate::driver::doorbell::Doorbell::register().unwrap();
                drop(bell);
                drop(waker);
                assert_no_caught_panic();
            });
        }

        /// Multishot op: the waker (woken by the tick; dropped by `drop_multi`) and
        /// `discard_cqe` (of the CQEs queued when the handle is dropped, and of those the tick
        /// reaps after) call into the driver.
        #[test]
        fn multishot_waker_and_discards_reenter_the_driver() {
            with_driver(|driver| {
                let rc = &driver.inner;

                // A: polled, so the slot holds the waker; dropped while it does.
                let discarded_a = Rc::new(Cell::new(0));
                let mut a = Ticker::new(&discarded_a);
                let index = UringInner::submit_index(rc, &mut a).unwrap();
                let waker = reentering_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(UringInner::poll_multi(rc, index, &mut cx).is_pending());
                park_until(driver, || reentered() >= 1);
                // Take the queued CQEs; the last poll leaves the waker in the slot.
                while UringInner::poll_multi(rc, index, &mut cx).is_ready() {}
                let before = reentered();
                UringInner::drop_multi(rc, index, &mut Some(a));
                assert!(reentered() > before, "the slot's waker was dropped");
                // The CQEs until the cancel lands are discarded after the tick's borrow: at least
                // the final one (the cancel ends the op with `-ECANCELED`), so this is not left to
                // the 1 ms timer.
                let at_drop = discarded_a.get();
                park_until(driver, || in_flight(driver) == 0);
                assert!(
                    discarded_a.get() > at_drop,
                    "the tick's discard of A's final CQE ran"
                );
                let _ = cx;
                drop(waker);

                // B: never polled, so its CQEs queue up; dropped with CQEs queued.
                let discarded_b = Rc::new(Cell::new(0));
                let mut b = Ticker::new(&discarded_b);
                let index = UringInner::submit_index(rc, &mut b).unwrap();
                for _ in 0..3 {
                    driver.park_timeout(Duration::from_millis(5)).unwrap();
                }
                let before = reentered();
                UringInner::drop_multi(rc, index, &mut Some(b));
                assert!(discarded_b.get() >= 1, "queued CQEs discarded at the drop");
                assert!(reentered() > before);
                park_until(driver, || in_flight(driver) == 0);
            });
        }
    }
}
