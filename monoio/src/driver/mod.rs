/// Monoio Driver.
pub(crate) mod op;
pub(crate) mod shared_fd;
#[cfg(feature = "sync")]
pub(crate) mod thread;

mod buf_ring;
mod chain;
pub(crate) mod doorbell;
mod fixed_buf;
pub(crate) mod fixed_files;
#[cfg_attr(not(feature = "sync"), allow(dead_code))]
pub(crate) mod gk_arena;
pub(crate) mod kernel;
mod msg_ring;
pub(crate) mod msghdr_pool;
pub mod raw;
pub(crate) mod readiness;
pub(crate) mod ring;
pub(crate) mod uring;
mod util;

use std::{
    io,
    task::{Context, Poll},
    time::Duration,
};

pub(crate) use self::fixed_files::register_fixed_files;
// Only the compat runtime (feature `sync`) calls it from outside the channel.
#[cfg(feature = "sync")]
pub(crate) use self::msg_ring::drop_dead_senders;
use self::op::{CompletionMeta, Op, OpAble};
#[doc(hidden)]
pub use self::uring::layout;
pub(crate) use self::uring::DriverOptions;
#[cfg(feature = "metrics")]
pub use self::uring::DriverStats;
pub use self::uring::IoUringDriver;
use self::uring::UringInner;

/// Unpark a runtime of another thread.
pub(crate) mod unpark {
    #[allow(unreachable_pub, dead_code)]
    pub trait Unpark: Sync + Send + 'static {
        /// Unblocks a thread that is blocked by the associated `Park` handle.
        ///
        /// Calling `unpark` atomically makes available the unpark token, if it
        /// is not already available.
        ///
        /// # Panics
        ///
        /// This function **should** not panic, but ultimately, panics are left
        /// as an implementation detail. Refer to the documentation for
        /// the specific `Unpark` implementation
        fn unpark(&self) -> std::io::Result<()>;
    }
}

impl unpark::Unpark for Box<dyn unpark::Unpark> {
    fn unpark(&self) -> io::Result<()> {
        (**self).unpark()
    }
}

impl unpark::Unpark for std::sync::Arc<dyn unpark::Unpark> {
    fn unpark(&self) -> io::Result<()> {
        (**self).unpark()
    }
}

/// Core driver trait.
pub trait Driver {
    /// Run with driver TLS.
    fn with<R>(&self, f: impl FnOnce() -> R) -> R;
    /// Submit ops to kernel and process returned events.
    fn submit(&self) -> io::Result<()>;
    /// Wait infinitely and process returned events.
    fn park(&self) -> io::Result<()>;
    /// Wait with timeout and process returned events.
    fn park_timeout(&self, duration: Duration) -> io::Result<()>;

    /// The struct to wake thread from another.
    #[cfg(feature = "sync")]
    type Unpark: unpark::Unpark;

    /// Get Unpark.
    #[cfg(feature = "sync")]
    fn unpark(&self) -> Self::Unpark;

    /// The runtime is being dropped (inside it, before its tasks are shut down): let the
    /// in-flight ops marked to finish at shutdown (staged file writes) complete, for a bounded
    /// time, so that dropping their tasks does not cancel them. Their completions wake tasks
    /// that will not run any more.
    #[doc(hidden)]
    fn finish_marked_ops(&self) {}
}

scoped_thread_local!(pub(crate) static CURRENT: Inner);

/// The counters of the current thread's driver, see [`IoUringDriver::stats`]. Needs the
/// `metrics` feature.
///
/// # Panics
/// Panics if called outside of a monoio runtime.
#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
pub fn driver_stats() -> DriverStats {
    CURRENT.with(|inner| {
        // SAFETY: called by user code on the ring's thread, never from inside the driver: the only
        // code outside the driver it runs under its borrow is a waker's `clone` (wakes, drops,
        // discards and the hook run after it, #1467; a `clone` calling back into the driver is
        // a bug the debug check reports). So no other reference into its state is alive. The
        // borrow only reads the counters and ends with the statement.
        unsafe { UringInner::borrow_mut(&inner.0) }.stats()
    })
}

/// Reset the counters of the current thread's driver, see [`IoUringDriver::reset_stats`].
/// Needs the `metrics` feature.
///
/// # Panics
/// Panics if called outside of a monoio runtime.
#[cfg(feature = "metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
pub fn reset_driver_stats() {
    CURRENT.with(|inner| {
        // SAFETY: as in `driver_stats`; the borrow only resets the counters and ends with the
        // statement.
        unsafe { UringInner::borrow_mut(&inner.0) }.reset_stats()
    })
}

/// Zero-copy notifications seen by every io_uring driver of the process, see
/// [`zero_copy_usage`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ZeroCopyUsage {
    /// Notification CQEs (`IORING_CQE_F_NOTIF`) of zero-copy sends (`SEND_ZC`/`SENDMSG_ZC`):
    /// one per send that the kernel accepted, once it released the buffer.
    pub notifications: u64,
    /// Those of them whose data the kernel copied after all, or for which it did not use
    /// zero-copy (`IORING_NOTIF_USAGE_ZC_COPIED`, reported because every zero-copy send sets
    /// `IORING_SEND_ZC_REPORT_USAGE`, on Linux 6.2+; older kernels report nothing, so this stays
    /// 0 there). Over loopback every send is copied; on a NIC with scatter-gather none should be.
    pub copied: u64,
}

/// The zero-copy notifications of all runtimes of the process so far (relaxed counters, no
/// `metrics` feature needed; they are never reset). Read it before and after a piece of work
/// and subtract.
pub fn zero_copy_usage() -> ZeroCopyUsage {
    use std::sync::atomic::Ordering::Relaxed;
    ZeroCopyUsage {
        notifications: uring::ZC_NOTIFICATIONS.load(Relaxed),
        copied: uring::ZC_COPIED.load(Relaxed),
    }
}

/// Run the kernel's deferred task work of this thread's ring now (a GETEVENTS enter that never
/// waits), after pushing out the SQ. On a `DEFER_TASKRUN` ring the completion of an op submitted
/// by a plain submit, such as the cancel of a dropped socket's readiness poll (whose file
/// reference keeps the socket from closing), runs only inside such an enter. Cold: the runtime
/// calls it once when a `block_on` returns, since nothing may drive the ring afterwards. A no-op
/// outside a runtime and on rings without `DEFER_TASKRUN`.
pub(crate) fn drain_task_work() {
    if !CURRENT.is_set() {
        return;
    }
    CURRENT.with(|inner| {
        // SAFETY: called by the runtime between task polls (`block_on`'s return path), on the
        // ring's own thread (`CURRENT`); no borrow of the driver state is live there. Nothing
        // under this borrow calls out of the driver: the drain enter publishes recycled buffer
        // ring entries and enters the kernel, and reaps nothing (its CQEs wait for the next
        // tick), so there is nothing for `run_deferred` either.
        let mut uring = unsafe { UringInner::borrow_mut(&inner.0) };
        if uring.is_defer_taskrun() {
            let _ = uring.drain_enter();
        }
    })
}

#[derive(Clone)]
pub(crate) struct Inner(std::rc::Rc<std::cell::UnsafeCell<UringInner>>);

impl Inner {
    fn submit_with<T: OpAble>(&self, data: T) -> io::Result<Op<T>> {
        UringInner::submit_with_data(&self.0, data)
    }

    #[inline]
    fn poll_op(&self, index: usize, cx: &mut Context<'_>) -> Poll<CompletionMeta> {
        UringInner::poll_op(&self.0, index, cx)
    }

    #[inline]
    fn drop_op<T: 'static>(&self, index: usize, data: &mut Option<T>, skip_cancel: bool) {
        UringInner::drop_op(&self.0, index, data, skip_cancel)
    }

    /// [`drop_op`](Self::drop_op) of an `Op`'s own data: a zero-copy send gives up its socket
    /// guard at its send result ([`OpAble::take_fd_guard`]).
    #[inline]
    fn drop_op_data<T: OpAble + 'static>(
        &self,
        index: usize,
        data: &mut Option<T>,
        skip_cancel: bool,
    ) {
        UringInner::drop_op_with(
            &self.0,
            index,
            data,
            skip_cancel,
            uring::IgnoredData::new_op::<T>,
        )
    }

    pub(super) unsafe fn cancel_op(&self, op_canceller: &op::OpCanceller) {
        UringInner::cancel_op(&self.0, op_canceller.index)
    }
}

/// The UnparkHandle.
#[cfg(feature = "signal")]
pub(crate) use self::uring::UnparkHandle;

#[cfg(feature = "signal")]
impl UnparkHandle {
    pub(crate) fn current() -> Self {
        CURRENT.with(|inner| UringInner::unpark(&inner.0))
    }
}
