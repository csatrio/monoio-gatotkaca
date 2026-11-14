use std::{fmt, sync::Arc};

use super::wheel::Wheel;
use crate::{driver::ring::RingId, utils::spin_lock::SpinGuard};

/// Handle to time driver instance: one reference to its shared state.
#[derive(Clone)]
pub(crate) struct Handle {
    inner: Arc<super::Inner>,
}

impl Handle {
    /// Creates a new timer `Handle` from a shared `Inner` timer state.
    pub(super) fn new(inner: Arc<super::Inner>) -> Self {
        Handle { inner }
    }

    /// Access the driver's inner structure
    pub(super) fn get(&self) -> &super::Inner {
        &self.inner
    }

    /// The clock of this wheel's runtime.
    #[cfg_attr(not(feature = "test-util"), allow(dead_code))]
    pub(crate) fn clock(&self) -> &crate::time::Clock {
        &self.inner.time_source.clock
    }

    /// The ring whose thread runs this wheel.
    #[inline]
    pub(super) fn ring(&self) -> RingId {
        self.inner.ring
    }

    /// Locks the wheel.
    #[inline]
    pub(super) fn lock(&self) -> SpinGuard<'_, Wheel> {
        self.inner.wheel.lock()
    }

    /// Panics if the runtime of this wheel is gone: a timer that stays on it would never fire.
    /// For timers used on a thread that runs no timer-enabled runtime (in place).
    #[track_caller]
    pub(super) fn assert_running(&self) {
        if self.is_gone() {
            Self::panic_gone();
        }
    }

    /// The panic of `assert_running`.
    #[cold]
    #[track_caller]
    pub(super) fn panic_gone() -> ! {
        panic!(
            "the runtime of this timer is gone, and this thread runs no timer-enabled runtime \
             to move it to"
        );
    }

    /// Whether the runtime of this wheel is gone. Stored under the wheel's lock (see the
    /// driver's drop): read under it, it orders against the drop's waker sweep.
    pub(super) fn is_gone(&self) -> bool {
        self.inner.gone.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Wakes the runtime that runs this wheel, so it computes its park timeout again: another
    /// thread registered a timer earlier than any it had.
    pub(super) fn wake_ring(&self) {
        // Under loom only counted: the models' wheels belong to no runtime, and the wake would
        // reach for the thread's runtime context (plain thread-locals, which loom does not model).
        #[cfg(loom)]
        self.inner
            .ring_wakes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        #[cfg(all(feature = "sync", not(loom)))]
        crate::runtime::wake_remote(self.ring(), std::task::Waker::noop().clone());
    }
}

impl Handle {
    /// Tries to get a handle to the current timer.
    ///
    /// # Panics
    ///
    /// This function panics if there is no current timer set.
    ///
    /// It can be triggered when `Builder::enable_timer()` or
    /// `Builder::enable_all()` are not included in the builder.
    ///
    /// It can also panic whenever a timer is created outside of a
    /// Monoio runtime. That is why `rt.block_on(delay_for(...))` will panic,
    /// since the function is executed outside of the runtime.
    /// Whereas `rt.block_on(async {delay_for(...).await})` doesn't panic.
    /// And this is because wrapping the function on an async makes it lazy,
    /// and so gets executed inside the runtime successfully without
    /// panicking.
    pub(crate) fn current() -> Self {
        crate::runtime::CURRENT.with(|c| {
            c.time_handle.clone().expect(
                "unable to get time handle, maybe you have not enable_timer on creating runtime?",
            )
        })
    }

    /// The current runtime's timer, if there is a runtime and it has one.
    pub(crate) fn try_current() -> Option<Self> {
        crate::runtime::CURRENT.try_with(|c| c.and_then(|c| c.time_handle.clone()))
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handle")
    }
}
