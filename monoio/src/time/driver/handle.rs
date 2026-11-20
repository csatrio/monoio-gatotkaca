use std::{fmt, sync::Arc};

use super::wheel::Wheel;
use crate::{driver::ring::RingId, utils::spin_lock::SpinGuard};

// The current runtime's timer as `TimerEntry` sees it, for the loom models (`loom_tests`): a model
// thread acts as runtime B by setting its wheel here, so `TimerEntry::localize` moves entries to
// it. The runtime's own thread-locals are plain ones, which loom does not model per thread.
#[cfg(loom)]
loom::thread_local! {
    static MODEL_CURRENT: std::cell::RefCell<Option<Handle>> = std::cell::RefCell::new(None);
}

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
    pub(crate) fn wake_ring(&self) {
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
    #[track_caller]
    pub(crate) fn current() -> Self {
        // No ring on this thread: the wheel of the compat runtime entered here (a blocking thread,
        // `Handle::enter`), as tokio's timers work wherever its runtime is entered. Outside any
        // runtime: tokio's wording (the `tokio` shim's timers are these; tokio's own tests match the
        // message), instead of the scoped-TLS assertion.
        if !crate::runtime::CURRENT.is_set() {
            #[cfg(feature = "sync")]
            if let Some(handle) = crate::multi_thread::compat::entered_timer() {
                return handle;
            }
            panic!(
                "there is no reactor running, must be called from the context of a Tokio 1.x \
                 runtime (no monoio runtime on this thread)"
            );
        }
        crate::runtime::CURRENT.with(|c| {
            c.time_handle.clone().expect(
                "unable to get time handle, maybe you have not enable_timer on creating runtime?",
            )
        })
    }

    /// The current runtime's timer, if there is a runtime and it has one.
    // Under loom `TimerEntry` asks `current_for_entry` instead.
    #[cfg_attr(loom, allow(dead_code))]
    pub(crate) fn try_current() -> Option<Self> {
        crate::runtime::CURRENT.try_with(|c| c.and_then(|c| c.time_handle.clone()))
    }

    /// The ring of the current thread's runtime, as `TimerEntry::is_local` compares it.
    #[cfg(not(loom))]
    #[inline]
    pub(super) fn current_ring() -> RingId {
        crate::driver::ring::current_ring()
    }

    /// The current runtime's timer, as `TimerEntry::relocate` moves entries to it.
    #[cfg(not(loom))]
    #[inline]
    pub(super) fn current_for_entry() -> Option<Self> {
        Self::try_current()
    }

    /// Under loom: the ring of the model thread's wheel (`set_model_current`), `NO_RING` without.
    #[cfg(loom)]
    pub(super) fn current_ring() -> RingId {
        MODEL_CURRENT.with(|c| {
            c.borrow()
                .as_ref()
                .map_or(crate::driver::ring::NO_RING, Handle::ring)
        })
    }

    /// Under loom: the model thread's wheel (`set_model_current`).
    #[cfg(loom)]
    pub(super) fn current_for_entry() -> Option<Self> {
        MODEL_CURRENT.with(|c| c.borrow().clone())
    }

    /// Makes `handle` the current timer of this model thread (runtime B of a loom model), or
    /// none. The model clears it before it ends: the thread local outlives the model's objects.
    /// Test-only: a `--cfg loom` build of the lib as a dependency (the shim's models) has no caller.
    #[cfg(all(test, loom))]
    pub(super) fn set_model_current(handle: Option<Handle>) {
        MODEL_CURRENT.with(|c| *c.borrow_mut() = handle);
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handle")
    }
}
