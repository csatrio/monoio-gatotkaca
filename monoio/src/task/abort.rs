use std::fmt;

use super::{raw::RawTask, Id};

/// A handle that can abort a task (tokio's `task::AbortHandle`), from any thread, without
/// awaiting it. Dropping it does nothing to the task.
pub struct AbortHandle {
    raw: RawTask,
}

// SAFETY: an `AbortHandle` only touches the task's atomic state word (abort, `is_finished`,
// ref-count) and its immutable id, and never its future or output. Its last ref-count may
// deallocate the task on another thread: by then the output was dropped (by the `JoinHandle`
// or, if that was gone first, by the owner at completion), unless the task never completed;
// that case is the same as for a waker that holds the last ref-count.
unsafe impl Send for AbortHandle {}
// SAFETY: as above; all methods take `&self` and use atomics.
unsafe impl Sync for AbortHandle {}

impl AbortHandle {
    /// `raw`'s caller-owned ref-count moves into the handle.
    pub(super) fn new(raw: RawTask) -> AbortHandle {
        AbortHandle { raw }
    }

    /// Abort the task; see [`JoinHandle::abort`](super::JoinHandle::abort).
    pub fn abort(&self) {
        // SAFETY: the handle holds a ref-count for the duration of the call.
        unsafe { self.raw.abort() }
    }

    /// Whether the task has finished (completed, panicked or been cancelled).
    pub fn is_finished(&self) -> bool {
        self.raw.header().state.load().is_complete()
    }

    /// The id of the task.
    pub fn id(&self) -> Id {
        self.raw.header().id
    }
}

impl Clone for AbortHandle {
    fn clone(&self) -> AbortHandle {
        self.raw.header().state.ref_inc();
        AbortHandle::new(self.raw)
    }
}

impl Drop for AbortHandle {
    fn drop(&mut self) {
        // SAFETY: the handle owns one ref-count and gives it up here.
        unsafe { self.raw.drop_reference() }
    }
}

impl fmt::Debug for AbortHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AbortHandle")
            .field("id", &self.id())
            .finish()
    }
}

// As tokio's (atomic state and a ref count only).
impl std::panic::UnwindSafe for AbortHandle {}
impl std::panic::RefUnwindSafe for AbortHandle {}
