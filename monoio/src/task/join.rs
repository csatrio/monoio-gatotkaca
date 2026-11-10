use std::{
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    task::{Context, Poll},
};

use super::{raw::RawTask, AbortHandle, Id, JoinError};

/// An owned permission to join a task: awaiting it yields the task's output, or a
/// [`JoinError`] if the task was aborted or panicked.
///
/// Dropping a `JoinHandle` detaches the task: it keeps running. Use [`abort`](Self::abort) to
/// cancel it; the task is then dropped at its next poll, on the thread that owns it.
pub struct JoinHandle<T> {
    raw: RawTask,
    _p: PhantomData<T>,
}

// SAFETY: the handle reaches the task only through its atomic state word, its immutable id and
// the join protocol (`JOIN_INTEREST`/`JOIN_WAKER`), all designed for another thread. The output
// `T` may be taken (`poll`) or dropped (`drop`) on the handle's thread, hence `T: Send`. The
// task's future is polled on its owner thread only, and dropped there whenever the task
// completes, is cancelled, or is shut down by its runtime's drop (`OwnedTasks`, which holds a
// reference of every task bound to the runtime until then). So the last reference, possibly
// this handle on another thread, frees only `Send` data (a `JoinError`, wakers). Tasks never
// bound to a runtime hold `Send` futures (blocking tasks, compat tasks not adopted yet) or are
// owned by a `!Send` value (`LocalSet`'s pending tasks); `block_on`'s main task is shut down in
// place (`shutdown_on_unwind`). A leaked runtime (`mem::forget`) keeps its tasks for good.
unsafe impl<T: Send> Send for JoinHandle<T> {}
// SAFETY: `&JoinHandle` only allows `is_finished`, `abort`, `abort_handle` and `id`, which use
// the atomic state, a ref-count increment or the immutable id; the output is reachable only
// through `Pin<&mut Self>`.
unsafe impl<T: Send> Sync for JoinHandle<T> {}

/// See [`JoinHandle::shutdown_on_unwind`].
#[cfg(feature = "sync")]
pub(crate) struct ShutdownOnUnwind(RawTask);

#[cfg(feature = "sync")]
impl Drop for ShutdownOnUnwind {
    fn drop(&mut self) {
        if std::thread::panicking() {
            // SAFETY: (`JoinHandle::shutdown_on_unwind`) the guard is dropped before its
            // `JoinHandle`, whose reference keeps the task alive; on the owner thread
            // (`block_on`'s), and no poll of the task runs: a task poll catches panics, so
            // this unwind does not come from inside one.
            unsafe { self.0.shutdown() };
        }
    }
}

// As tokio's: a panic while a `JoinHandle` is borrowed cannot leave the task in a broken state
// (its state is atomic; the output is taken whole or not at all).
impl<T> std::panic::UnwindSafe for JoinHandle<T> {}
impl<T> std::panic::RefUnwindSafe for JoinHandle<T> {}

impl<T> JoinHandle<T> {
    /// A guard that shuts the task down when it is dropped during an unwind: `block_on`'s main
    /// task, whose future may borrow from `block_on`'s caller, is dropped in place, before that
    /// frame ends (see `spawn_without_static`). A complete task is left alone.
    ///
    /// The guard must be dropped before this handle, on the task's owner thread.
    #[cfg(feature = "sync")]
    pub(crate) fn shutdown_on_unwind(&self) -> ShutdownOnUnwind {
        ShutdownOnUnwind(self.raw)
    }

    pub(super) fn new(raw: RawTask) -> JoinHandle<T> {
        JoinHandle {
            raw,
            _p: PhantomData,
        }
    }

    /// Checks if the task associated with this `JoinHandle` has finished (completed, panicked
    /// or been cancelled).
    pub fn is_finished(&self) -> bool {
        let state = self.raw.header().state.load();
        state.is_complete()
    }

    /// Abort the task. The task is cancelled at its next poll (on the thread that owns it):
    /// its future is dropped there and awaiting this handle yields a cancelled [`JoinError`].
    /// If the task already completed, its output is kept. Callable from any thread.
    pub fn abort(&self) {
        // SAFETY: the handle holds a ref-count for the duration of the call.
        unsafe { self.raw.abort() }
    }

    /// An [`AbortHandle`] for this task, which can abort it without awaiting it.
    pub fn abort_handle(&self) -> AbortHandle {
        self.raw.header().state.ref_inc();
        // The new ref-count is owned by the `AbortHandle`.
        AbortHandle::new(self.raw)
    }

    /// The id of the task.
    pub fn id(&self) -> Id {
        self.raw.header().id
    }
}

impl<T> Unpin for JoinHandle<T> {}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Coop budget, as tokio's `JoinHandle`: a loop joining finished tasks yields once the
        // budget is spent (the output stays in the task until the next poll). One unit is spent
        // only when the output is taken.
        let budget = std::task::ready!(crate::task::coop::poll_budget(cx));
        let mut ret = Poll::Pending;

        // Try to read the task output. If the task is not yet complete, the
        // waker is stored and is notified once the task does complete.
        //
        // The function must go via the vtable, which requires erasing generic
        // types. To do this, the function "return" is placed on the stack
        // **before** calling the function and is passed into the function using
        // `*mut ()`.
        //
        // SAFETY: `ret` is a `Poll<Result<T, JoinError>>` and `T` is the task's output type.
        unsafe {
            self.raw
                .try_read_output(&mut ret as *mut _ as *mut (), cx.waker());
        }
        if ret.is_ready() {
            crate::task::coop::consume(budget);
        }
        ret
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        if self.raw.header().state.drop_join_handle_fast().is_ok() {
            return;
        }

        self.raw.drop_join_handle_slow();
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle")
            .field("id", &self.id())
            .finish()
    }
}
