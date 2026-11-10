//! `LocalSet`, `spawn_local`, `block_in_place` (tokio's names).
//!
//! Every monoio task is already local: it runs on the thread that spawned it, and its future
//! need not be `Send`. So `spawn_local` is [`spawn`](crate::spawn), and a [`LocalSet`] only
//! adds tokio's lifetime rules: tasks spawned on it before it runs start when it runs, and
//! dropping it cancels its tasks.

use std::{cell::RefCell, fmt, future::Future, marker::PhantomData};

use super::{new_task, AbortHandle, JoinHandle, Task};
use crate::{scheduler::LocalScheduler, utils::thread_id::DEFAULT_THREAD_ID, Driver, Runtime};

/// Spawn a `!Send` future on the current thread; the same as [`spawn`](crate::spawn).
///
/// # Panics
/// Outside a runtime.
pub fn spawn_local<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + 'static,
    F::Output: 'static,
{
    crate::spawn(future)
}

/// Run `f` here, now. The runtime has no other thread to move its tasks to, so `f` stalls
/// every task of this thread until it returns; use [`spawn_blocking`](crate::spawn_blocking)
/// for long work.
///
/// Inside `f` the thread does not count as driving a runtime (as in tokio), so blocking calls
/// such as the `tokio` shim's `blocking_recv` are allowed there. A blocking call that waits for
/// a task of this same thread never returns: that task cannot run until `f` does.
///
/// `f` runs without a coop budget (as tokio): a nested executor inside it (such as
/// `futures::executor::block_on`) would otherwise see the caller's spent budget forever, since
/// only the runtime resets it. The caller's budget is back when `f` returns.
pub fn block_in_place<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    struct Depth;
    impl Drop for Depth {
        fn drop(&mut self) {
            IN_PLACE.with(|d| d.set(d.get() - 1));
        }
    }
    IN_PLACE.with(|d| d.set(d.get() + 1));
    let _depth = Depth;
    super::coop::with_unconstrained(f)
}

thread_local! {
    /// How many [`block_in_place`] calls this thread is inside.
    static IN_PLACE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether this thread is inside [`block_in_place`].
#[cfg(feature = "sync")]
pub(crate) fn in_block_in_place() -> bool {
    IN_PLACE.try_with(|d| d.get() > 0).unwrap_or(false)
}

/// A set of tasks bound to the current thread (tokio's `task::LocalSet`).
///
/// - [`spawn_local`](Self::spawn_local) inside a runtime spawns at once; outside, the task
///   waits and starts when the set first runs ([`run_until`](Self::run_until) or
///   [`block_on`](Self::block_on)).
/// - Dropping the set cancels its unfinished tasks: a task not started yet at once, a started
///   one at its next poll (on this thread, inside the runtime).
///
/// Unlike tokio, started tasks also run while the set is not being driven: they are ordinary
/// tasks of the runtime.
pub struct LocalSet {
    started: RefCell<Vec<AbortHandle>>,
    pending: RefCell<Vec<Task<LocalScheduler>>>,
    _not_send: PhantomData<*const ()>,
}

impl LocalSet {
    /// An empty set.
    pub fn new() -> LocalSet {
        LocalSet {
            started: RefCell::new(Vec::new()),
            pending: RefCell::new(Vec::new()),
            _not_send: PhantomData,
        }
    }

    /// Spawn `future` on this set; see the type docs for when it starts.
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        if crate::runtime::CURRENT.is_set() {
            let handle = crate::spawn(future);
            self.track(handle.abort_handle());
            handle
        } else {
            // The owner is the runtime that will run the set, unknown until then: no owner
            // (no waker exists before the first poll); `start_pending` sets it.
            let (task, handle) = new_task(DEFAULT_THREAD_ID, future, LocalScheduler);
            self.track(handle.abort_handle());
            self.pending.borrow_mut().push(task);
            handle
        }
    }

    fn track(&self, abort: AbortHandle) {
        let mut started = self.started.borrow_mut();
        // Forget finished tasks once the list doubled, so it stays O(live tasks).
        if started.len() >= 64 && started.len() == started.capacity() {
            started.retain(|t| !t.is_finished());
        }
        started.push(abort);
    }

    /// Start the tasks spawned before the set ran.
    fn start_pending(&self) {
        let pending = std::mem::take(&mut *self.pending.borrow_mut());
        if pending.is_empty() {
            return;
        }
        crate::runtime::CURRENT.with(|ctx| {
            for task in pending {
                task.set_owner_id(ctx.thread_id);
                ctx.tasks.push(task);
            }
        });
    }

    /// Run `future` to completion inside the current runtime, after starting this set's
    /// waiting tasks.
    ///
    /// # Panics
    /// Outside a runtime (when tasks are waiting).
    pub async fn run_until<F: Future>(&self, future: F) -> F::Output {
        self.start_pending();
        future.await
    }

    /// [`run_until`](Self::run_until) on `rt`: `rt.block_on(self.run_until(future))`.
    pub fn block_on<D: Driver, F: Future>(&self, rt: &mut Runtime<D>, future: F) -> F::Output {
        rt.block_on(self.run_until(future))
    }
}

impl Default for LocalSet {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for LocalSet {
    fn drop(&mut self) {
        for task in self.started.get_mut().drain(..) {
            task.abort();
        }
        for task in self.pending.get_mut().drain(..) {
            task.cancel_unpolled();
        }
    }
}

impl fmt::Debug for LocalSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalSet").finish_non_exhaustive()
    }
}
