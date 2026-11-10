use std::fmt;
use std::future::Future;

use crate::runtime::Runtime;
use crate::task::JoinHandle;

/// A set of tasks which are executed on the same thread (tokio's `task::LocalSet`).
///
/// gk: a newtype over the engine's [`LocalSet`](monoio::task::LocalSet), with tokio's surface. It is
/// `!Send` like tokio's. Differences from tokio:
/// * tasks spawned while a runtime is current start at once, and run whether or not the set is
///   being driven (they are ordinary tasks of the ring); tasks spawned before that wait until
///   [`run_until`](Self::run_until) or [`block_on`](Self::block_on) starts the set;
/// * dropping the set cancels its tasks;
/// * `impl Future for LocalSet` (waiting for all tasks) and `LocalSet::enter`/`id` are not provided.
pub struct LocalSet {
    inner: monoio::task::LocalSet,
}

impl LocalSet {
    /// Returns a new local task set.
    pub fn new() -> LocalSet {
        LocalSet {
            inner: monoio::task::LocalSet::new(),
        }
    }

    /// Spawns a `!Send` task onto the local task set.
    ///
    /// # Panics
    /// Outside a runtime when the set is not running (never panics before the set runs: the task waits).
    #[track_caller]
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.inner.spawn_local(future)
    }

    /// Runs a future to completion on the given runtime, driving the tasks of this set meanwhile.
    ///
    /// This runs the given future on the current thread, blocking until it is complete.
    #[track_caller]
    pub fn block_on<F>(&self, rt: &Runtime, future: F) -> F::Output
    where
        F: Future,
    {
        rt.block_on(self.run_until(future))
    }

    /// Runs a future to completion on the local set, returning its output.
    ///
    /// Starts the tasks spawned on the set before it ran.
    pub async fn run_until<F>(&self, future: F) -> F::Output
    where
        F: Future,
    {
        self.inner.run_until(future).await
    }
}

impl fmt::Debug for LocalSet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalSet").finish()
    }
}

impl Default for LocalSet {
    fn default() -> LocalSet {
        LocalSet::new()
    }
}
