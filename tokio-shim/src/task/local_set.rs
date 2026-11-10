use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::runtime::Runtime;
use crate::task::JoinHandle;

/// A set of tasks which are executed on the same thread (tokio's `task::LocalSet`).
///
/// gk: a newtype over the engine's [`LocalSet`](monoio::task::LocalSet), with tokio's surface. It is
/// `!Send` like tokio's. Awaiting the set resolves when every task spawned on it has finished (the
/// shim counts them itself). Differences from tokio:
/// * tasks spawned while a runtime is current start at once, and run whether or not the set is
///   being driven (they are ordinary tasks of the ring); tasks spawned before that wait until the
///   set is run ([`run_until`](Self::run_until), [`block_on`](Self::block_on), or polled);
/// * dropping the set cancels its tasks;
/// * `LocalSet::enter` and `LocalSet::id` are not provided.
pub struct LocalSet {
    inner: monoio::task::LocalSet,
    live: Rc<Live>,
}

/// Tasks of a set that have not finished, and the task waiting for them (the set polled as a future).
#[derive(Default)]
struct Live {
    count: Cell<usize>,
    waiter: RefCell<Option<Waker>>,
}

/// Held by the future of a task of the set; dropped when the task completes or is cancelled.
struct LiveGuard(Rc<Live>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.count.set(self.0.count.get() - 1);
        if self.0.count.get() == 0 {
            if let Some(w) = self.0.waiter.borrow_mut().take() {
                w.wake();
            }
        }
    }
}

impl LocalSet {
    /// Returns a new local task set.
    pub fn new() -> LocalSet {
        LocalSet {
            inner: monoio::task::LocalSet::new(),
            live: Rc::new(Live::default()),
        }
    }

    /// Spawns a `!Send` task onto the local task set.
    ///
    /// Outside a runtime the task waits until the set runs.
    #[track_caller]
    pub fn spawn_local<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.live.count.set(self.live.count.get() + 1);
        let guard = LiveGuard(self.live.clone());
        self.inner.spawn_local(async move {
            let _guard = guard;
            future.await
        })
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

impl Future for LocalSet {
    type Output = ();

    /// Starts the tasks spawned before the set ran, then resolves when all tasks have finished.
    ///
    /// # Panics
    /// Outside a runtime when tasks are waiting to start.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = self.get_mut();
        // `run_until` of an immediate future only starts the waiting tasks.
        let mut start = std::pin::pin!(this.inner.run_until(std::future::ready(())));
        let _ = start.as_mut().poll(cx);
        if this.live.count.get() == 0 {
            Poll::Ready(())
        } else {
            *this.live.waiter.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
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
