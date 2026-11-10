use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::{Rc, Weak};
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
    shared: Rc<Shared>,
}

/// The state of a set that tasks can reach (through a weak handle) to spawn into it.
struct Shared {
    inner: monoio::task::LocalSet,
    live: Rc<Live>,
}

thread_local! {
    /// The set whose task, or `run_until`/`block_on`/poll, is running on this thread.
    static CURRENT: Cell<Option<Weak<Shared>>> = const { Cell::new(None) };
}

/// Installs a set as the thread's current one; restores the previous one on drop (also on unwind).
pub(crate) struct CurrentGuard(Option<Weak<Shared>>);

impl CurrentGuard {
    fn new(set: Weak<Shared>) -> CurrentGuard {
        CurrentGuard(CURRENT.with(|c| c.replace(Some(set))))
    }
}

impl Drop for CurrentGuard {
    fn drop(&mut self) {
        let prev = self.0.take();
        // `try_with`: the slot may already be gone while the thread exits.
        let _ = CURRENT.try_with(|c| c.set(prev));
    }
}

/// Spawns into the current set, if one is installed and alive; gives the future back otherwise.
pub(crate) fn spawn_in_current<F>(future: F) -> Result<JoinHandle<F::Output>, F>
where
    F: Future + 'static,
    F::Output: 'static,
{
    let cur = CURRENT.with(|c| {
        let w = c.take();
        let up = w.as_ref().and_then(Weak::upgrade);
        c.set(w);
        up
    });
    match cur {
        Some(shared) => Ok(shared.spawn(future)),
        None => Err(future),
    }
}

impl Shared {
    fn spawn<F>(self: &Rc<Self>, future: F) -> JoinHandle<F::Output>
    where
        F: Future + 'static,
        F::Output: 'static,
    {
        self.live.count.set(self.live.count.get() + 1);
        let guard = LiveGuard(self.live.clone());
        let weak = Rc::downgrade(self);
        self.inner.spawn_local(async move {
            let _guard = guard;
            let mut future = std::pin::pin!(future);
            // The set is current for each poll of its task, so nested `spawn_local`s join it.
            std::future::poll_fn(move |cx| {
                let _cur = CurrentGuard::new(weak.clone());
                future.as_mut().poll(cx)
            })
            .await
        })
    }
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
            // Wake after the borrow ended: a waker may run arbitrary code.
            let waiter = self.0.waiter.borrow_mut().take();
            if let Some(w) = waiter {
                w.wake();
            }
        }
    }
}

impl LocalSet {
    /// Returns a new local task set.
    pub fn new() -> LocalSet {
        LocalSet {
            shared: Rc::new(Shared {
                inner: monoio::task::LocalSet::new(),
                live: Rc::new(Live::default()),
            }),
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
        self.shared.spawn(future)
    }

    /// Makes this set the current one (target of `task::spawn_local`) until the guard drops.
    pub(crate) fn make_current(&self) -> CurrentGuard {
        CurrentGuard::new(Rc::downgrade(&self.shared))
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
        let mut run = std::pin::pin!(self.shared.inner.run_until(future));
        std::future::poll_fn(|cx| {
            let _cur = self.make_current();
            run.as_mut().poll(cx)
        })
        .await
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
        {
            let _cur = this.make_current();
            let mut start = std::pin::pin!(this.shared.inner.run_until(std::future::ready(())));
            let _ = start.as_mut().poll(cx);
        }
        if this.shared.live.count.get() == 0 {
            Poll::Ready(())
        } else {
            // Drop the old waker after the borrow ended.
            let old = this.shared.live.waiter.borrow_mut().replace(cx.waker().clone());
            drop(old);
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
