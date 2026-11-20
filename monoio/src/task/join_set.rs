//! `JoinSet`: a collection of spawned tasks, joined in completion order (tokio's
//! `task::JoinSet`).

use std::{
    collections::VecDeque,
    fmt,
    future::{poll_fn, Future},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    task::{Context, Poll, Wake, Waker},
};

use super::{AbortHandle, Id, JoinError, JoinHandle};

/// A set of tasks spawned on the current runtime, joined in the order they finish.
///
/// Dropping the set aborts all its tasks (each is cancelled at its next poll, on its owner
/// thread). [`detach_all`](Self::detach_all) lets them run on instead.
///
/// `join_next` polls only the tasks that woke it (each entry has its own waker), so a set of
/// many tasks costs O(1) per completion.
pub struct JoinSet<T> {
    slots: Vec<Option<Entry<T>>>,
    free: Vec<usize>,
    len: usize,
    /// Entries to poll, taken from `shared.ready`.
    local: VecDeque<usize>,
    shared: Arc<Shared>,
}

struct Entry<T> {
    handle: JoinHandle<T>,
    notify: Arc<EntryWaker>,
    waker: Waker,
}

struct Shared {
    inner: Mutex<Ready>,
}

#[derive(Default)]
struct Ready {
    /// Slots whose task woke (or that were never polled).
    list: Vec<usize>,
    /// The task waiting in `join_next`.
    parent: Option<Waker>,
}

struct EntryWaker {
    shared: Arc<Shared>,
    idx: usize,
    /// In `Ready::list` already (or about to be polled).
    queued: AtomicBool,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Ready> {
        // The lock is never held across user code, so it cannot be poisoned by a panic there.
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Wake for EntryWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.queued.swap(true, Ordering::AcqRel) {
            return;
        }
        let parent = {
            let mut ready = self.shared.lock();
            ready.list.push(self.idx);
            ready.parent.take()
        };
        if let Some(parent) = parent {
            parent.wake();
        }
    }
}

impl<T> JoinSet<T> {
    /// An empty set.
    pub fn new() -> JoinSet<T> {
        JoinSet {
            slots: Vec::new(),
            free: Vec::new(),
            len: 0,
            local: VecDeque::new(),
            shared: Arc::new(Shared {
                inner: Mutex::new(Ready::default()),
            }),
        }
    }

    /// The number of tasks in the set (finished ones count until they are joined).
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the set is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<T: 'static> JoinSet<T> {
    /// Spawn `task` on the current runtime and add it to the set.
    ///
    /// # Panics
    /// Outside a runtime.
    pub fn spawn<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T> + 'static,
    {
        self.insert(crate::spawn(task))
    }

    /// Same as [`spawn`](Self::spawn): every monoio task stays on the thread that spawned it.
    pub fn spawn_local<F>(&mut self, task: F) -> AbortHandle
    where
        F: Future<Output = T> + 'static,
    {
        self.insert(crate::spawn(task))
    }

    /// Spawn `task` on `local` and add it to the set.
    pub fn spawn_local_on<F>(&mut self, task: F, local: &super::LocalSet) -> AbortHandle
    where
        F: Future<Output = T> + 'static,
    {
        self.insert(local.spawn_local(task))
    }

    /// Run `f` on the blocking pool ([`spawn_blocking`](crate::spawn_blocking)) and add it to
    /// the set.
    #[cfg(feature = "sync")]
    pub fn spawn_blocking<F>(&mut self, f: F) -> AbortHandle
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send,
    {
        self.insert(crate::spawn_blocking(f))
    }

    fn insert(&mut self, handle: JoinHandle<T>) -> AbortHandle {
        let abort = handle.abort_handle();
        let idx = match self.free.pop() {
            Some(idx) => idx,
            None => {
                self.slots.push(None);
                self.slots.len() - 1
            }
        };
        // Queued from the start: the first `join_next` polls it, which registers its waker.
        let notify = Arc::new(EntryWaker {
            shared: self.shared.clone(),
            idx,
            queued: AtomicBool::new(true),
        });
        let waker = Waker::from(notify.clone());
        self.slots[idx] = Some(Entry {
            handle,
            notify,
            waker,
        });
        self.len += 1;
        self.local.push_back(idx);
        abort
    }

    /// Wait for the next task to finish and return its output. `None` if the set is empty.
    ///
    /// Cancel safe: if the future is dropped before it completes, no output is lost.
    pub async fn join_next(&mut self) -> Option<Result<T, JoinError>> {
        poll_fn(|cx| self.poll_join_next(cx)).await
    }

    /// [`join_next`](Self::join_next), with the id of the task.
    pub async fn join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        poll_fn(|cx| self.poll_join_next_with_id(cx)).await
    }

    /// The output of a task that already finished, without waiting. `None` if no task has
    /// finished (or the set is empty).
    pub fn try_join_next(&mut self) -> Option<Result<T, JoinError>> {
        self.try_join_next_with_id()
            .map(|res| res.map(|(_, out)| out))
    }

    /// [`try_join_next`](Self::try_join_next), with the id of the task.
    pub fn try_join_next_with_id(&mut self) -> Option<Result<(Id, T), JoinError>> {
        self.take_ready();
        // Not async, so it cannot yield: the `JoinHandle` polls ignore the coop budget (as
        // tokio's `try_join_next`), or a spent budget would read as "nothing finished".
        match crate::task::coop::with_unconstrained(|| self.poll_local()) {
            Poll::Ready(res) => Some(res),
            Poll::Pending => None,
        }
    }

    /// Poll for the next finished task; see [`join_next`](Self::join_next).
    pub fn poll_join_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<T, JoinError>>> {
        self.poll_join_next_with_id(cx)
            .map(|opt| opt.map(|res| res.map(|(_, out)| out)))
    }

    /// Poll for the next finished task, with its id; see
    /// [`join_next_with_id`](Self::join_next_with_id).
    pub fn poll_join_next_with_id(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(Id, T), JoinError>>> {
        if self.len == 0 {
            return Poll::Ready(None);
        }
        // Register before taking the list: a wake after this point wakes `cx`.
        {
            let mut ready = self.shared.lock();
            match &ready.parent {
                Some(w) if w.will_wake(cx.waker()) => {}
                _ => ready.parent = Some(cx.waker().clone()),
            }
            self.local.extend(ready.list.drain(..));
        }
        self.poll_local().map(Some)
    }

    fn take_ready(&mut self) {
        let mut ready = self.shared.lock();
        self.local.extend(ready.list.drain(..));
    }

    /// Poll the queued entries until one finishes.
    fn poll_local(&mut self) -> Poll<Result<(Id, T), JoinError>> {
        while let Some(idx) = self.local.pop_front() {
            let Some(entry) = self.slots.get_mut(idx).and_then(Option::as_mut) else {
                // A stale wake of a slot joined since.
                continue;
            };
            // Before polling: a wake from now on queues the entry again.
            entry.notify.queued.store(false, Ordering::Release);
            let mut cx = Context::from_waker(&entry.waker);
            if let Poll::Ready(res) = Pin::new(&mut entry.handle).poll(&mut cx) {
                let entry = self.slots[idx].take().expect("slot is occupied");
                self.free.push(idx);
                self.len -= 1;
                let id = entry.handle.id();
                return Poll::Ready(res.map(|out| (id, out)));
            }
        }
        Poll::Pending
    }

    /// Abort every task and wait for all of them to finish; their outputs are dropped.
    pub async fn shutdown(&mut self) {
        self.abort_all();
        while self.join_next().await.is_some() {}
    }

    /// Wait for every task and return their outputs in completion order.
    ///
    /// # Panics
    /// If a task panicked (the panic is resumed) or was cancelled.
    pub async fn join_all(mut self) -> Vec<T> {
        let mut out = Vec::with_capacity(self.len);
        while let Some(res) = self.join_next().await {
            match res {
                Ok(v) => out.push(v),
                Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                Err(e) => panic!("{e}"),
            }
        }
        out
    }
}

impl<T> JoinSet<T> {
    /// Abort every task. They stay in the set: `join_next` returns each one (cancelled, or its
    /// output if it finished first).
    pub fn abort_all(&mut self) {
        for entry in self.slots.iter().flatten() {
            entry.handle.abort();
        }
    }

    /// Remove every task from the set without aborting it: they run on, detached.
    pub fn detach_all(&mut self) {
        self.slots.clear();
        self.free.clear();
        self.local.clear();
        self.len = 0;
        self.shared.lock().list.clear();
    }
}

impl<T> Drop for JoinSet<T> {
    fn drop(&mut self) {
        self.abort_all();
    }
}

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> fmt::Debug for JoinSet<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinSet").field("len", &self.len).finish()
    }
}
