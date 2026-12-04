//! Remote spawn (opt in with `MultiThreadBuilder::remote_spawn`): a `Send` closure goes to a
//! worker's control channel; the worker runs it, and it spawns its `!Send` future there.

use std::{
    fmt,
    future::Future,
    panic::{catch_unwind, AssertUnwindSafe},
    pin::Pin,
    sync::{atomic::Ordering, Arc, Mutex, Weak},
    task::{Context, Poll, Waker},
    thread,
};

use super::{CatchUnwind, Handle, Msg, WORKER};
use crate::{
    task::{Id, JoinError},
    uring::{EventSender, SendError},
};

impl Handle {
    /// Run `f` on worker `i` and spawn the future it returns there. `f` is `Send`; the future
    /// need not be. From worker `i` itself the task is spawned at once; otherwise `f` goes
    /// through the worker's control channel and runs while that worker is inside a `block_on`.
    ///
    /// # Panics
    /// If `i >= workers()`, or without
    /// [`remote_spawn(true)`](super::MultiThreadBuilder::remote_spawn).
    pub fn spawn_on<F, Fut>(&self, i: usize, f: F) -> RemoteJoinHandle<Fut::Output>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        assert!(
            self.shared.remote,
            "multi_thread: remote spawn is off; enable it with MultiThreadBuilder::remote_spawn(true)"
        );
        let (done, join) = oneshot();
        let id = join.slot.id;
        // A worker's runtime never drops a task parked on a wakeup it holds (a timer, an op,
        // a channel), so the worker cancels what is left when it shuts down.
        let slot: Weak<dyn Cancel + Send + Sync> = Arc::downgrade(&join.slot) as _;
        self.shared.workers[i].remote.add(slot);
        let job: Box<dyn FnOnce() + Send> =
            Box::new(move || match catch_unwind(AssertUnwindSafe(f)) {
                Ok(fut) => {
                    crate::spawn(async move {
                        let out = CatchUnwind { inner: fut }.await;
                        done.complete(out.map_err(|p| JoinError::panic(id, p)));
                    });
                }
                Err(panic) => done.complete(Err(JoinError::panic(id, panic))),
            });
        if self.is_current_worker(i) {
            job();
        } else {
            send(&self.shared.workers[i].ctl, Msg::Run(job));
        }
        join
    }

    /// [`spawn_on`](Self::spawn_on) the next worker, round robin.
    pub fn spawn<F, Fut>(&self, f: F) -> RemoteJoinHandle<Fut::Output>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        let i = self.shared.next.fetch_add(1, Ordering::Relaxed) % self.workers();
        self.spawn_on(i, f)
    }

    /// [`spawn_on`](Self::spawn_on) every worker. Handles in worker order.
    pub fn spawn_on_all<F, Fut>(&self, f: F) -> Vec<RemoteJoinHandle<Fut::Output>>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future + 'static,
        Fut::Output: Send + 'static,
    {
        let f = Arc::new(f);
        (0..self.workers())
            .map(|i| {
                let f = f.clone();
                self.spawn_on(i, move || f())
            })
            .collect()
    }

    /// Queue `msg` on worker `i`'s control channel (see [`send`]).
    pub(super) fn post(&self, i: usize, msg: Msg) {
        send(&self.shared.workers[i].ctl, msg);
    }

    pub(super) fn is_current_worker(&self, i: usize) -> bool {
        WORKER.with(|w| {
            matches!(&*w.borrow(), Some((h, index)) if *index == i && Arc::ptr_eq(&h.shared, &self.shared))
        })
    }
}

/// Queue `msg`, waiting for room if the channel is full. A gone worker drops it (a job inside
/// then reports `Canceled`).
fn send(ctl: &EventSender<Msg>, mut msg: Msg) {
    loop {
        match ctl.send(msg) {
            Ok(()) => return,
            Err(SendError::Full(m)) => {
                msg = m;
                thread::yield_now();
            }
            Err(SendError::Disconnected(_)) => return,
        }
    }
}

// ===== pending slots of a worker =====

trait Cancel {
    fn cancel(&self);
    fn is_done(&self) -> bool;
}

impl<T> Cancel for Slot<T> {
    fn cancel(&self) {
        self.set(Err(JoinError::cancelled(self.id)));
    }

    fn is_done(&self) -> bool {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).done
    }
}

/// Join slots of the remote tasks spawned on one worker.
#[derive(Default)]
pub(super) struct Pending(Mutex<PendingSlots>);

#[derive(Default)]
struct PendingSlots {
    slots: Vec<Weak<dyn Cancel + Send + Sync>>,
    /// Drop finished slots when the list reaches this length.
    prune_at: usize,
}

impl Pending {
    fn add(&self, slot: Weak<dyn Cancel + Send + Sync>) {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if p.slots.len() >= p.prune_at {
            p.slots
                .retain(|w| w.upgrade().is_some_and(|s| !s.is_done()));
            p.prune_at = (p.slots.len() * 2).max(64);
        }
        p.slots.push(slot);
    }

    /// The worker runs no more: every task still pending on it is canceled.
    pub(super) fn cancel_all(&self) {
        let slots = std::mem::take(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()).slots);
        for slot in slots {
            if let Some(s) = slot.upgrade() {
                s.cancel();
            }
        }
    }
}

// ===== join handle =====

/// Awaits a task spawned with [`Handle::spawn_on`] from any thread: `Ok(output)`,
/// a panic [`JoinError`] if the task (or the closure building it) panicked, or a cancelled one
/// if its runtime was dropped first. Dropping it detaches the task.
pub struct RemoteJoinHandle<T> {
    slot: Arc<Slot<T>>,
}

impl<T> fmt::Debug for RemoteJoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteJoinHandle")
            .field("finished", &self.is_finished())
            .finish()
    }
}

struct Slot<T> {
    /// The id its `JoinError`s carry (the remote job has no task of its own until it runs).
    id: Id,
    state: Mutex<SlotState<T>>,
}

struct SlotState<T> {
    result: Option<Result<T, JoinError>>,
    waker: Option<Waker>,
    done: bool,
}

/// Sends the result; dropping it unsent reports `Canceled`.
struct Done<T>(Option<Arc<Slot<T>>>);

fn oneshot<T>() -> (Done<T>, RemoteJoinHandle<T>) {
    let slot = Arc::new(Slot {
        id: Id::next(),
        state: Mutex::new(SlotState {
            result: None,
            waker: None,
            done: false,
        }),
    });
    (Done(Some(slot.clone())), RemoteJoinHandle { slot })
}

impl<T> Done<T> {
    fn complete(mut self, result: Result<T, JoinError>) {
        if let Some(slot) = self.0.take() {
            slot.set(result);
        }
    }
}

impl<T> Drop for Done<T> {
    fn drop(&mut self) {
        if let Some(slot) = self.0.take() {
            slot.set(Err(JoinError::cancelled(slot.id)));
        }
    }
}

impl<T> Slot<T> {
    /// The first result wins (a canceled slot ignores a later one).
    fn set(&self, result: Result<T, JoinError>) {
        let waker = {
            let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if s.done {
                return;
            }
            s.result = Some(result);
            s.done = true;
            s.waker.take()
        };
        if let Some(w) = waker {
            w.wake();
        }
    }
}

impl<T> RemoteJoinHandle<T> {
    /// Whether the task finished (or was canceled).
    pub fn is_finished(&self) -> bool {
        self.slot
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .done
    }
}

impl<T> Future for RemoteJoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut s = self.slot.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(result) = s.result.take() {
            return Poll::Ready(result);
        }
        assert!(!s.done, "RemoteJoinHandle polled after completion");
        match &s.waker {
            Some(w) if w.will_wake(cx.waker()) => {}
            _ => s.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }
}
