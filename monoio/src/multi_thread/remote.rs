//! Remote spawn (opt in with `MultiThreadBuilder::remote_spawn`): a `Send` closure goes to a
//! worker's control channel; the worker runs it, and it spawns its `!Send` future there.

use std::{
    fmt,
    future::Future,
    panic::{catch_unwind, AssertUnwindSafe},
    pin::Pin,
    sync::{atomic::AtomicBool, atomic::Ordering, Arc, Mutex, Weak},
    task::{Context, Poll, Waker},
    thread,
};

use adaptif_gatotkaca_utils::{GkOneshotNode, GkOneshotReceiver, GkOneshotSender, GkPoolBox};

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
        let (done, join, pending) = oneshot();
        let id = pending.id;
        // A worker's runtime never drops a task parked on a wakeup it holds (a timer, an op,
        // a channel), so the worker cancels what is left when it shuts down.
        self.shared.workers[i].remote.add(pending);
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

/// One pending remote task: a flag set when the task's `Done` is dropped.
struct PendingEntry {
    /// `None` once every strong reference to the flag is gone (the `Done` was dropped,
    /// either by `complete` or by the spawned task being cancelled).
    done: Weak<AtomicBool>,
}

/// Join slots of the remote tasks spawned on one worker.
#[derive(Default)]
pub(super) struct Pending(Mutex<PendingSlots>);

#[derive(Default)]
struct PendingSlots {
    slots: Vec<PendingEntry>,
    /// Drop finished slots when the list reaches this length.
    prune_at: usize,
}

impl Pending {
    fn add(&self, slot: PendingSlot) {
        let mut p = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if p.slots.len() >= p.prune_at {
            p.slots.retain(|e| e.done.upgrade().is_none());
            p.prune_at = (p.slots.len() * 2).max(64);
        }
        p.slots.push(PendingEntry { done: slot.done });
    }

    /// The worker runs no more: just clear the tracking list. Tasks are cancelled by
    /// dropping their `Done<T>` during runtime shutdown: queued closures are dropped
    /// with the control channel; spawned tasks are dropped when the runtime drops.
    /// Both paths drop the `GkOneshotSender`, which closes the oneshot, and the
    /// `RemoteJoinHandle` gets `DISCONNECTED`.
    pub(super) fn cancel_all(&self) {
        let _ = std::mem::take(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()).slots);
    }
}

// ===== oneshot =====

/// The sender side, captured in the closure sent to the worker.
struct Done<T> {
    sender: Option<GkOneshotSender<Result<T, JoinError>, Waker>>,
    /// Kept alive until `Done` is dropped: when the last strong ref is gone (this one),
    /// `Pending` knows the task is done.
    _done: Arc<AtomicBool>,
}

impl<T> Done<T> {
    fn complete(mut self, result: Result<T, JoinError>) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(result);
        }
    }
}

/// Everything `Pending` needs to track one remote task.
struct PendingSlot {
    done: Weak<AtomicBool>,
    id: Id,
}

/// Creates a `GkOneshotNode` on the heap via `GkPoolBox`, splits it, and returns the
/// sender (for the worker closure), the receiver (for the `RemoteJoinHandle`), and the
/// pending tracker (for `Pending`). Lock-free completion path; the `Mutex` only serialises
/// `Pending` bookkeeping, never the join or the wake-up.
fn oneshot<T: Send + 'static>() -> (Done<T>, RemoteJoinHandle<T>, PendingSlot) {
    let id = Id::next();
    let done_flag = Arc::new(AtomicBool::new(false));

    let (sender, receiver) = GkOneshotNode::split(GkPoolBox::new(GkOneshotNode::<
        Result<T, JoinError>,
        Waker,
    >::new(())));

    let done = Done {
        sender: Some(sender),
        _done: done_flag.clone(),
    };
    let join = RemoteJoinHandle {
        receiver: Some(receiver),
        id,
    };
    let pending = PendingSlot {
        done: Arc::downgrade(&done_flag),
        id,
    };
    (done, join, pending)
}

// ===== join handle =====

/// Awaits a task spawned with [`Handle::spawn_on`] from any thread: `Ok(output)`,
/// a panic [`JoinError`] if the task (or the closure building it) panicked, or a cancelled one
/// if its runtime was dropped first. Dropping it detaches the task.
pub struct RemoteJoinHandle<T> {
    receiver: Option<GkOneshotReceiver<Result<T, JoinError>, Waker>>,
    id: Id,
}

impl<T> fmt::Debug for RemoteJoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteJoinHandle")
            .field("finished", &self.is_finished())
            .finish()
    }
}

impl<T> RemoteJoinHandle<T> {
    /// Whether the task finished (or was canceled).
    pub fn is_finished(&self) -> bool {
        self.receiver.is_none()
    }
}

impl<T> Future for RemoteJoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let receiver = match this.receiver.as_mut() {
            Some(rx) => Pin::new(rx),
            // Already resolved or cancelled.
            None => return Poll::Ready(Err(JoinError::cancelled(this.id))),
        };
        match receiver.poll(cx) {
            Poll::Ready(Ok(result)) => {
                this.receiver = None;
                Poll::Ready(result)
            }
            Poll::Ready(Err(_)) => {
                // DISCONNECTED: the sender was dropped without completing (cancelled).
                this.receiver = None;
                Poll::Ready(Err(JoinError::cancelled(this.id)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
