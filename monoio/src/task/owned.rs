//! The tasks a runtime owns: every unfinished task bound to it, so that dropping the runtime
//! can shut them all down on its own thread (tokio's `OwnedTasks`).
//!
//! Without this list a task parked on a waker held elsewhere (a channel of another runtime, a
//! `JoinHandle` on another thread) was unreachable when its runtime was dropped: its
//! `JoinHandle` never resolved, and its future (possibly `!Send`) was dropped by whichever
//! thread dropped the last reference.
//!
//! The list holds one reference of each task. A task leaves it when it completes (on the owner
//! thread, in `Harness::poll`) or when the runtime shuts it down; either way its future is
//! dropped on the owner thread first. The list is owner-thread only: no atomics, no locks.

use std::{
    cell::{Cell, UnsafeCell},
    marker::PhantomData,
};

use super::Task;

/// `Header::owned_idx` of a task that is in no list.
pub(crate) const NOT_OWNED: usize = usize::MAX;

pub(crate) struct OwnedTasks<S: 'static> {
    /// The bound tasks; each entry holds one reference. A task's `owned_idx` is its index here.
    list: UnsafeCell<Vec<Task<S>>>,
    /// The runtime shuts down: binding fails.
    closed: Cell<bool>,
    /// `!Send`, `!Sync`.
    _marker: PhantomData<*const ()>,
}

impl<S: 'static> Default for OwnedTasks<S> {
    fn default() -> Self {
        Self {
            list: UnsafeCell::new(Vec::new()),
            closed: Cell::new(false),
            _marker: PhantomData,
        }
    }
}

impl<S: 'static> OwnedTasks<S> {
    /// Add `task` (a task of this runtime that was never polled) to the list, which takes a
    /// reference of its own. Returns `false` if the list is closed (the runtime shuts down):
    /// the caller cancels the task instead of running it.
    pub(crate) fn bind(&self, task: &Task<S>) -> bool {
        if self.closed.get() {
            return false;
        }
        debug_assert_eq!(task.header().owned_idx.get(), NOT_OWNED);
        let entry = task.new_ref();
        // SAFETY: owner-thread only (`!Sync`); nothing called while the list is borrowed can
        // reach it again (a push drops nothing).
        let list = unsafe { &mut *self.list.get() };
        task.header().owned_idx.set(list.len());
        list.push(entry);
        true
    }

    /// Take `task` out of the list (it completed). Returns the list's reference, which the
    /// caller drops once it no longer touches the task through a pointer this reference keeps
    /// alive. `None` if the task is not in this list.
    pub(crate) fn remove(&self, task: &Task<S>) -> Option<Task<S>> {
        let idx = task.header().owned_idx.get();
        if idx == NOT_OWNED {
            return None;
        }
        // SAFETY: as in `bind`; `swap_remove` drops nothing.
        let list = unsafe { &mut *self.list.get() };
        // A task's index names a slot of its owner's list; `CURRENT` is the owner whenever one
        // of its tasks completes. Checked anyway: a wrong list must not lose another task.
        // (Unreachable: owner ids are per runtime and every bind uses the owner's context. A
        // mismatch keeps the reference, the task is not freed: no panic inside `poll`.)
        match list.get(idx) {
            Some(t) if t.ptr_eq(task) => {}
            _ => return None,
        }
        let entry = list.swap_remove(idx);
        if let Some(moved) = list.get(idx) {
            moved.header().owned_idx.set(idx);
        }
        entry.header().owned_idx.set(NOT_OWNED);
        Some(entry)
    }

    /// Close the list: later binds fail.
    pub(crate) fn close(&self) {
        self.closed.set(true);
    }

    /// Whether the list is closed (the runtime shuts its tasks down).
    #[cfg(feature = "ktls")]
    pub(crate) fn is_closed(&self) -> bool {
        self.closed.get()
    }

    /// Take a task out of the list, with the list's reference.
    pub(crate) fn pop(&self) -> Option<Task<S>> {
        // SAFETY: as in `bind`; `pop` drops nothing.
        let task = unsafe { &mut *self.list.get() }.pop()?;
        task.header().owned_idx.set(NOT_OWNED);
        Some(task)
    }

    /// Number of bound tasks.
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        // SAFETY: as in `bind`.
        unsafe { (*self.list.get()).len() }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::{
        cell::RefCell,
        future::Future,
        pin::Pin,
        rc::Rc,
        task::{Context, Poll},
    };

    use super::*;
    use crate::task::{new_task, JoinHandle, Schedule};

    /// Queues nothing: the tests never poll through a waker.
    struct NoQueue;
    impl Schedule for NoQueue {
        fn schedule(&self, task: Task<Self>) {
            drop(task);
        }
    }

    /// Records its drop.
    struct Probe(Rc<RefCell<Vec<usize>>>, usize);
    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.borrow_mut().push(self.1);
        }
    }

    fn task(log: &Rc<RefCell<Vec<usize>>>, i: usize) -> (Task<NoQueue>, JoinHandle<usize>) {
        let probe = Probe(log.clone(), i);
        new_task(
            16,
            async move {
                let probe = probe;
                probe.1
            },
            NoQueue,
        )
    }

    fn poll_join(h: &mut JoinHandle<usize>) -> Poll<Result<usize, crate::task::JoinError>> {
        Pin::new(h).poll(&mut Context::from_waker(std::task::Waker::noop()))
    }

    /// Indices stay consistent through swap-removal; the list's references are released.
    #[test]
    fn bind_remove_close() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let owned = OwnedTasks::default();
        let tasks: Vec<_> = (0..3).map(|i| task(&log, i)).collect();
        for (t, _) in &tasks {
            assert!(owned.bind(t));
        }
        assert_eq!(owned.len(), 3);
        // Remove the first: the last moves into its slot.
        drop(owned.remove(&tasks[0].0).unwrap());
        assert_eq!(tasks[0].0.header().owned_idx.get(), NOT_OWNED);
        assert_eq!(tasks[2].0.header().owned_idx.get(), 0);
        assert!(owned.remove(&tasks[0].0).is_none());
        drop(owned.remove(&tasks[2].0).unwrap());
        assert_eq!(tasks[1].0.header().owned_idx.get(), 0);
        owned.close();
        assert!(!owned.bind(&tasks[0].0), "closed");
        let rest = owned.pop().unwrap();
        assert!(owned.pop().is_none());
        assert_eq!(rest.header().owned_idx.get(), NOT_OWNED);
        drop(rest);
        drop(tasks);
        // Every future dropped exactly once (with its last reference: nothing ran here).
        let mut dropped = log.borrow().clone();
        dropped.sort_unstable();
        assert_eq!(dropped, [0, 1, 2]);
    }

    /// `shutdown` drops the future, resolves the JoinHandle cancelled; the queued notification
    /// then runs nothing; a completed task is left alone.
    #[test]
    fn shutdown_cancels() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let owned = OwnedTasks::default();
        let (queued, mut h1) = task(&log, 1);
        let (done, mut h2) = task(&log, 2);
        assert!(owned.bind(&queued));
        assert!(owned.bind(&done));
        // `done` leaves the list as it would on completion (`NoQueue::release` is the default
        // `None`, so the test does it), then runs to completion.
        drop(owned.remove(&done).unwrap());
        done.run();
        assert_eq!(poll_join(&mut h2).map(|r| r.unwrap()), Poll::Ready(2));
        owned.close();
        while let Some(t) = owned.pop() {
            t.shutdown();
        }
        assert_eq!(*log.borrow(), [2, 1], "future dropped by the shutdown");
        match poll_join(&mut h1) {
            Poll::Ready(Err(e)) => assert!(e.is_cancelled()),
            _ => panic!("not cancelled"),
        }
        // The notification queued since the spawn: a poll of it runs nothing.
        queued.run();
        drop(h1);
        drop(h2);
    }

    /// Releases from a thread-local list, as `LocalScheduler` releases from its runtime's.
    struct Releasing;
    thread_local! {
        static LIST: OwnedTasks<Releasing> = OwnedTasks::default();
    }
    impl Schedule for Releasing {
        fn schedule(&self, task: Task<Self>) {
            drop(task);
        }
        fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
            LIST.with(|l| l.remove(task))
        }
    }

    /// Normal completion of a bound task: `Harness::poll` releases the list's reference (through
    /// `get_new_task_ref`) while the run's notification keeps the task alive; the JoinHandle
    /// gets the output; everything is freed once.
    #[test]
    fn completion_releases() {
        let log = Rc::new(RefCell::new(Vec::new()));
        let probe = Probe(log.clone(), 5);
        let (t, mut h) = new_task(
            16,
            async move {
                let probe = probe;
                probe.1
            },
            Releasing,
        );
        LIST.with(|l| assert!(l.bind(&t)));
        t.run();
        LIST.with(|l| assert_eq!(l.len(), 0));
        assert_eq!(*log.borrow(), [5]);
        match Pin::new(&mut h).poll(&mut Context::from_waker(std::task::Waker::noop())) {
            Poll::Ready(Ok(5)) => {}
            _ => panic!("no output"),
        }
        drop(h);
    }
}
