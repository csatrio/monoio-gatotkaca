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
        match list.get(idx) {
            Some(t) if t.ptr_eq(task) => {}
            _ => {
                debug_assert!(false, "task completed outside its owner runtime");
                return None;
            }
        }
        let entry = list.swap_remove(idx);
        if let Some(moved) = list.get(idx) {
            moved.header().owned_idx.set(idx);
        }
        entry.header().owned_idx.set(NOT_OWNED);
        Some(entry)
    }

    /// Close the list (later binds fail) and take every task out of it, each with the list's
    /// reference.
    pub(crate) fn close_and_take(&self) -> Vec<Task<S>> {
        self.closed.set(true);
        // SAFETY: as in `bind`; the vector is moved out before any task is touched.
        let tasks = std::mem::take(unsafe { &mut *self.list.get() });
        for t in &tasks {
            t.header().owned_idx.set(NOT_OWNED);
        }
        tasks
    }

    /// Number of bound tasks.
    #[allow(dead_code)]
    pub(crate) fn len(&self) -> usize {
        // SAFETY: as in `bind`.
        unsafe { (*self.list.get()).len() }
    }
}
