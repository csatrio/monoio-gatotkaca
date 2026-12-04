//! Task impl
// Heavily borrowed from tokio.
// Copyright (c) 2021 Tokio Contributors, licensed under the MIT license.

mod utils;
pub(crate) mod waker_fn;

pub mod coop;
pub use self::coop::{consume_budget, unconstrained, yield_now, Unconstrained};

mod core;
use self::core::{Cell, Header};

mod harness;
use self::harness::Harness;
pub(crate) use self::harness::{drop_wakes_of, flush_dropped_wakes, tls_alive};

mod join;
#[allow(unreachable_pub)] // https://github.com/rust-lang/rust/issues/57411
pub use self::join::JoinHandle;

mod abort;
pub use self::abort::AbortHandle;

mod error;
pub use self::error::{JoinError, PanicPayload};

mod id;
pub(crate) use self::id::IdGuard;
pub use self::id::{id, try_id, Id};

mod join_set;
pub use self::join_set::JoinSet;

mod local;
#[cfg(feature = "sync")]
pub(crate) use self::local::in_block_in_place;
pub use self::local::{block_in_place, spawn_local, LocalSet};

#[cfg(feature = "sync")]
pub use crate::blocking::spawn_blocking;
pub use crate::runtime::spawn;

/// The task API under tokio's names, for the `tokio` shim (`tokio::task` re-exports it).
pub mod compat {
    /// Without `sync` nothing crosses threads: the local [`spawn`](crate::spawn).
    #[cfg(not(feature = "sync"))]
    pub use super::spawn;
    pub use super::{
        block_in_place, consume_budget, id, spawn_local, try_id, unconstrained, yield_now,
        AbortHandle, Id, JoinError, JoinHandle, JoinSet, LocalSet, Unconstrained,
    };
    /// tokio's `spawn`: a `Send` future, placed on the least-loaded worker of the current
    /// [`compat::Runtime`](crate::multi_thread::compat::Runtime); see
    /// [`multi_thread::compat::spawn`](crate::multi_thread::compat::spawn).
    #[cfg(feature = "sync")]
    pub use crate::multi_thread::compat::spawn;
    /// tokio's `spawn_blocking`: the current [`compat::Runtime`](crate::multi_thread::compat::Runtime)'s
    /// pool, also from a thread that only entered it (`Handle::enter`) or a blocking thread; on a
    /// plain monoio runtime the ring's pool. See
    /// [`multi_thread::compat::spawn_blocking`](crate::multi_thread::compat::spawn_blocking).
    #[cfg(feature = "sync")]
    pub use crate::multi_thread::compat::spawn_blocking;
}

mod owned;
pub(crate) use self::owned::OwnedTasks;

mod raw;
use self::raw::RawTask;

mod state;

#[cfg(all(test, loom))]
mod loom_tests;

mod waker;

use std::{future::Future, marker::PhantomData, ptr::NonNull};

/// An owned handle to the task, tracked by ref count, not sendable
#[repr(transparent)]
pub(crate) struct Task<S: 'static> {
    raw: RawTask,
    _p: PhantomData<S>,
}

impl<S: 'static> Task<S> {
    unsafe fn from_raw(ptr: NonNull<Header>) -> Task<S> {
        Task {
            raw: RawTask::from_raw(ptr),
            _p: PhantomData,
        }
    }

    fn header(&self) -> &Header {
        self.raw.header()
    }

    /// Another `Task` of the same task, holding a reference of its own.
    fn new_ref(&self) -> Task<S> {
        self.header().state.ref_inc();
        // SAFETY: the reference just taken is owned by the returned `Task`.
        unsafe { Task::from_raw(self.raw.header_ptr()) }
    }

    /// Whether both name the same task.
    fn ptr_eq(&self, other: &Task<S>) -> bool {
        self.raw.header_ptr() == other.raw.header_ptr()
    }

    /// Set the owner of a task that was never polled; see [`Header::set_owner_id`].
    pub(crate) fn set_owner_id(&self, id: usize) {
        self.header().set_owner_id(id);
    }

    /// An [`AbortHandle`] of this task (one more ref-count, owned by the handle).
    #[cfg(feature = "sync")]
    pub(crate) fn abort_handle(&self) -> AbortHandle {
        self.header().state.ref_inc();
        AbortHandle::new(self.raw)
    }

    /// See [`Header::bulk`].
    pub(crate) fn bulk(&self) -> &std::cell::Cell<u8> {
        &self.header().bulk
    }

    pub(crate) fn run(self) {
        self.raw.poll();
    }

    /// Prefetch the start of the task (header and the first part of the future), which a poll
    /// reads first. A hint only.
    #[inline]
    pub(crate) fn prefetch(&self) {
        let p = self.raw.header() as *const Header as *const u8;
        crate::utils::slab::prefetch_read(p);
        crate::utils::slab::prefetch_read(p.wrapping_add(64));
    }

    /// Cancel a task that was never polled: its `JoinHandle` resolves to a cancelled
    /// `JoinError`. Consumes the notification (the run) this `Task` stands for.
    pub(crate) fn cancel_unpolled(self) {
        // SAFETY: a `Task` is the task's notification, consumed here instead of a poll; the
        // callers (`BlockingTask`) only hold tasks that never ran.
        unsafe { self.raw.cancel_unpolled() };
    }

    /// Shut the task down: its runtime is being dropped, on the owner thread. Unless the task
    /// is complete, its future is dropped here and its `JoinHandle` resolves to a cancelled
    /// `JoinError`. Takes the reference of the owned-task list.
    pub(crate) fn shutdown(self) {
        // SAFETY: `self` holds a reference for the call; the caller is the owner thread, where
        // the runtime is not polling (it is being dropped), so no poll runs concurrently.
        unsafe { self.raw.shutdown() };
    }
}

impl<S: 'static> Drop for Task<S> {
    fn drop(&mut self) {
        // Decrement the ref count
        if self.header().state.ref_dec() {
            // Deallocate if this is the final ref count
            self.raw.dealloc();
        }
    }
}

pub(crate) trait Schedule: Sized + 'static {
    /// Schedule the task
    fn schedule(&self, task: Task<Self>);
    /// Schedule the task to run in the near future, yielding the thread to
    /// other tasks.
    fn yield_now(&self, task: Task<Self>) {
        self.schedule(task);
    }
    /// The task completed (on its owner thread): take it out of its runtime's owned-task list.
    /// Returns the list's reference, if it was in one.
    fn release(&self, _task: &Task<Self>) -> Option<Task<Self>> {
        None
    }
}

pub(crate) fn new_task<T, S>(
    owner_id: usize,
    task: T,
    scheduler: S,
) -> (Task<S>, JoinHandle<T::Output>)
where
    S: Schedule,
    T: Future + 'static,
    T::Output: 'static,
{
    unsafe { new_task_holding(owner_id, task, scheduler) }
}

pub(crate) unsafe fn new_task_holding<T, S>(
    owner_id: usize,
    task: T,
    scheduler: S,
) -> (Task<S>, JoinHandle<T::Output>)
where
    S: Schedule,
    T: Future,
{
    let raw = RawTask::new::<T, S>(owner_id, task, scheduler);
    let task = Task {
        raw,
        _p: PhantomData,
    };
    let join = JoinHandle::new(raw);

    (task, join)
}
