//! Task ids (tokio's `task::Id`, `task::id`, `task::try_id`).

use std::{
    cell::Cell,
    fmt,
    num::NonZeroU64,
    sync::atomic::{AtomicU64, Ordering::Relaxed},
};

/// An opaque id of a task, unique among all tasks of the process for its lifetime.
///
/// Ids are not given out in order across threads: each thread takes a block of ids from a
/// global counter and hands them out locally, so spawning costs no shared atomic.
#[derive(Clone, Copy, Debug, Hash, Eq, PartialEq, PartialOrd, Ord)]
pub struct Id(NonZeroU64);

/// Ids a thread takes from the global counter at once.
const BLOCK: u64 = 1 << 16;

static NEXT_BLOCK: AtomicU64 = AtomicU64::new(1);

thread_local! {
    /// `(next, end)` of this thread's block; `next == end` means empty.
    static LOCAL_IDS: Cell<(u64, u64)> = const { Cell::new((0, 0)) };
    /// The task being polled on this thread.
    static CURRENT: Cell<Option<Id>> = const { Cell::new(None) };
}

impl Id {
    pub(crate) fn next() -> Id {
        let raw = LOCAL_IDS
            .try_with(|ids| {
                let (mut next, mut end) = ids.get();
                if next == end {
                    next = NEXT_BLOCK.fetch_add(BLOCK, Relaxed);
                    end = next + BLOCK;
                }
                ids.set((next + 1, end));
                next
            })
            // Thread-local storage already destroyed (a task spawned from a TLS destructor).
            .unwrap_or_else(|_| NEXT_BLOCK.fetch_add(1, Relaxed));
        // The counter starts at 1 and a u64 does not wrap in practice.
        Id(NonZeroU64::new(raw).expect("task id overflow"))
    }
}

impl fmt::Display for Id {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The id of the task being polled.
///
/// # Panics
/// Outside a task (e.g. in the future given to `block_on` without the `sync` feature, where it
/// is not a task).
#[track_caller]
pub fn id() -> Id {
    try_id().expect("can't get a task id when not inside a task")
}

/// The id of the task being polled, or `None` outside a task.
pub fn try_id() -> Option<Id> {
    CURRENT.try_with(Cell::get).ok().flatten()
}

/// Sets the current task id for the duration of a poll (or a drop of the task's future).
pub(crate) struct IdGuard(Option<Id>);

impl IdGuard {
    #[inline]
    pub(crate) fn enter(id: Id) -> IdGuard {
        IdGuard(CURRENT.try_with(|c| c.replace(Some(id))).ok().flatten())
    }
}

impl Drop for IdGuard {
    #[inline]
    fn drop(&mut self) {
        let _ = CURRENT.try_with(|c| c.set(self.0));
    }
}
