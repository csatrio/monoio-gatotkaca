// gk: tokio's `util` also holds the scheduler/IO-driver internals (`atomic_cell`, `idle_notified_set`,
// `sharded_list`, `wake`, `sync_wrapper`, `rc_cell`, `try_lock`, `bit`, `ptr_expose`, `typeid`, `as_ref`,
// `blocking_check`, `rand::rt`, the `RngSeedGenerator`). The engine replaces all of those, so they are
// not vendored; `vendor-tokio.toml` lists them as skipped.

pub(crate) mod metric_atomics;

mod wake_list;
pub(crate) use wake_list::WakeList;

pub(crate) mod linked_list;

pub(crate) mod rand;

pub(crate) mod trace;

pub(crate) mod error;

#[cfg(feature = "io-util")]
pub(crate) mod memchr;

pub(crate) mod markers;

pub(crate) mod cacheline;
