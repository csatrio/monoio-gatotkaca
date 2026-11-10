// gk: tokio's `util` also holds the scheduler/IO-driver internals (`atomic_cell`,
// `sharded_list`, `sync_wrapper`, `rc_cell`, `try_lock`, `bit`, `ptr_expose`,
// `rand::rt`, the `RngSeedGenerator`). The engine replaces all of those, so they are not vendored;
// `vendor-tokio.toml` lists them as skipped. `blocking_check` is vendored for `net` (SH-NET).
// gk: `typeid` and `as_ref` are vendored for `fs::write` (owned `Vec`/`String`/`Bytes` move, no copy).

#[cfg(feature = "net")]
mod blocking_check;
#[cfg(feature = "net")]
#[allow(unused_imports)]
pub(crate) use blocking_check::check_socket_for_blocking;

#[cfg(feature = "fs")]
pub(crate) mod as_ref;
#[cfg(feature = "fs")]
mod typeid;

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

// gk: SH-RT vendors `idle_notified_set` (JoinSet) and `wake` (its waker refs).
cfg_rt! {
    mod idle_notified_set;
    pub(crate) use idle_notified_set::IdleNotifiedSet;

    mod wake;
    pub(crate) use wake::WakerRef;
    pub(crate) use wake::{waker_ref, Wake};
}
