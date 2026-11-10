//! Asynchronous green-threads (tokio's `task` module) over the engine's per-core launcher.
//!
//! gk: the handles (`JoinHandle`, `AbortHandle`, `JoinError`, `Id`), `spawn`, `spawn_blocking`,
//! `yield_now` and `block_in_place` are the engine's (`monoio::task::compat`). `JoinSet` and
//! `task_local!` are tokio's code (vendored); [`LocalSet`] is a shim type over the engine's.
//! The cooperative scheduling hooks the vendored `sync`/`io` code calls live in [`coop`].
//!
//! Differences from tokio:
//! * tasks are placed on a worker when they are spawned and never migrate (no work stealing);
//! * [`block_in_place`] runs the closure right here (there is no other worker to hand the ring to);
//! * [`spawn_local`] is the engine's local spawn, and works on any thread that drives a runtime.

pub mod coop;

cfg_rt! {
    /// Spawns a `Send` task on the current runtime: placed on the least-loaded worker of a
    /// multi-thread runtime (it never migrates afterwards), on the `block_on` thread of a
    /// current-thread one.
    ///
    /// # Panics
    /// Outside a runtime.
    pub use monoio::task::compat::spawn;

    pub use monoio::task::compat::{
        block_in_place, id, spawn_blocking, spawn_local, try_id, yield_now, AbortHandle, Id,
        JoinError, JoinHandle,
    };

    #[doc(inline)]
    pub use coop::{consume_budget, unconstrained, Unconstrained};

    mod local_set;
    pub use local_set::LocalSet;

    mod task_local;
    pub use task_local::LocalKey;

    mod join_set;
    pub use join_set::JoinSet;

    /// Task-related futures.
    pub mod futures {
        pub use super::task_local::TaskLocalFuture;
    }
}
