//! Tasks: `spawn` over the engine's per-core launcher, and the cooperative scheduling hooks the
//! vendored `sync` code calls. gk: `JoinHandle`, `JoinSet`, `LocalSet`, … arrive with SH-RT.

pub mod coop;

cfg_rt! {
    /// Spawns a `Send` task on the current runtime: placed on the least-loaded worker of a
    /// multi-thread runtime (it never migrates afterwards), on the `block_on` thread of a
    /// current-thread one.
    ///
    /// # Panics
    /// Outside a runtime.
    pub use monoio::task::compat::spawn;
}
