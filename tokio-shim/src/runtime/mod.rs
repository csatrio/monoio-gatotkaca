//! `Builder`, `Runtime` and `Handle` over the engine's per-core launcher. Filled in by SH-RT.
//!
//! Until then only the internals the vendored `sync`/`macros` code needs are here: the thread parker
//! (`blocking_recv`, …) and the per-thread random source (`select!`, `watch`).

#[cfg(any(feature = "macros", feature = "sync", feature = "rt"))]
pub(crate) mod context;
pub(crate) mod park;
