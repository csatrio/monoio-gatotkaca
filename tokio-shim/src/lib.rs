#![allow(
    clippy::cognitive_complexity,
    clippy::large_enum_variant,
    clippy::module_inception,
    clippy::needless_doctest_main,
    // vendored tokio code (a test in `future::maybe_done`) predates this lint
    clippy::manual_noop_waker
)]
#![warn(
    missing_debug_implementations,
    missing_docs,
    rust_2018_idioms,
    unreachable_pub
)]
#![deny(unused_must_use, unsafe_op_in_unsafe_fn)]
// loom is an internal implementation detail.
#![cfg_attr(docsrs, feature(doc_cfg))]
#![cfg_attr(docsrs, allow(unused_attributes))]
#![cfg_attr(loom, allow(dead_code, unreachable_pub))]
// gk: the vendored internals (`Interest`/`Ready` helpers, `try_join3`, parker timeouts, …) are used by
// modules that arrive with SH-NET / SH-RT / SH-FS. Drop these allows when the last of them lands.
#![allow(dead_code, unused_imports)]

//! `tokio`-compatible API over the monoio-gatotkaca io_uring runtime.
//!
//! This package is named `tokio` on purpose: it replaces crates.io tokio in a dependency tree through
//! `[patch.crates-io]`, so hyper, h2, tokio-util, tokio-rustls, tokio-tungstenite, quinn and salvo keep
//! their `tokio::…` code. Its version is `1.54.1+gk.N`: the API of tokio 1.54.1, shim revision `N`.
//! It is private (`publish = false`) and must never be published.
//!
//! # Where the code comes from
//!
//! * **Vendored from tokio 1.54.1 (MIT)**: `io` (traits and utilities), `sync`, `net` (over the
//!   engine's readiness, see the `net` module docs), the declarative macros (`select!`, `join!`,
//!   `try_join!`, `pin!`) and their internal support code (`loom` std mode, `util`, `future`). The
//!   original copyright headers are kept; local edits are marked `// gk:`. The list of files,
//!   upstream paths and local edits is `vendor-tokio.toml`. See `LICENSE-MIT-TOKIO`.
//! * **Backed by the engine** (`adaptif-gatotkaca-monoio`): the `net` readiness (`io::PollEvented`),
//!   `time`, `task`, `runtime`, `fs`, `signal`. Each is filled in by its own task (SH-RT, SH-FS); until
//!   then the module exists (so Cargo features resolve and dependents see the right paths) but holds
//!   only what the vendored code needs internally.
//! * **Shim-only extensions** live in [`gk`] (feature `gk`).
//!
//! # Feature flags
//!
//! Every feature any crate in the tree requests exists (Cargo fails resolution otherwise), even when it
//! has no content: `full`, `fs`, `io-util`, `io-std`, `macros`, `net`, `process`, `rt`,
//! `rt-multi-thread`, `signal`, `sync`, `time`, `test-util`, `parking_lot`, `tracing`, `stats`,
//! `taskdump`. Shim-only: `gk`, `gk-udp-zc`, `gk-ktls`.

// Includes re-exports used by macros.
//
// This module is not intended to be part of the public API. In general, any
// `doc(hidden)` code is not part of the public and stable API.
#[macro_use]
#[doc(hidden)]
pub mod macros;

cfg_fs! {
    pub mod fs;
}

mod future;

pub mod io;
cfg_net! {
    pub mod net;
}

mod loom;

cfg_process! {
    pub mod process;
}

cfg_rt! {
    pub mod runtime;
}
cfg_not_rt! {
    pub(crate) mod runtime;
}

cfg_signal! {
    pub mod signal;
}

cfg_sync! {
    pub mod sync;
}
cfg_not_sync! {
    mod sync;
}

// gk: `task` holds the coop budget hooks the vendored `sync` needs; the rest is SH-RT.
pub mod task;
cfg_rt! {
    pub use task::spawn;
}
cfg_time! {
    pub mod time;
}

#[cfg(feature = "gk")]
pub mod gk;

mod trace {
    #[inline(always)]
    #[allow(dead_code)]
    pub(crate) fn trace_leaf(_: &mut std::task::Context<'_>) -> std::task::Poll<()> {
        std::task::Poll::Ready(())
    }

    #[cfg_attr(not(feature = "sync"), allow(dead_code))]
    pub(crate) async fn async_trace_leaf() {
        std::future::poll_fn(trace_leaf).await
    }
}

mod util;

#[cfg(test)]
mod tokio_test;

/// Most of the stream utilities live in the `tokio-stream` crate, exactly as in tokio.
pub mod stream {}

#[allow(unused)]
pub(crate) use std::os;

cfg_macros! {
    /// Implementation detail of the `select!` macro. This macro is **not**
    /// intended to be used as part of the public API and is permitted to
    /// change.
    #[doc(hidden)]
    pub use tokio_macros::select_priv_declare_output_enum;

    /// Implementation detail of the `select!` macro. This macro is **not**
    /// intended to be used as part of the public API and is permitted to
    /// change.
    #[doc(hidden)]
    pub use tokio_macros::select_priv_clean_pattern;

    cfg_rt! {
        #[cfg(feature = "rt-multi-thread")]
        #[doc(inline)]
        pub use tokio_macros::main;

        #[cfg(feature = "rt-multi-thread")]
        #[doc(inline)]
        pub use tokio_macros::test;

        cfg_not_rt_multi_thread! {
            #[doc(inline)]
            pub use tokio_macros::main_rt as main;

            #[doc(inline)]
            pub use tokio_macros::test_rt as test;
        }
    }

    // Always fail if rt is not enabled.
    cfg_not_rt! {
        #[doc(inline)]
        pub use tokio_macros::main_fail as main;

        #[doc(inline)]
        pub use tokio_macros::test_fail as test;
    }
}

#[cfg(feature = "io-util")]
#[cfg(test)]
fn is_unpin<T: Unpin>() {}
