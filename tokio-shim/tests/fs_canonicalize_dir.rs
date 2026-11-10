//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_canonicalize_dir.rs` (MIT, Copyright (c) Tokio
//! Contributors), run on the shim.
//!
//! Adaptations (the shim has no tokio runtime yet, SH-RT; see `tests/support/mod.rs`):
//! - `#[tokio::test] async fn f()` -> `#[test] fn f() { run(async { .. }) }` on a monoio io_uring
//!   runtime, bounded by a timeout;
//! - `tempfile::{tempdir, NamedTempFile}` -> `support::{tempdir, tempfile}`;
//! - `tokio_test::{assert_ok, assert_err}` -> local copies in `support`;
//! - the `full`/emscripten/wasi/miri/windows cfgs are dropped (Linux only);
//!
//! Skipped: none.
#![warn(rust_2018_idioms)]
#![cfg(all(
    feature = "fs",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

#[macro_use]
mod support;

use support::run;

use tokio::fs;

#[test]
#[cfg(unix)]
fn canonicalize_root_dir_unix() {
    run(async {
        assert_eq!(fs::canonicalize("/.").await.unwrap().to_str().unwrap(), "/");
    });
}

#[test]
#[cfg(windows)]
fn canonicalize_root_dir_windows() {
    run(async {
        // 2-step let bindings due to Rust memory semantics
        let dir_path = fs::canonicalize("C:\\.\\").await.unwrap();

        let dir_name = dir_path.to_str().unwrap();

        assert!(dir_name.starts_with("\\\\"));
        assert!(dir_name.ends_with("C:\\"));
    });
}
