//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_write.rs` (MIT, Copyright (c) Tokio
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
fn write() {
    run(async {
        let dir = support::tempdir().unwrap();
        let path = dir.path().join("test.txt");

        fs::write(&path, "Hello, World!").await.unwrap();

        let contents = fs::read_to_string(&path).await.unwrap();
        assert_eq!(contents, "Hello, World!");
    });
}
