//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_copy.rs` (MIT, Copyright (c) Tokio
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
#[cfg_attr(miri, ignore)] // No `fchmod` in miri.
fn copy() {
    run(async {
        let dir = support::tempdir().unwrap();

        let source_path = dir.path().join("foo.txt");
        let dest_path = dir.path().join("bar.txt");

        fs::write(&source_path, b"Hello File!").await.unwrap();
        fs::copy(&source_path, &dest_path).await.unwrap();

        let from = fs::read(&source_path).await.unwrap();
        let to = fs::read(&dest_path).await.unwrap();

        assert_eq!(from, to);
    });
}

#[test]
#[cfg_attr(miri, ignore)] // No `fchmod` in miri.
fn copy_permissions() {
    run(async {
        let dir = support::tempdir().unwrap();
        let from_path = dir.path().join("foo.txt");
        let to_path = dir.path().join("bar.txt");

        let from = tokio::fs::File::create(&from_path).await.unwrap();
        let mut from_perms = from.metadata().await.unwrap().permissions();
        from_perms.set_readonly(true);
        from.set_permissions(from_perms.clone()).await.unwrap();

        tokio::fs::copy(from_path, &to_path).await.unwrap();

        let to_perms = tokio::fs::metadata(to_path).await.unwrap().permissions();

        assert_eq!(from_perms, to_perms);
    });
}
