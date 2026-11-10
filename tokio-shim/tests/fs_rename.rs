//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_rename.rs` (MIT, Copyright (c) Tokio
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
fn rename_file() {
    run(async {
        let temp_dir = support::tempdir().unwrap();

        let file_path = temp_dir.path().join("a.txt");

        fs::write(&file_path, b"Hello File!").await.unwrap();

        assert!(fs::try_exists(&file_path).await.unwrap());

        let new_file_path = temp_dir.path().join("b.txt");

        fs::rename(&file_path, &new_file_path).await.unwrap();

        assert!(fs::try_exists(new_file_path).await.unwrap());

        // original file should no longer exist
        match fs::try_exists(file_path).await {
            Ok(exists) => assert!(!exists),
            Err(_) => println!("ignored try_exists error after rename"),
        };
    });
}
