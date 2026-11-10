//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_dir.rs` (MIT, Copyright (c) Tokio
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

use std::sync::{Arc, Mutex};

#[test]
fn create_dir() {
    run(async {
        let base_dir = support::tempdir().unwrap();
        let new_dir = base_dir.path().join("foo");
        let new_dir_2 = new_dir.clone();

        assert_ok!(fs::create_dir(new_dir).await);

        assert!(new_dir_2.is_dir());
    });
}

#[test]
fn create_all() {
    run(async {
        let base_dir = support::tempdir().unwrap();
        let new_dir = base_dir.path().join("foo").join("bar");
        let new_dir_2 = new_dir.clone();

        assert_ok!(fs::create_dir_all(new_dir).await);
        assert!(new_dir_2.is_dir());
    });
}

#[test]
fn build_dir() {
    run(async {
        let base_dir = support::tempdir().unwrap();
        let new_dir = base_dir.path().join("foo").join("bar");
        let new_dir_2 = new_dir.clone();

        assert_ok!(fs::DirBuilder::new().recursive(true).create(new_dir).await);

        assert!(new_dir_2.is_dir());
        assert_err!(
            fs::DirBuilder::new()
                .recursive(false)
                .create(new_dir_2)
                .await
        );
    });
}

#[test]
#[cfg(unix)]
fn build_dir_mode_read_only() {
    run(async {
        let base_dir = support::tempdir().unwrap();
        let new_dir = base_dir.path().join("abc");

        assert_ok!(
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o444)
                .create(&new_dir)
                .await
        );

        assert!(fs::metadata(new_dir)
            .await
            .expect("metadata result")
            .permissions()
            .readonly());
    });
}

#[test]
fn remove() {
    run(async {
        let base_dir = support::tempdir().unwrap();
        let new_dir = base_dir.path().join("foo");
        let new_dir_2 = new_dir.clone();

        std::fs::create_dir(new_dir.clone()).unwrap();

        assert_ok!(fs::remove_dir(new_dir).await);
        assert!(!new_dir_2.exists());
    });
}

#[test]
fn read_inherent() {
    run(async {
        let base_dir = support::tempdir().unwrap();

        let p = base_dir.path();
        std::fs::create_dir(p.join("aa")).unwrap();
        std::fs::create_dir(p.join("bb")).unwrap();
        std::fs::create_dir(p.join("cc")).unwrap();

        let files = Arc::new(Mutex::new(Vec::new()));

        let f = files.clone();
        let p = p.to_path_buf();

        let mut entries = fs::read_dir(p).await.unwrap();

        while let Some(e) = assert_ok!(entries.next_entry().await) {
            let s = e.file_name().to_str().unwrap().to_string();
            f.lock().unwrap().push(s);
        }

        let mut files = files.lock().unwrap();
        files.sort(); // because the order is not guaranteed
        assert_eq!(
            *files,
            vec!["aa".to_string(), "bb".to_string(), "cc".to_string()]
        );
    });
}

#[test]
fn read_dir_entry_info() {
    run(async {
        let temp_dir = support::tempdir().unwrap();

        let file_path = temp_dir.path().join("a.txt");

        fs::write(&file_path, b"Hello File!").await.unwrap();

        let mut dir = fs::read_dir(temp_dir.path()).await.unwrap();

        let first_entry = dir.next_entry().await.unwrap().unwrap();

        assert_eq!(first_entry.path(), file_path);
        assert_eq!(first_entry.file_name(), "a.txt");
        assert!(first_entry.metadata().await.unwrap().is_file());
        assert!(first_entry.file_type().await.unwrap().is_file());
    });
}
