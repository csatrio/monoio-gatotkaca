//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_link.rs` (MIT, Copyright (c) Tokio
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

use std::io::Write;

#[test]
#[cfg_attr(miri, ignore)] // No `linkat` in miri.
#[cfg_attr(target_os = "emscripten", ignore = "MEMFS rejects link() with EMLINK")]
fn test_hard_link() {
    run(async {
        let dir = support::tempdir().unwrap();
        let src = dir.path().join("src.txt");
        let dst = dir.path().join("dst.txt");

        std::fs::File::create(&src)
            .unwrap()
            .write_all(b"hello")
            .unwrap();

        fs::hard_link(&src, &dst).await.unwrap();

        std::fs::File::create(&src)
            .unwrap()
            .write_all(b"new-data")
            .unwrap();

        let content = fs::read(&dst).await.unwrap();
        assert_eq!(content, b"new-data");

        // test that this is not a symlink:
        assert!(fs::read_link(&dst).await.is_err());
    });
}

#[cfg(unix)]
#[test]
fn test_symlink() {
    run(async {
        let dir = support::tempdir().unwrap();
        let src = dir.path().join("src.txt");
        let dst = dir.path().join("dst.txt");

        std::fs::File::create(&src)
            .unwrap()
            .write_all(b"hello")
            .unwrap();

        fs::symlink(&src, &dst).await.unwrap();

        std::fs::File::create(&src)
            .unwrap()
            .write_all(b"new-data")
            .unwrap();

        let content = fs::read(&dst).await.unwrap();
        assert_eq!(content, b"new-data");

        let read = fs::read_link(dst.clone()).await.unwrap();
        assert!(read == src);

        let symlink_meta = fs::symlink_metadata(dst.clone()).await.unwrap();
        assert!(symlink_meta.file_type().is_symlink());
    });
}

#[test]
#[cfg_attr(miri, ignore)] // No `linkat` in miri.
#[cfg_attr(target_os = "emscripten", ignore = "MEMFS rejects link() with EMLINK")]
fn test_hard_link_error_source_not_found() {
    run(async {
        let dir = support::tempdir().unwrap();
        let src = dir.path().join("nonexistent.txt");
        let dst = dir.path().join("dst.txt");

        let err = fs::hard_link(&src, &dst).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
    });
}

// On emscripten MEMFS reports EEXIST before its unconditional link() EMLINK.
#[test]
#[cfg_attr(miri, ignore)] // No `linkat` in miri.
fn test_hard_link_error_destination_already_exists() {
    run(async {
        let dir = support::tempdir().unwrap();
        let src = dir.path().join("src.txt");
        let dst = dir.path().join("dst.txt");

        // Create source file
        std::fs::write(&src, b"source content").unwrap();

        // Create destination file
        std::fs::write(&dst, b"destination content").unwrap();

        // Attempt to create hard link when destination already exists
        let err = fs::hard_link(&src, &dst).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AlreadyExists);
    });
}

#[test]
#[cfg_attr(miri, ignore)] // No `linkat` in miri.
#[cfg_attr(target_os = "emscripten", ignore = "MEMFS rejects link() with EMLINK")]
fn test_hard_link_error_source_is_directory() {
    run(async {
        let dir = support::tempdir().unwrap();
        let src_dir = dir.path().join("src_directory");
        let dst = dir.path().join("dst.txt");

        // Create source directory
        fs::create_dir(&src_dir).await.unwrap();

        // Attempt to create hard link from a directory
        // On most systems, hard linking directories is not allowed
        let err = fs::hard_link(&src_dir, &dst).await.unwrap_err();

        // Different platforms return different error kinds
        #[cfg(unix)]
        assert!(
            err.kind() == std::io::ErrorKind::PermissionDenied
                || err.kind() == std::io::ErrorKind::Other
        );

        #[cfg(windows)]
        assert_eq!(err.kind(), std::io::ErrorKind::PermissionDenied);
    });
}
