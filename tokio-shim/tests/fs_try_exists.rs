//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_try_exists.rs` (MIT, Copyright (c) Tokio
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
#[cfg_attr(miri, ignore)] // No `chmod` in miri.
fn try_exists() {
    run(async {
        let dir = support::tempdir().unwrap();

        let existing_path = dir.path().join("foo.txt");
        fs::write(&existing_path, b"Hello File!").await.unwrap();
        let nonexisting_path = dir.path().join("bar.txt");

        assert!(fs::try_exists(existing_path).await.unwrap());
        assert!(!fs::try_exists(nonexisting_path).await.unwrap());
        // FreeBSD root user always has permission to stat.
        #[cfg(all(
            unix,
            not(any(target_os = "freebsd", all(tokio_unstable, feature = "io-uring")))
        ))]
        {
            use std::os::unix::prelude::PermissionsExt;
            let permission_denied_directory_path = dir.path().join("baz");
            fs::create_dir(&permission_denied_directory_path)
                .await
                .unwrap();
            let permission_denied_file_path = permission_denied_directory_path.join("baz.txt");
            fs::write(&permission_denied_file_path, b"Hello File!")
                .await
                .unwrap();
            let mut perms = tokio::fs::metadata(&permission_denied_directory_path)
                .await
                .unwrap()
                .permissions();

            perms.set_mode(0o244);
            fs::set_permissions(&permission_denied_directory_path, perms)
                .await
                .unwrap();
            let permission_denied_result = fs::try_exists(permission_denied_file_path).await;
            assert_eq!(
                permission_denied_result.err().unwrap().kind(),
                std::io::ErrorKind::PermissionDenied
            );
        }
    });
}
