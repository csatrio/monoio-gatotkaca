//! `tokio::fs` tests ported from tokio 1.54.1 `tests/fs_open_options.rs` (MIT, Copyright (c) Tokio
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

use std::io::Write;
use tokio::fs::OpenOptions;
use tokio::io::AsyncReadExt;

const HELLO: &[u8] = b"hello world...";

#[test]
fn open_with_open_options_and_read() {
    run(async {
        let mut tempfile = support::tempfile();
        tempfile.write_all(HELLO).unwrap();

        let mut file = OpenOptions::new().read(true).open(tempfile).await.unwrap();

        let mut buf = [0; 1024];
        let n = file.read(&mut buf).await.unwrap();

        assert_eq!(n, HELLO.len());
        assert_eq!(&buf[..n], HELLO);
    });
}

#[test]
fn open_options_write() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(format!("{:?}", OpenOptions::new().write(true)).contains("write: true"));
    });
}

#[test]
fn open_options_append() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(format!("{:?}", OpenOptions::new().append(true)).contains("append: true"));
    });
}

#[test]
fn open_options_truncate() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(format!("{:?}", OpenOptions::new().truncate(true)).contains("truncate: true"));
    });
}

#[test]
fn open_options_create() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(format!("{:?}", OpenOptions::new().create(true)).contains("create: true"));
    });
}

#[test]
fn open_options_create_new() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(format!("{:?}", OpenOptions::new().create_new(true)).contains("create_new: true"));
    });
}

#[test]
#[cfg(unix)]
fn open_options_mode() {
    run(async {
        let mode = format!("{:?}", OpenOptions::new().mode(0o644));
        // TESTING HACK: use Debug output to check the stored data
        assert!(
            mode.contains("mode: 420") || mode.contains("mode: 0o000644"),
            "mode is: {mode}"
        );
    });
}

#[test]
#[cfg(target_os = "linux")]
fn open_options_custom_flags_linux() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(
            format!("{:?}", OpenOptions::new().custom_flags(libc::O_TRUNC))
                .contains("custom_flags: 512")
        );
    });
}

#[test]
#[cfg(any(target_os = "freebsd", target_os = "macos"))]
fn open_options_custom_flags_bsd_family() {
    run(async {
        // TESTING HACK: use Debug output to check the stored data
        assert!(
            format!("{:?}", OpenOptions::new().custom_flags(libc::O_NOFOLLOW))
                .contains("custom_flags: 256,")
        );
    });
}
