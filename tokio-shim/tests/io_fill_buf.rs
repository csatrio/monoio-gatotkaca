//! Adapted from tokio 1.54.1 tests/io_fill_buf.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: none to the cfg (`full` is a shim feature); `tempfile::NamedTempFile` is replaced by `support::tempfile`.
//! Skipped: wasm, wasi, emscripten and miri-only cfg branches (they compile out).
#![warn(rust_2018_idioms)]
#![cfg(any(
    all(feature = "full", not(target_os = "wasi")),
    all(
        target_os = "emscripten",
        feature = "rt",
        feature = "macros",
        feature = "io-util",
        feature = "fs"
    )
))]

// gk: `tempfile` is not a dev-dependency of the shim; the shared helper stands in for it.
mod support;
struct NamedTempFile;
impl NamedTempFile {
    #[allow(clippy::new_ret_no_self)] // gk: stand-in for tempfile::NamedTempFile::new
    fn new() -> std::io::Result<support::TempFile> {
        Ok(support::tempfile())
    }
}
use tokio::fs::File;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio_test::assert_ok;

#[tokio::test]
async fn fill_buf_file() {
    let file = NamedTempFile::new().unwrap();

    assert_ok!(std::fs::write(file.path(), b"hello"));

    let file = assert_ok!(File::open(file.path()).await);
    let mut file = BufReader::new(file);

    let mut contents = Vec::new();

    loop {
        let consumed = {
            let buffer = assert_ok!(file.fill_buf().await);
            if buffer.is_empty() {
                break;
            }
            contents.extend_from_slice(buffer);
            buffer.len()
        };

        file.consume(consumed);
    }

    assert_eq!(contents, b"hello");
}
