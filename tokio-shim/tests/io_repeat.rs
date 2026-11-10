//! Adapted from tokio 1.54.1 tests/io_repeat.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: none to the cfg (`full` is a shim feature).
//! Skipped: wasm, wasi, emscripten and miri-only cfg branches (they compile out).
#![warn(rust_2018_idioms)]
#![cfg(any(
    all(feature = "full", not(miri)),
    all(
        target_os = "emscripten",
        feature = "rt",
        feature = "macros",
        feature = "io-util"
    )
))]

use tokio::io::AsyncReadExt;

#[tokio::test]
#[ignore = "gk: coop budget (E8)"]
async fn repeat_poll_read_is_cooperative() {
    tokio::select! {
        biased;
        _ = async {
            loop {
                let mut buf = [0u8; 4096];
                tokio::io::repeat(0b101).read_exact(&mut buf).await.unwrap();
            }
        } => {},
        _ = tokio::task::yield_now() => {}
    }
}
