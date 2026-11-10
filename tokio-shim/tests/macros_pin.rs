//! Adapted from tokio 1.54.1 tests/macros_pin.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: none to the test bodies. The wasm-only `wasm_bindgen_test` imports are unchanged (cfg'd off on linux).
//! Skipped: none.
#![cfg(feature = "macros")]

#[cfg(all(target_family = "wasm", target_os = "unknown"))]
use wasm_bindgen_test::wasm_bindgen_test as maybe_tokio_test;

#[cfg(not(all(target_family = "wasm", target_os = "unknown")))]
use tokio::test as maybe_tokio_test;

async fn one() {}
async fn two() {}

#[maybe_tokio_test]
async fn multi_pin() {
    tokio::pin! {
        let f1 = one();
        let f2 = two();
    }

    (&mut f1).await;
    (&mut f2).await;
}
