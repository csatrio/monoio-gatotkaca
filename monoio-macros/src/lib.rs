#![allow(clippy::needless_doctest_main)]
//! Macros for use with Monoio

// This `extern` is required for older `rustc` versions but newer `rustc`
// versions warn about the unused `extern crate`.
// Copyright (c) 2021 Tokio Contributors, licensed under the MIT license.
#[allow(unused_extern_crates)]
extern crate proc_macro;

mod entry;
mod select;

use proc_macro::TokenStream;
/// Runs an `async fn` on a monoio runtime (io_uring driver).
///
/// The function becomes a plain `fn` that builds a runtime and drives the body to
/// completion. It works on any function, not only `main`. Attributes:
///
/// - `entries = n`: io_uring ring size (`RuntimeBuilder::with_entries`).
/// - `timer_enabled = true` (aliases `enable_timer`, `timer`): `RuntimeBuilder::enable_timer`.
/// - `worker_threads = n` (aliases `workers`, `threads`; default 1): with `n > 1`, or `0`
///   for `std::thread::available_parallelism`, the body runs on every worker of a
///   `RuntimeBuilder::multi_thread()` runtime: one io_uring ring per thread, worker 0 is the
///   calling thread, workers `1..n` are threads named `monoio-worker-{i}`
///   (`monoio::multi_thread::worker_index()` tells them apart). The call returns once the body
///   returned on all of them. A panic on any worker stops the others and is re-raised on the
///   calling thread (worker 0's first). With the `sync` feature all workers share one blocking
///   pool, so `spawn_blocking` runs on its `monoio-blocking-*` threads. The function must
///   return `()` in this mode.
///
/// ```ignore
/// #[monoio::main(worker_threads = 4, timer_enabled = true)]
/// async fn main() {
///     // runs four times, once per ring
/// }
/// ```
#[proc_macro_attribute]
pub fn main(args: TokenStream, item: TokenStream) -> TokenStream {
    entry::main(args, item)
}

/// Like [`macro@main`], marked `#[test]`; takes the same attributes (`worker_threads` runs
/// the test body on every worker of a multi-threaded runtime).
#[proc_macro_attribute]
pub fn test(args: TokenStream, item: TokenStream) -> TokenStream {
    entry::test(args, item)
}

#[proc_macro_attribute]
pub fn test_all(args: TokenStream, item: TokenStream) -> TokenStream {
    entry::test_all(args, item)
}

/// Implementation detail of the `select!` macro. This macro is **not** intended
/// to be used as part of the public API and is permitted to change.
#[proc_macro]
#[doc(hidden)]
pub fn select_priv_declare_output_enum(input: TokenStream) -> TokenStream {
    select::declare_output_enum(input)
}
