//! Adapted from tokio 1.54.1 tests/task_yield_now.rs (MIT, Copyright (c) Tokio Contributors).
//!
//! Changes: the upstream `cfg` also requires `tokio_unstable` (neither test uses it), dropped here;
//! `tokio_test::task::spawn` comes from `tests/support`.
//! Skipped: none.
#![cfg(all(feature = "rt-multi-thread", feature = "macros"))]

mod support;

use support::task::spawn;
use tokio::task;

// `yield_now` is tested within the runtime in `rt_common`.
#[test]
fn yield_now_outside_of_runtime() {
    let mut task = spawn(async {
        task::yield_now().await;
    });

    assert!(task.poll().is_pending());
    assert!(task.is_woken());
    assert!(task.poll().is_ready());
}

#[cfg(not(target_family = "wasm"))]
#[tokio::test(flavor = "multi_thread")]
async fn yield_now_external_executor_and_block_in_place() {
    let j = tokio::spawn(async {
        task::block_in_place(|| futures::executor::block_on(task::yield_now()));
    });
    j.await.unwrap();
}
