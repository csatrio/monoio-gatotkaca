//! `spawn_blocking` and `block_in_place` through the task API.
//!
//! Adapted from tokio 1.54.1 tests/task_blocking.rs (MIT).
//!
//! tokio's paused clock (`start_paused`, feature `test-util`) does not exist in monoio: the
//! `*_paused_runtime` tests run on the real clock (the blocking task wakes the parked runtime).
//!
// skipped: no_block_in_current_thread_scheduler — monoio's `block_in_place` runs `f` inline and never panics
// skipped: no_block_in_current_thread_block_on — same
// skipped: can_enter_current_thread_rt_from_within_block_in_place — `block_in_place` does not leave the runtime, and monoio forbids a runtime inside a runtime
// skipped: useful_panic_message_when_dropping_rt_in_rt — tokio-specific runtime-drop check
// skipped: can_shutdown_with_zero_timeout_in_runtime — no `Runtime::shutdown_timeout`
// skipped: can_shutdown_now_in_runtime — no `Runtime::shutdown_background`
// skipped: coop_disabled_in_block_in_place — tokio's coop budget semantics
// skipped: coop_disabled_in_block_in_place_in_block_on — tokio's coop budget semantics
//
// Adapted: blocking_when_paused keeps only its first half (the second relies on the paused
// clock: a 1 ms timeout around a 50 ms blocking task).
#![cfg(feature = "sync")]

use std::{
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc,
    },
    thread,
    time::Duration,
};

use monoio::{
    blocking::DefaultThreadPool,
    task,
    time::{self, TimeDriver},
    IoUringDriver, Runtime, RuntimeBuilder,
};

fn rt_with(threads: usize) -> Runtime<TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .attach_thread_pool(Box::new(DefaultThreadPool::new(threads)))
        .enable_timer()
        .build()
        .unwrap()
}

/// A bound on every wait that a bug would turn into a hang.
const LIMIT: Duration = Duration::from_secs(5);

/// `#[tokio::test]`: run `fut` on a fresh runtime with a blocking pool, bounded by [`LIMIT`].
fn run<F: std::future::Future<Output = ()>>(fut: F) {
    rt_with(4).block_on(async move { time::timeout(LIMIT, fut).await.expect("test timed out") });
}

// ===== ported from tokio =====

#[test]
fn basic_blocking() {
    run(async {
        // Run a few times
        for _ in 0..100 {
            let out = monoio::spawn(async {
                task::spawn_blocking(|| {
                    thread::sleep(Duration::from_millis(5));
                    "hello"
                })
                .await
                .unwrap()
            })
            .await
            .unwrap();

            assert_eq!(out, "hello");
        }
    });
}

#[test]
fn block_in_blocking() {
    run(async {
        // Run a few times
        for _ in 0..100 {
            let out = monoio::spawn(async {
                task::spawn_blocking(|| {
                    task::block_in_place(|| {
                        thread::sleep(Duration::from_millis(5));
                    });
                    "hello"
                })
                .await
                .unwrap()
            })
            .await
            .unwrap();

            assert_eq!(out, "hello");
        }
    });
}

#[test]
fn block_in_block() {
    run(async {
        // Run a few times
        for _ in 0..100 {
            let out = monoio::spawn(async {
                task::block_in_place(|| {
                    task::block_in_place(|| {
                        thread::sleep(Duration::from_millis(5));
                    });
                    "hello"
                })
            })
            .await
            .unwrap();

            assert_eq!(out, "hello");
        }
    });
}

#[test]
fn yes_block_in_threaded_block_on() {
    rt_with(1).block_on(async {
        task::block_in_place(|| {});
    });
}

#[test]
fn blocking_when_paused() {
    run(async {
        time::timeout(
            Duration::from_secs(3),
            task::spawn_blocking(|| thread::sleep(Duration::from_millis(1))),
        )
        .await
        .expect("timeout should not trigger")
        .expect("blocking task should finish");
    });
}

#[test]
fn blocking_task_wakes_paused_runtime() {
    let t0 = std::time::Instant::now();
    run(async {
        time::timeout(
            Duration::from_secs(3),
            task::spawn_blocking(|| thread::sleep(Duration::from_millis(1))),
        )
        .await
        .expect("timeout should not trigger")
        .expect("blocking task should finish");
    });
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "completing a spawn_blocking should wake the parked runtime"
    );
}

#[test]
fn unawaited_blocking_task_wakes_paused_runtime() {
    run(async {
        // The task finishes while the runtime sleeps, before its handle is awaited.
        let a = task::spawn_blocking(|| {
            thread::sleep(Duration::from_millis(1));
        });

        time::sleep(Duration::from_millis(50)).await;
        assert!(a.is_finished());
        a.await.expect("blocking task should finish");
    });
}

#[test]
fn panicking_blocking_task_wakes_paused_runtime() {
    run(async {
        let result = time::timeout(
            Duration::from_secs(3),
            task::spawn_blocking(|| {
                thread::sleep(Duration::from_millis(1));
                panic!("blocking task panicked");
            }),
        )
        .await
        .expect("timeout should not trigger");
        let err = result.expect_err("blocking task should have panicked");
        assert!(err.is_panic());
        assert_eq!(
            *err.into_panic().downcast_ref::<&'static str>().unwrap(),
            "blocking task panicked"
        );
    });
}

// ===== monoio-specific =====

/// A blocking task aborted while it waits in the pool's queue never runs: its handle resolves
/// to a cancelled `JoinError` once the pool reaches it.
#[test]
fn abort_queued_blocking_task() {
    let mut rt = rt_with(1);
    rt.block_on(async {
        time::timeout(LIMIT, async {
            let ran = Arc::new(AtomicBool::new(false));
            let busy = task::spawn_blocking(|| thread::sleep(Duration::from_millis(50)));
            let r = ran.clone();
            let queued = task::spawn_blocking(move || r.store(true, SeqCst));
            queued.abort();
            assert!(queued.await.unwrap_err().is_cancelled());
            busy.await.unwrap();
            assert!(!ran.load(SeqCst));
        })
        .await
        .expect("test timed out");
    });
}

/// `JoinSet::spawn_blocking` joins blocking tasks with async ones.
#[test]
fn join_set_spawn_blocking() {
    run(async {
        let mut set = task::JoinSet::new();
        for i in 0..8u32 {
            set.spawn_blocking(move || i);
        }
        set.spawn(async { 100 });
        let mut sum = 0;
        while let Some(res) = set.join_next().await {
            sum += res.unwrap();
        }
        assert_eq!(sum, (0..8).sum::<u32>() + 100);
    });
}
