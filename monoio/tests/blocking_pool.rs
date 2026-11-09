//! `spawn_blocking` on `DefaultThreadPool`: panics, sharing one pool between runtimes, growth,
//! keep-alive shrink, shutdown (mandatory tasks run, the others are canceled), a blocked task not
//! holding the ones behind it; every pool test runs on both queues (`ring`, `mpmc`).
#![cfg(feature = "sync")]

use std::{
    sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    },
    thread,
    time::{Duration, Instant},
};

use monoio::{
    blocking::{
        spawn_blocking_mandatory, BlockingPoolBuilder, BlockingQueue, BlockingStrategy,
        DefaultThreadPool,
    },
    spawn_blocking, IoUringDriver, RuntimeBuilder,
};

fn runtime(pool: &DefaultThreadPool) -> monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .attach_thread_pool(Box::new(pool.clone()))
        .enable_timer()
        .build()
        .unwrap()
}

/// Wait until `cond` holds (or fail after 5 s).
fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn panic_with_execute_local() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .with_blocking_strategy(BlockingStrategy::ExecuteLocal)
        .build()
        .unwrap();
    rt.block_on(async {
        let err = spawn_blocking(|| -> u32 { panic!("{}", String::from("local")) })
            .await
            .unwrap_err();
        let payload = err.try_into_panic().unwrap();
        assert_eq!(payload.downcast_ref::<String>().unwrap(), "local");
    });
}

/// Every pool test, for one queue (`QUEUE` in the calling module).
macro_rules! suite {
    () => {
        use super::*;

        fn builder() -> BlockingPoolBuilder {
            DefaultThreadPool::builder().queue(QUEUE)
        }

        fn fixed(n: usize) -> DefaultThreadPool {
            builder().core_threads(n).max_threads(n).build().unwrap()
        }

        #[test]
        fn panic_is_returned_not_hung() {
            let pool = fixed(2);
            let mut rt = runtime(&pool);
            rt.block_on(async {
                let r = monoio::time::timeout(
                    Duration::from_secs(5),
                    spawn_blocking(|| -> u32 { panic!("boom") }),
                )
                .await
                .expect("a panicking task must still complete");
                let err = r.unwrap_err();
                assert!(err.is_panic());
                assert!(format!("{err:?}").contains("Panic(") && format!("{err:?}").contains("\"boom\""), "{err:?}");
                // The worker survived.
                assert_eq!(spawn_blocking(|| 7).await.unwrap(), 7);
            });
            assert_eq!(pool.stats().threads, 2);
        }

        #[test]
        fn runtimes_share_one_pool() {
            const RUNTIMES: usize = 4;
            const JOBS: usize = 2_000;
            let pool = builder().core_threads(2).max_threads(8).build().unwrap();
            let ran = Arc::new(AtomicUsize::new(0));
            let threads: Vec<_> = (0..RUNTIMES)
                .map(|r| {
                    let (pool, ran) = (pool.clone(), ran.clone());
                    thread::spawn(move || {
                        let mut rt = runtime(&pool);
                        rt.block_on(async move {
                            // Many in flight at once (spills past the ring), awaited in order.
                            let joins: Vec<_> = (0..JOBS)
                                .map(|i| {
                                    let ran = ran.clone();
                                    spawn_blocking(move || {
                                        ran.fetch_add(1, SeqCst);
                                        r * JOBS + i
                                    })
                                })
                                .collect();
                            for (i, j) in joins.into_iter().enumerate() {
                                assert_eq!(j.await.unwrap(), r * JOBS + i);
                            }
                        });
                    })
                })
                .collect();
            for t in threads {
                t.join().unwrap();
            }
            assert_eq!(ran.load(SeqCst), RUNTIMES * JOBS);
            let stats = pool.stats();
            assert!(stats.threads <= 8, "{stats:?}");
            assert_eq!(stats.queued, 0);
        }

        #[test]
        fn grows_for_blocked_tasks_then_shrinks() {
            let pool = builder()
                .core_threads(1)
                .max_threads(16)
                .keep_alive(Some(Duration::from_millis(100)))
                .build()
                .unwrap();
            let mut rt = runtime(&pool);
            rt.block_on(async {
                let begin = Instant::now();
                let joins: Vec<_> = (0..8)
                    .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(300))))
                    .collect();
                for j in joins {
                    j.await.unwrap();
                }
                // One thread would need 2.4 s; the pool grew instead.
                let elapsed = begin.elapsed();
                assert!(elapsed < Duration::from_millis(1500), "took {elapsed:?}");
            });
            assert!(pool.stats().threads >= 8, "{:?}", pool.stats());
            // Idle threads beyond `core_threads` time out; one idle thread stays.
            wait_for("the pool to shrink", || pool.stats().threads == 1);
            let stats = pool.stats();
            assert_eq!((stats.idle_threads, stats.queued), (1, 0), "{stats:?}");
            // And it still runs work.
            rt.block_on(async { assert_eq!(spawn_blocking(|| 1).await.unwrap(), 1) });
        }

        #[test]
        fn fixed_pool_does_not_grow() {
            let pool = fixed(2);
            let mut rt = runtime(&pool);
            rt.block_on(async {
                let joins: Vec<_> = (0..6)
                    .map(|_| spawn_blocking(|| thread::sleep(Duration::from_millis(50))))
                    .collect();
                for j in joins {
                    j.await.unwrap();
                }
            });
            assert_eq!(pool.stats().threads, 2);
        }

        #[test]
        fn shutdown_runs_mandatory_and_cancels_the_rest() {
            let pool = fixed(1);
            let mut rt = runtime(&pool);
            let control = pool.clone();
            rt.block_on(async move {
                // Occupy the only thread, then queue one ordinary and one mandatory task behind it.
                let started = Arc::new(AtomicUsize::new(0));
                let started2 = started.clone();
                let busy = spawn_blocking(move || {
                    started2.store(1, SeqCst);
                    thread::sleep(Duration::from_millis(200));
                });
                while started.load(SeqCst) == 0 {
                    monoio::time::sleep(Duration::from_millis(1)).await;
                }
                let ordinary = spawn_blocking(|| 1);
                let mandatory = spawn_blocking_mandatory(|| 2);
                let stopper =
                    thread::spawn(move || control.shutdown_timeout(Duration::from_secs(5)));
                busy.await.unwrap();
                assert!(matches!(ordinary.await, Err(e) if e.is_cancelled()));
                assert_eq!(mandatory.await.unwrap(), 2);
                assert!(stopper.join().unwrap(), "workers exited in time");
                // After the shutdown, new tasks are canceled at once, mandatory or not.
                assert!(spawn_blocking(|| 3).await.unwrap_err().is_cancelled());
                assert!(spawn_blocking_mandatory(|| 4)
                    .await
                    .unwrap_err()
                    .is_cancelled());
            });
            assert_eq!(pool.stats().threads, 0);
        }

        #[test]
        fn last_handle_drop_shuts_down() {
            let pool = fixed(1);
            let ran = Arc::new(AtomicUsize::new(0));
            let (ran_m, ran_o) = (ran.clone(), ran.clone());
            let started = Arc::new(AtomicUsize::new(0));
            let started2 = started.clone();
            {
                let mut rt = runtime(&pool);
                drop(pool); // the runtime holds the last handle now
                rt.block_on(async move {
                    // Occupy the thread, queue a mandatory and an ordinary task, never await them.
                    drop(spawn_blocking(move || {
                        started2.store(1, SeqCst);
                        thread::sleep(Duration::from_millis(200));
                    }));
                    drop(spawn_blocking_mandatory(move || ran_m.fetch_add(1, SeqCst)));
                    drop(spawn_blocking(move || ran_o.fetch_add(100, SeqCst)));
                    while started.load(SeqCst) == 0 {
                        monoio::time::sleep(Duration::from_millis(1)).await;
                    }
                });
            } // runtime dropped: the last handle is gone, the pool shuts down
              // The mandatory task still runs, the ordinary one is canceled.
            wait_for("the mandatory task", || ran.load(SeqCst) != 0);
            thread::sleep(Duration::from_millis(50));
            assert_eq!(ran.load(SeqCst), 1);
        }

        #[test]
        fn shutdown_from_a_pool_thread_does_not_deadlock() {
            let pool = fixed(2);
            let mut rt = runtime(&pool);
            let inner = pool.clone();
            rt.block_on(async move {
                let waited = spawn_blocking(move || inner.shutdown_timeout(Duration::from_secs(5)))
                    .await
                    .unwrap();
                assert!(!waited, "a pool thread cannot wait for itself");
            });
            assert!(pool.shutdown_timeout(Duration::from_secs(5)));
        }

        /// A task that blocks at the head of a burst does not hold the quick tasks behind it.
        #[test]
        fn blocked_head_does_not_hold_the_rest() {
            let pool = fixed(2);
            let mut rt = runtime(&pool);
            rt.block_on(async {
                let begin = Instant::now();
                let slow = spawn_blocking(|| thread::sleep(Duration::from_millis(500)));
                let quick: Vec<_> = (0..20).map(|i| spawn_blocking(move || i)).collect();
                for (i, j) in quick.into_iter().enumerate() {
                    assert_eq!(j.await.unwrap(), i);
                }
                let elapsed = begin.elapsed();
                assert!(
                    elapsed < Duration::from_millis(250),
                    "quick tasks took {elapsed:?}"
                );
                slow.await.unwrap();
            });
        }
    };
}

mod ring {
    const QUEUE: super::BlockingQueue = super::BlockingQueue::Ring;
    suite!();
}

mod mpmc {
    const QUEUE: super::BlockingQueue = super::BlockingQueue::Mpmc;
    suite!();
}
