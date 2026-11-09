#![cfg(feature = "sync")]
//! Wakes from other threads go through each runtime's remote-waker queue: one sender per waking
//! thread, cached by that thread.

use std::{
    future::poll_fn,
    sync::{mpsc, Arc, Mutex},
    task::{Poll, Waker},
    thread,
};

use futures::{channel::mpsc as fmpsc, StreamExt};
use monoio::{IoUringDriver, RuntimeBuilder};

/// Many threads wake tasks of one runtime: every wake is delivered. A plain ring is woken by a
/// CQE posted into it (Linux 6.13+), a `defer_taskrun` ring through its eventfd.
#[test]
fn many_threads_wake_one_runtime() {
    many_threads_wake(false);
}

#[test]
fn many_threads_wake_one_defer_runtime() {
    many_threads_wake(true);
}

fn many_threads_wake(defer: bool) {
    const THREADS: usize = 8;
    const PER: usize = 5_000;
    let builder = RuntimeBuilder::<IoUringDriver>::new();
    let mut rt = if defer {
        builder.defer_taskrun().build().unwrap()
    } else {
        builder.build().unwrap()
    };
    let total = rt.block_on(async {
        let mut receivers = Vec::new();
        let mut senders = Vec::new();
        for _ in 0..THREADS {
            let (tx, rx) = fmpsc::unbounded::<usize>();
            senders.push(tx);
            receivers.push(monoio::spawn(async move {
                rx.fold(0, |a, v| async move { a + v }).await
            }));
        }
        let threads: Vec<_> = senders
            .into_iter()
            .map(|tx| {
                thread::spawn(move || {
                    for i in 0..PER {
                        tx.unbounded_send(i).unwrap();
                        if i % 64 == 0 {
                            thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        let mut total = 0;
        for r in receivers {
            total += r.await.unwrap();
        }
        for t in threads {
            t.join().unwrap();
        }
        total
    });
    assert_eq!(total, THREADS * PER * (PER - 1) / 2);
}

type Job = Box<dyn FnOnce() + Send>;

/// A thread that cached a runtime's queue wakes a task of it after the runtime is gone: the
/// waker is dropped, the cache entry evicted, and the thread still wakes tasks of a new runtime.
#[test]
fn wake_after_runtime_exit() {
    let (jobs, rx) = mpsc::channel::<Job>();
    let waker_thread = thread::spawn(move || {
        while let Ok(job) = rx.recv() {
            job();
        }
    });
    let run = |job: Job| {
        let (done, wait) = mpsc::channel();
        jobs.send(Box::new(move || {
            job();
            done.send(()).unwrap();
        }))
        .unwrap();
        wait.recv().unwrap();
    };

    let parked: Arc<Mutex<Option<Waker>>> = Default::default();
    for round in 0..2 {
        let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
        rt.block_on(async {
            // A task that never finishes, its waker handed to the other thread.
            let p = parked.clone();
            monoio::spawn(poll_fn(move |cx| {
                *p.lock().unwrap() = Some(cx.waker().clone());
                Poll::<()>::Pending
            }));
            monoio::task::yield_now().await;
            // A wake from the other thread is delivered (and caches this runtime there).
            let (tx, rx) = futures::channel::oneshot::channel();
            run(Box::new(move || tx.send(round).unwrap()));
            assert_eq!(rx.await.unwrap(), round);
        });
        drop(rt);
        // The runtime is gone; its receiver with it.
        let w = parked.lock().unwrap().take().unwrap();
        run(Box::new(move || w.wake()));
    }
    drop(jobs);
    waker_thread.join().unwrap();
}
