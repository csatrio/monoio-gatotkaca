//! Regression: a `block_on` future that keeps waking itself must not starve the driver.
//!
//! Without `sync` the main future is not a task: `block_on` used to poll it in a loop for as
//! long as it woke itself, so the runtime never reached the driver (no due timer fired, no
//! completion was reaped, no spawned task ran) and such a future never finished. Now it is
//! polled at most once per round and the round ends on the cold path (`driver.submit()`).
//! With `sync` the main future is a task and the task loop's budget bounds it; these tests
//! then check that this stays so.
//!
//! Each runtime runs on its own thread, and the test fails (instead of hanging) when it does not
//! finish within [`BOUND`].
use std::{
    cell::Cell,
    future::Future,
    io::{Read, Write},
    pin::pin,
    rc::Rc,
    sync::mpsc,
    task::Poll,
    time::Duration,
};

use monoio::io::{AsyncReadRentExt, AsyncWriteRentExt};

/// A hang on the unfixed runtime; far above what the tests need.
const BOUND: Duration = Duration::from_secs(2);

/// The ring variants: plain, `defer_taskrun` (completions only run when the driver asks for
/// events), and `defer_taskrun` with `skip_empty_enter` (the cold path enters only when the
/// kernel flags task work).
const VARIANTS: [&str; 3] = ["plain", "defer", "defer+skip"];

fn runtime(variant: &str) -> monoio::Runtime<monoio::time::TimeDriver<monoio::IoUringDriver>> {
    let mut b = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new();
    match variant {
        "plain" => {}
        "defer" => b = b.defer_taskrun(),
        "defer+skip" => b = b.defer_taskrun().skip_empty_enter(),
        _ => unreachable!(),
    }
    b.enable_timer().build().expect("runtime")
}

/// Runs `f`'s future on a fresh runtime of `variant` on its own thread; panics if it does not
/// finish within [`BOUND`] (the hung thread is left behind; the test binary exits with the
/// failure).
fn run_bounded<F, Fut>(name: &str, variant: &'static str, f: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    let (tx, rx) = mpsc::channel();
    std::thread::Builder::new()
        .name(format!("{name}-{variant}"))
        .spawn(move || {
            runtime(variant).block_on(f());
            let _ = tx.send(());
        })
        .unwrap();
    match rx.recv_timeout(BOUND) {
        Ok(()) => {}
        Err(mpsc::RecvTimeoutError::Timeout) => {
            panic!("{name} ({variant}): block_on did not finish within {BOUND:?} (starved)")
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => panic!("{name} ({variant}): runtime panicked"),
    }
}

/// Polls `fut` and wakes itself every time it is Pending, so `block_on` always finds the main
/// future woken again.
async fn self_waking<T>(fut: impl Future<Output = T>) -> T {
    let mut fut = pin!(fut);
    std::future::poll_fn(|cx| match fut.as_mut().poll(cx) {
        Poll::Ready(t) => Poll::Ready(t),
        Poll::Pending => {
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await
}

/// (1) A due timer fires although the main future keeps waking itself.
#[test]
fn self_waking_main_future_sees_timer() {
    for v in VARIANTS {
        run_bounded("timer", v, || async {
            self_waking(monoio::time::sleep(Duration::from_millis(10))).await;
        });
    }
}

/// (2) A spawned task runs although the main future keeps waking itself.
#[test]
fn self_waking_main_future_lets_tasks_run() {
    for v in VARIANTS {
        run_bounded("task", v, || async {
            let flag = Rc::new(Cell::new(false));
            let f = flag.clone();
            monoio::spawn(async move { f.set(true) });
            self_waking(std::future::poll_fn(|_| {
                if flag.get() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }))
            .await;
        });
    }
}

/// (3) IO completions are reaped although the main future keeps waking itself: a TCP echo
/// over loopback against a plain thread.
#[test]
fn self_waking_main_future_sees_io() {
    for v in VARIANTS {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 5];
            s.read_exact(&mut buf).unwrap();
            s.write_all(&buf).unwrap();
        });
        run_bounded("io", v, move || async move {
            self_waking(async move {
                let mut s = monoio::net::TcpStream::connect(addr).await.unwrap();
                let (r, _) = s.write_all(b"hello".to_vec()).await;
                r.unwrap();
                let (r, buf) = s.read_exact(vec![0u8; 5]).await;
                r.unwrap();
                assert_eq!(&buf[..], b"hello");
            })
            .await;
        });
    }
}

/// (4) A spawned task that keeps waking itself does not keep a 10 ms sleep in the main future
/// from firing (with `sync` the main future is a task next to it in the ready queue).
#[test]
fn self_waking_task_does_not_starve_main_timer() {
    for v in VARIANTS {
        run_bounded("spinner", v, || async {
            let stop = Rc::new(Cell::new(false));
            let s = stop.clone();
            monoio::spawn(async move {
                std::future::poll_fn(|cx| {
                    if s.get() {
                        return Poll::Ready(());
                    }
                    cx.waker().wake_by_ref();
                    Poll::Pending
                })
                .await
            });
            monoio::time::sleep(Duration::from_millis(10)).await;
            stop.set(true);
        });
    }
}
