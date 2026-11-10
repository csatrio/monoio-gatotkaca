//! Host name resolution off the runtime thread, until the shim has `spawn_blocking` (SH-RT).
//!
//! tokio resolves `ToSocketAddrs` for `str`/`String`/`(&str, u16)` with `getaddrinfo` on its
//! blocking pool. Here [`spawn_blocking`] runs the closure on a short-lived `std::thread` and the
//! returned [`JoinHandle`] is a one-shot (a `Mutex` with the result and the waker of the task
//! awaiting it). IP literals never get here (`net/addr.rs` parses them first). Dropping the
//! handle detaches the thread; its result is then dropped when it finishes.

use std::fmt;
use std::future::Future;
use std::io;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

struct Slot<T> {
    result: Option<io::Result<T>>,
    waker: Option<Waker>,
}

/// The pending result of [`spawn_blocking`]: resolves to the closure's return value, or an error if
/// the thread could not be started or the closure panicked (tokio's `JoinError` converted to
/// `io::Error`, which is what `net/addr.rs` does with it).
pub(crate) struct JoinHandle<T> {
    slot: Arc<Mutex<Slot<T>>>,
}

/// Run `f` on a new `std::thread`.
// gk: SH-RT replaces with spawn_blocking
pub(crate) fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let slot = Arc::new(Mutex::new(Slot {
        result: None,
        waker: None,
    }));
    let theirs = slot.clone();
    let spawned = std::thread::Builder::new()
        .name("tokio-shim-resolve".into())
        .spawn(move || {
            let result = catch_unwind(AssertUnwindSafe(f))
                .map_err(|_| io::Error::other("address resolution panicked"));
            complete(&theirs, result);
        });
    if let Err(e) = spawned {
        complete(&slot, Err(e));
    }
    JoinHandle { slot }
}

fn complete<T>(slot: &Mutex<Slot<T>>, result: io::Result<T>) {
    let waker = {
        let mut slot = slot.lock().unwrap_or_else(PoisonError::into_inner);
        slot.result = Some(result);
        slot.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = io::Result<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<T>> {
        let mut slot = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        match slot.result.take() {
            Some(result) => Poll::Ready(result),
            None => {
                match &mut slot.waker {
                    Some(w) => w.clone_from(cx.waker()),
                    w @ None => *w = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
        }
    }
}

impl<T> fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JoinHandle").finish_non_exhaustive()
    }
}
