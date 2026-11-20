//! E23: [`TcpStream::write_bytes_zc`], a zero-copy send (`IORING_OP_SEND_ZC`) of an owned
//! [`Bytes`] whose future is `Send`.
//!
//! The ring op moves into a small task on the current runtime, which owns the buffer; the
//! caller's [`WriteBytesZc`] holds only a shared slot that the task fills with the send result.
//! So the future can be polled or dropped on any thread, like the owned fs mode
//! (`fs/file/owned.rs`).
//!
//! Buffer lifetime (the invariant this module exists for):
//! - the `Bytes` is moved into the op data before the SQE is pushed, and the op data is dropped
//!   only after the notification CQE (`IORING_CQE_F_NOTIF`): the task drops its `ZcPending`, and
//!   a dropped `ZcPending` (or a dropped op) leaves the data in the driver's op slot
//!   (`Lifecycle::IgnoredMore`) until that CQE, or until the driver's drain at runtime drop;
//! - so the kernel never reads freed memory, whatever the caller does with the future;
//! - the result is posted at the first CQE (the send result), before the notification: the
//!   bytes are in the socket's send queue then, so a later send on the socket cannot overtake
//!   them.

use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context, Poll, Waker},
};

use bytes::Bytes;

use super::TcpStream;
use crate::driver::op::{
    send_zc::{SendZcBuf, SendZcFuture},
    Op,
};

enum Slot {
    /// The send result is not known yet; the waker of the last poll.
    Waiting(Option<Waker>),
    /// The send result, not yet taken.
    Done(io::Result<usize>),
    /// Taken by the future.
    Taken,
}

type Shared = Arc<Mutex<Slot>>;

fn lock(s: &Shared) -> MutexGuard<'_, Slot> {
    // No code panics while holding the lock; a poisoned slot is still consistent.
    s.lock().unwrap_or_else(|e| e.into_inner())
}

/// Posts the send result into the slot, or, if the task is dropped before that (its runtime
/// is dropped), an error.
struct Post(Option<Shared>);

impl Post {
    fn post(&mut self, res: io::Result<usize>) {
        let Some(shared) = self.0.take() else { return };
        let waker = {
            let mut slot = lock(&shared);
            match std::mem::replace(&mut *slot, Slot::Done(res)) {
                Slot::Waiting(w) => w,
                // Only `post` fills the slot, once.
                Slot::Done(_) | Slot::Taken => unreachable!("send result posted twice"),
            }
        };
        // Woken outside the lock: the waker may poll the future at once.
        if let Some(w) = waker {
            w.wake();
        }
    }
}

impl Drop for Post {
    fn drop(&mut self) {
        self.post(Err(io::Error::other(
            "the runtime was dropped before the zero-copy send completed",
        )));
    }
}

/// The future of [`TcpStream::write_bytes_zc`]: resolves to the number of bytes sent (it may be
/// fewer than the buffer holds, like `write`) or the error.
///
/// `Send`, `Sync`, `Unpin` and `'static`. The SQE is pushed when `write_bytes_zc` is called;
/// dropping this future does not cancel the send, and the buffer stays alive until the kernel
/// released it.
#[must_use = "the send is already submitted; dropping this only discards its result"]
pub struct WriteBytesZc {
    shared: Shared,
}

impl Future for WriteBytesZc {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let mut slot = lock(&self.shared);
        match &mut *slot {
            Slot::Waiting(w) => {
                match w {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *w = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
            Slot::Done(_) => match std::mem::replace(&mut *slot, Slot::Taken) {
                Slot::Done(res) => Poll::Ready(res),
                _ => unreachable!(),
            },
            Slot::Taken => panic!("WriteBytesZc polled after completion"),
        }
    }
}

impl fmt::Debug for WriteBytesZc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &*lock(&self.shared) {
            Slot::Waiting(_) => "Waiting",
            Slot::Done(_) => "Done",
            Slot::Taken => "Taken",
        };
        f.debug_struct("WriteBytesZc")
            .field("state", &state)
            .finish()
    }
}

impl TcpStream {
    /// Zero-copy send of an owned `Bytes` (`IORING_OP_SEND_ZC` with `MSG_NOSIGNAL`), with a
    /// `Send` future (E23).
    ///
    /// The kernel reads the bytes from `buf`'s memory itself; no copy into the socket buffer
    /// where the device allows it (over loopback the kernel still copies). The future resolves
    /// with the send result as soon as the kernel posts it; `buf` is kept alive by the runtime
    /// until the kernel's notification that it no longer reads it, and only then dropped.
    /// Clone the `Bytes` first if you need it afterwards (a cheap reference count).
    ///
    /// Like `write`, it may send fewer bytes than `buf` holds; send the rest with
    /// `buf.slice(n..)`. Zero-copy pays off from about [`ZC_MIN_LEN`](super::ZC_MIN_LEN)
    /// (16 KiB): use [`zc_worthwhile`](super::zc_worthwhile) to choose.
    ///
    /// The SQE is pushed when this is called, so sends issued one after another keep their
    /// order; wait for the result before sending on the socket another way. Dropping the future
    /// does not cancel the send.
    ///
    /// Not for kTLS streams (they are another type): `SEND_ZC` would bypass the record layer.
    ///
    /// # Panics
    /// Must be called inside a runtime (the op runs in a task on it).
    pub fn write_bytes_zc(&self, buf: Bytes) -> WriteBytesZc {
        let shared: Shared = Arc::new(Mutex::new(Slot::Waiting(None)));
        let mut post = Post(Some(shared.clone()));
        // Pushes the SQE now; on failure the buffer comes back at once (never seen by the
        // kernel) and the future returns the error.
        let send = SendZcFuture::new(Op::<SendZcBuf<Bytes>>::send_zc_buf(self.fd.clone(), buf));
        crate::spawn(async move {
            let (res, pending) = send.await;
            post.post(res);
            // The op data (and `buf`) stay in the driver's op slot until the notification CQE.
            drop(pending);
        });
        WriteBytesZc { shared }
    }
}
