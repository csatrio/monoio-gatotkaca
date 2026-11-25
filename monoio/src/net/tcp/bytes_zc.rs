//! E23: [`TcpStream::write_bytes_zc`], a zero-copy send (`IORING_OP_SEND_ZC`) of an owned
//! [`Bytes`] whose future is `Send`, and [`TcpStream::write_fixed_zc`], the same for a registered
//! buffer ([`FrozenFixedBuf`], sent with its `buf_index`; STIER-FIXED).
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
//! - the op holds the socket only until the send result: the task's `SendZcFuture` drops the op's
//!   socket guard when it hands out the result (the driver does the same for an op dropped
//!   earlier, at that CQE), so dropping the stream closes the socket while the buffer still
//!   waits for the notification;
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
use crate::{
    buf::IoBuf,
    driver::op::{
        send_zc::{SendZcBuf, SendZcFuture},
        submit::SubmitResult,
        Op,
    },
    uring::FrozenFixedBuf,
};

enum Slot {
    /// The send result is not known yet; the waker of the last poll.
    Waiting(Option<Waker>),
    /// The send result, not yet taken.
    Done(io::Result<usize>),
    /// Taken by the future.
    Taken,
}

/// What the caller's future and the op's task share.
struct State {
    slot: Slot,
    /// [`WriteBytesZc::cancel`] was called.
    cancel: bool,
    /// The waker of the op's task, to deliver a cancel request.
    task: Option<Waker>,
}

type Shared = Arc<Mutex<State>>;

fn lock(s: &Shared) -> MutexGuard<'_, State> {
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
            let mut state = lock(&shared);
            state.task = None;
            match std::mem::replace(&mut state.slot, Slot::Done(res)) {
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
/// An error that carries an OS error code (`raw_os_error()` is `Some`) came from the kernel
/// (the CQE or the submission) and means nothing was sent: on a stream socket a send that failed
/// after partial progress reports its count instead. An error without one ("the runtime was
/// dropped ...") means the result is unknown: some or all of the bytes may be on the wire.
///
/// `Send`, `Sync`, `Unpin` and `'static`. The SQE is pushed when `write_bytes_zc` is called;
/// dropping this future does not cancel the send ([`cancel`](Self::cancel) does), and the
/// buffer stays alive until the kernel released it.
#[must_use = "the send is already submitted; dropping this only discards its result"]
pub struct WriteBytesZc {
    shared: Shared,
}

impl Future for WriteBytesZc {
    type Output = io::Result<usize>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        let mut state = lock(&self.shared);
        let slot = &mut state.slot;
        match slot {
            Slot::Waiting(w) => {
                match w {
                    Some(w) if w.will_wake(cx.waker()) => {}
                    _ => *w = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
            Slot::Done(_) => match std::mem::replace(slot, Slot::Taken) {
                Slot::Done(res) => Poll::Ready(res),
                _ => unreachable!(),
            },
            Slot::Taken => panic!("WriteBytesZc polled after completion"),
        }
    }
}

impl WriteBytesZc {
    /// Asks the kernel to cancel the send if its result is not known yet (best effort, like
    /// [`SendZcFuture::cancel`]): a send still waiting for socket buffer space then ends with
    /// `ECANCELED` (or with the bytes it queued so far). Use it when the socket is being given
    /// up, so that the op stops holding it open. The buffer is still kept until the kernel
    /// released it. Can be called from any thread; this future still resolves.
    pub fn cancel(&self) {
        let task = {
            let mut state = lock(&self.shared);
            if !matches!(state.slot, Slot::Waiting(_)) {
                return;
            }
            state.cancel = true;
            state.task.take()
        };
        if let Some(w) = task {
            w.wake();
        }
    }
}

impl fmt::Debug for WriteBytesZc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &lock(&self.shared).slot {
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
    /// `buf.slice(n..)`. One call sends at most [`MAX_ZC_LEN`](super::MAX_ZC_LEN) bytes
    /// (4 MiB): a longer `buf` resolves to that short count. Zero-copy pays off from about
    /// [`ZC_MIN_LEN`](super::ZC_MIN_LEN) (16 KiB): use [`zc_worthwhile`](super::zc_worthwhile) to choose.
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
        // Pushes the SQE now; on failure the buffer comes back at once (never seen by the
        // kernel) and the future returns the error.
        spawn_send(Op::<SendZcBuf<Bytes>>::send_zc_buf(self.fd.clone(), buf))
    }

    /// [`write_bytes_zc`](Self::write_bytes_zc) of a registered buffer: `SEND_ZC` with the
    /// buffer's `buf_index` (`IORING_RECVSEND_FIXED_BUF`), so the kernel neither copies nor maps
    /// the pages per send. Pass a [`FrozenFixedBuf::slice`] to send part of a buffer (no copy).
    /// A buffer registered on another ring is sent like a plain one.
    ///
    /// The same contract as `write_bytes_zc`: the future is `Send`, the SQE is pushed when this
    /// is called, and the runtime keeps `buf` (so its buffer stays out of its pool) until the
    /// notification CQE, whatever happens to the future. At most
    /// [`MAX_ZC_LEN`](super::MAX_ZC_LEN) bytes per call.
    ///
    /// # Panics
    /// Must be called inside a runtime (the op runs in a task on it).
    pub fn write_fixed_zc(&self, buf: FrozenFixedBuf) -> WriteBytesZc {
        spawn_send(Op::<SendZcBuf<FrozenFixedBuf>>::send_zc_fixed(
            self.fd.clone(),
            buf,
        ))
    }
}

/// Runs a submitted zero-copy send in a task on the current runtime that owns the op (and so its
/// buffer, until the notification CQE), and returns the `Send` future of its result.
fn spawn_send<T: IoBuf + 'static>(submitted: SubmitResult<Op<SendZcBuf<T>>, T>) -> WriteBytesZc {
    let shared: Shared = Arc::new(Mutex::new(State {
        slot: Slot::Waiting(None),
        cancel: false,
        task: None,
    }));
    let mut post = Post(Some(shared.clone()));
    let in_task = shared.clone();
    let mut send = SendZcFuture::new(submitted);
    crate::spawn(async move {
        let mut asked = false;
        let (res, pending) = std::future::poll_fn(|cx| {
            if !asked {
                // The waker is stored before the flag is read, under the same lock as
                // `cancel` sets the flag: a request is either seen here or wakes this task.
                let cancel = {
                    let mut state = lock(&in_task);
                    match &state.task {
                        Some(w) if w.will_wake(cx.waker()) => {}
                        _ => state.task = Some(cx.waker().clone()),
                    }
                    state.cancel
                };
                if cancel {
                    send.cancel();
                    asked = true;
                }
            }
            Pin::new(&mut send).poll(cx)
        })
        .await;
        drop(in_task);
        post.post(res);
        // The op data (`buf`; the socket guard is gone already) stay in the driver's op slot
        // until the notification CQE.
        drop(pending);
    });
    WriteBytesZc { shared }
}
