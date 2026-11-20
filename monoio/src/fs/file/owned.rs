//! Owned mode of [`File`](super::File): positional reads and writes of owned `bytes` buffers
//! (`read_at_owned`, `read_bytes_at`, `write_all_at_owned`) whose futures are `Send`.
//!
//! The kernel reads or writes the caller's buffer directly: no staging copy. A `Bytes` from
//! `read_bytes_at` is the allocation the ring read filled.
//!
//! How an op runs (as the staged ops in `staged.rs`): the ring op moves into a small task on the
//! current runtime, which owns the buffer and posts `(result, buffer)` into a [`Completion`].
//! The caller's future holds only that completion, so it is `Send` and can be polled or dropped
//! on any thread.
//!
//! Invariants:
//! - each method first waits until the file has no staged op and no orphaned write in flight
//!   (writes also give unread staged bytes back to the cursor), so it does not overtake earlier
//!   cursor IO; the cursor itself is never moved;
//! - a buffer handed to the kernel is owned by the op (the task, or the driver's op slot if the
//!   task is dropped) until its CQE arrives; dropping the caller's future never frees it;
//! - a write future dropped before its result was taken registers the op as an orphan in the
//!   file (`Inner::add_orphan`); everything that waits for the staged op also waits for orphans
//!   (`set_len`, `sync_*`, `close`, cursor IO, the owned methods), so a rollback `set_len` after
//!   a cancelled write is ordered after it. An orphan's result (and its buffer) is dropped as
//!   soon as the write ends, not kept until then (`Completion::orphan`). A dropped read has no
//!   effect on the file: not tracked;
//! - if the op's task is dropped, or its runtime is gone, the future returns an error with an
//!   empty buffer (the original is lost with the op; see `Kind::dropped`).

use std::{future::poll_fn, io, sync::Arc};

use bytes::{Bytes, BytesMut};

use super::{
    staged::{CompleteOnDrop, Completion, Kind, Operation, StagingBuf},
    File,
};
use crate::{
    buf::{IoBuf, IoBufMut},
    driver::{op::Op, ring, shared_fd::SharedFd},
};

impl File {
    /// Reads at `pos` into `buf` (owned mode); returns the result and the buffer.
    ///
    /// The kernel reads into `buf[0..buf.capacity()]` directly, with no copy (earlier contents
    /// are overwritten); on `Ok(n)`, `buf.len()` is `n`. One read: `n` can be short, and is `0`
    /// at end of file or for a buffer with no capacity. The cursor is not used or moved.
    ///
    /// The future is `Send` (with feature `sync`, like `File`). It first waits for a staged op
    /// or an orphaned owned write still in flight. Dropping it does not cancel the read; the
    /// buffer is freed when the read ends.
    /// Must be called inside a runtime (the read runs in a task on it).
    pub async fn read_at_owned(&self, buf: BytesMut, pos: u64) -> (io::Result<usize>, BytesMut) {
        self.complete_inflight().await;
        let c = start_owned_read(&self.fd, buf, pos, None);
        match poll_fn(|cx| c.poll_take(cx)).await {
            (Operation::ReadOwned(res, mut buf), _) => {
                if let Ok(n) = res {
                    // The read set `len` to at least `n`; bytes past it are stale.
                    buf.truncate(n);
                }
                (res, buf)
            }
            _ => unreachable!("owned read posted another result"),
        }
    }

    /// Reads up to `len` bytes at `pos` into a new buffer (owned mode) and returns them.
    ///
    /// The returned `Bytes` is the allocation the kernel read into: no copy. It is shorter than
    /// `len` only at end of file (short reads are continued; `Interrupted` is retried). The
    /// cursor is not used or moved.
    ///
    /// The future is `Send` (with feature `sync`, like `File`). It first waits for a staged op
    /// or an orphaned owned write still in flight. Must be called inside a runtime.
    pub async fn read_bytes_at(&self, len: usize, pos: u64) -> io::Result<Bytes> {
        if len == 0 {
            return Ok(Bytes::new());
        }
        self.complete_inflight().await;
        let c = start_owned_read(&self.fd, BytesMut::with_capacity(len), pos, Some(len));
        match poll_fn(|cx| c.poll_take(cx)).await {
            (Operation::ReadOwned(res, buf), _) => res.map(|_| buf.freeze()),
            _ => unreachable!("owned read posted another result"),
        }
    }

    /// Writes all of `buf` at `pos` (owned mode); returns the result and the buffer.
    ///
    /// The kernel reads `buf` directly, with no copy. Short writes are continued and
    /// `Interrupted` is retried; `Ok(0)` from the kernel is a `WriteZero` error. The cursor is
    /// not used or moved.
    ///
    /// The future is `Send` (with feature `sync`, like `File`). It first waits for a staged op
    /// or an orphaned owned write still in flight, and gives unread staged bytes back to the
    /// cursor (as cursor writes do), so later cursor reads see this write.
    ///
    /// Dropping the future does not stop the write: it keeps going until all of `buf` is written
    /// or it fails, and its result is lost. The file remembers it, and [`set_len`],
    /// [`sync_all`], [`sync_data`], [`close`], cursor IO and the owned methods wait for it, so a
    /// `set_len` rollback after a cancelled write is never undone by it. Must be called inside a
    /// runtime.
    ///
    /// The generic [`write_all_at`](File::write_all_at) does the same on any [`IoBuf`] but its
    /// future is not `Send` and is not tracked once dropped.
    ///
    /// [`set_len`]: File::set_len
    /// [`sync_all`]: File::sync_all
    /// [`sync_data`]: File::sync_data
    /// [`close`]: File::close
    pub async fn write_all_at_owned(&self, buf: Bytes, pos: u64) -> (io::Result<()>, Bytes) {
        if let Err(e) = self.settle_shared().await {
            return (Err(e), buf);
        }
        let c = start_owned_write(&self.fd, buf, pos);
        let mut orphan = OrphanOnDrop {
            file: self,
            c: Some(c),
        };
        let c = orphan.c.as_ref().unwrap();
        let done = poll_fn(|cx| c.poll_take(cx)).await;
        orphan.c = None;
        match done {
            (Operation::WriteOwned(res, buf), _) => (res, buf),
            _ => unreachable!("owned write posted another result"),
        }
    }
}

/// Registers the write as an orphan if the caller's future is dropped before taking its result.
struct OrphanOnDrop<'a> {
    file: &'a File,
    c: Option<Arc<Completion>>,
}

impl Drop for OrphanOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.c.take() {
            // A result already posted is dropped here, before the file's lock is taken; a later
            // one is dropped by `complete`, so the buffer is not kept until the file is next used.
            drop(c.orphan());
            self.file.lock_inner().add_orphan(c);
        }
    }
}

/// Starts an owned read at `pos` in a task: one read, or (`fill = Some(len)`) reads until
/// `len` bytes or end of file. `buf` is empty when `fill` is set.
fn start_owned_read(
    fd: &SharedFd,
    buf: BytesMut,
    pos: u64,
    fill: Option<usize>,
) -> Arc<Completion> {
    let c = Completion::new(ring::current_ring(), Kind::ReadOwned);
    let guard = CompleteOnDrop::new(c.clone(), Kind::ReadOwned, None);
    let fd = fd.clone();
    crate::spawn(async move {
        let (res, buf) = match fill {
            None => read_once(&fd, buf, pos).await,
            Some(len) => read_full(&fd, buf, len, pos).await,
        };
        guard.finish(Operation::ReadOwned(res, buf), StagingBuf::default());
    });
    c
}

/// The most the kernel transfers in one read or write (`MAX_RW_COUNT`); the SQE length is a
/// `u32`, so a longer slice would wrap (a multiple of 2^32 would become 0, read as EOF).
const MAX_RW_COUNT: usize = 0x7fff_f000;

/// End of the slice to submit for `start..len`: at most `MAX_RW_COUNT` bytes from `start`.
fn clamp_end(start: usize, len: usize) -> usize {
    len.min(start.saturating_add(MAX_RW_COUNT))
}

/// One positional read into `buf[0..min(capacity, MAX_RW_COUNT)]`, retried on `Interrupted`.
async fn read_once(fd: &SharedFd, mut buf: BytesMut, pos: u64) -> (io::Result<usize>, BytesMut) {
    loop {
        let end = clamp_end(0, buf.capacity());
        let slice = IoBufMut::slice_mut(buf, 0..end);
        let (res, slice) = match Op::read_at(fd.clone(), slice, pos) {
            Ok(op) => op.result().await,
            Err((e, slice)) => (Err(e), slice),
        };
        buf = slice.into_inner();
        match res {
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            res => return (res, buf),
        }
    }
}

/// Positional reads into `buf[filled..len]` until `len` bytes or end of file.
async fn read_full(
    fd: &SharedFd,
    mut buf: BytesMut,
    len: usize,
    pos: u64,
) -> (io::Result<usize>, BytesMut) {
    debug_assert!(buf.is_empty() && buf.capacity() >= len);
    while buf.len() < len {
        let filled = buf.len();
        // `slice_mut` covers the unfilled part; a read sets `buf.len()` to `filled + n`.
        let slice = IoBufMut::slice_mut(buf, filled..clamp_end(filled, len));
        let (res, slice) = match Op::read_at(fd.clone(), slice, pos + filled as u64) {
            Ok(op) => op.result().await,
            Err((e, slice)) => (Err(e), slice),
        };
        buf = slice.into_inner();
        match res {
            Ok(0) => break,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return (Err(e), buf),
        }
    }
    let n = buf.len();
    (Ok(n), buf)
}

/// Starts an owned write of all of `buf` at `pos` in a task.
fn start_owned_write(fd: &SharedFd, buf: Bytes, pos: u64) -> Arc<Completion> {
    let c = Completion::new(ring::current_ring(), Kind::WriteOwned);
    let guard = CompleteOnDrop::new(c.clone(), Kind::WriteOwned, None);
    let fd = fd.clone();
    crate::spawn(async move {
        let (res, buf) = write_all(&fd, buf, pos).await;
        guard.finish(Operation::WriteOwned(res, buf), StagingBuf::default());
    });
    c
}

/// Positional writes of `buf[written..]` until all is written.
async fn write_all(fd: &SharedFd, mut buf: Bytes, pos: u64) -> (io::Result<()>, Bytes) {
    let len = buf.len();
    let mut written = 0;
    while written < len {
        // `IoBuf::slice` (an owned view of the same allocation), not `Bytes::slice`.
        let slice = IoBuf::slice(buf, written..clamp_end(written, len));
        let (res, slice) = match Op::write_at(fd.clone(), slice, pos + written as u64) {
            Ok(op) => {
                // A dropped runtime lets the write finish rather than cancel it (E19).
                op.finish_on_shutdown();
                op.result().await
            }
            Err((e, slice)) => (Err(e), slice),
        };
        buf = slice.into_inner();
        match res {
            Ok(0) => return (Err(io::ErrorKind::WriteZero.into()), buf),
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return (Err(e), buf),
        }
    }
    (Ok(()), buf)
}

#[cfg(test)]
mod tests {
    #[test]
    fn clamp_end_limits_one_submission() {
        use super::{clamp_end, MAX_RW_COUNT};
        assert_eq!(clamp_end(0, 10), 10);
        assert_eq!(clamp_end(0, 1 << 32), MAX_RW_COUNT);
        assert_eq!(clamp_end(5, 1 << 32), 5 + MAX_RW_COUNT);
        assert_eq!(clamp_end(MAX_RW_COUNT, 1 << 32), 2 * MAX_RW_COUNT);
        assert_eq!(clamp_end(7, 7), 7);
        assert_eq!(clamp_end(usize::MAX - 1, usize::MAX), usize::MAX);
    }

    use std::io::Write;

    use crate::{driver::op::read::LAST_READ_AT_PTR, fs::File, IoUringDriver, RuntimeBuilder};

    /// The `Bytes` from `read_bytes_at` is the allocation the ring read filled (the SQE's
    /// buffer address), not a copy of it.
    #[test]
    fn read_bytes_at_returns_the_buffer_the_kernel_filled() {
        let mut tmp = tempfile::NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..64 * 1024u32).map(|i| (i % 251) as u8).collect();
        tmp.write_all(&data).unwrap();
        let mut rt = RuntimeBuilder::<IoUringDriver>::new().build().unwrap();
        rt.block_on(async {
            let file = File::open(tmp.path()).await.unwrap();
            LAST_READ_AT_PTR.with(|p| p.set(0));
            let bytes = file.read_bytes_at(32 * 1024, 4096).await.unwrap();
            assert_eq!(&bytes[..], &data[4096..4096 + 32 * 1024]);
            let sqe_ptr = LAST_READ_AT_PTR.with(|p| p.get());
            assert_ne!(sqe_ptr, 0, "no ReadAt SQE was built on this thread");
            assert_eq!(bytes.as_ptr() as usize, sqe_ptr);

            // `read_at_owned` hands back the same buffer it was given.
            let buf = bytes::BytesMut::with_capacity(8192);
            let ptr = buf.as_ptr() as usize;
            let (res, buf) = file.read_at_owned(buf, 0).await;
            assert_eq!(res.unwrap(), 8192);
            assert_eq!(buf.as_ptr() as usize, ptr);
            assert_eq!(LAST_READ_AT_PTR.with(|p| p.get()), ptr);
            assert_eq!(&buf[..], &data[..8192]);
        });
    }

    /// #66: a dropped `write_all_at_owned` keeps its buffer while the write is in flight, and
    /// releases it when the write ends, without the file being used again.
    #[test]
    fn orphaned_write_releases_its_buffer_when_it_completes() {
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };

        struct Owner(Arc<AtomicBool>, Vec<u8>);
        impl AsRef<[u8]> for Owner {
            fn as_ref(&self) -> &[u8] {
                &self.1
            }
        }
        impl Drop for Owner {
            fn drop(&mut self) {
                self.0.store(true, Ordering::SeqCst);
            }
        }

        let tmp = tempfile::NamedTempFile::new().unwrap();
        let data: Vec<u8> = (0..256 * 1024u32).map(|i| (i % 253) as u8).collect();
        let freed = Arc::new(AtomicBool::new(false));
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let file = crate::fs::OpenOptions::new()
                .write(true)
                .open(tmp.path())
                .await
                .unwrap();
            let buf = bytes::Bytes::from_owner(Owner(freed.clone(), data.clone()));
            {
                let mut w = std::pin::pin!(file.write_all_at_owned(buf, 0));
                assert!(futures::poll!(w.as_mut()).is_pending());
            }
            // The write's task has not run yet: the buffer is still owned (by it).
            assert!(!freed.load(Ordering::SeqCst));
            assert_eq!(file.lock_inner().orphan_count(), 1);
            for _ in 0..5000 {
                if freed.load(Ordering::SeqCst) {
                    break;
                }
                crate::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            assert!(freed.load(Ordering::SeqCst), "orphan kept its buffer");
            // The write itself landed.
            assert_eq!(std::fs::read(tmp.path()).unwrap(), data);
        });
    }
}
