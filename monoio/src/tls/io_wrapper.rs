//! Bridges sync `std::io` TLS engines and the owned-buffer async IO of this crate.

use std::{fmt::Debug, io, mem};

use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf},
    io::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentExt},
};

/// Largest TLS plaintext fragment (2^14 bytes).
pub(crate) const MAX_FRAGMENT_LEN: usize = 16 * 1024;
/// Upper bound of the per-record wire overhead we plan for (header, nonce, tag, padding).
/// TLS 1.3 AES-GCM adds 22 bytes, TLS 1.2 AES-GCM 29.
pub(crate) const RECORD_OVERHEAD: usize = 64;
/// Default staging buffer size: 64 KiB of plaintext plus the overhead of the 4 records it makes,
/// so one 64 KiB write goes out in one socket write.
pub(crate) const DEFAULT_BUFFER_SIZE: usize = 64 * 1024 + 4 * RECORD_OVERHEAD;
/// Smallest staging buffer: one full record (16 KiB + up to 2 KiB of expansion allowed by TLS 1.2).
/// Smaller requested sizes are raised to this.
pub(crate) const MIN_BUFFER_SIZE: usize = 16 * 1024 + 2 * 1024;

/// The non-empty slices of an `IoVecBuf`, for feeding a TLS engine.
///
/// # Safety
/// The iovecs of `buf` must describe valid initialized memory owned by `buf`.
pub(crate) unsafe fn iovec_slices<T: IoVecBuf>(buf: &T) -> Vec<io::IoSlice<'_>> {
    let len = buf.read_iovec_len();
    if len == 0 {
        return Vec::new();
    }
    std::slice::from_raw_parts(buf.read_iovec_ptr(), len)
        .iter()
        .filter(|v| v.iov_len > 0 && !v.iov_base.is_null())
        .map(|v| {
            io::IoSlice::new(std::slice::from_raw_parts(
                v.iov_base as *const u8,
                v.iov_len,
            ))
        })
        .collect()
}

/// The bytes of `bufs` after skipping `skip`, limited to `limit` bytes.
pub(crate) fn sub_slices<'a>(
    bufs: &[io::IoSlice<'a>],
    mut skip: usize,
    mut limit: usize,
) -> Vec<io::IoSlice<'a>> {
    let mut out = Vec::with_capacity(bufs.len());
    for b in bufs {
        // SAFETY: io::IoSlice derefs to a slice with the lifetime 'a of its data.
        let b: &'a [u8] = unsafe { std::slice::from_raw_parts(b.as_ptr(), b.len()) };
        if skip >= b.len() {
            skip -= b.len();
            continue;
        }
        let b = &b[skip..];
        skip = 0;
        let take = b.len().min(limit);
        out.push(io::IoSlice::new(&b[..take]));
        limit -= take;
        if limit == 0 {
            break;
        }
    }
    out
}

/// `writev` helper: call `$stream.$write(slices)` until every byte of `$slices` is accepted.
///
/// A TLS `writev` takes all slices at once: callers like `write_vectored_all` then never retry
/// with a partially consumed iovec list.
macro_rules! write_all_slices {
    ($stream:ident, $write:ident, $slices:expr) => {{
        let slices: &[std::io::IoSlice<'_>] = $slices;
        let total: usize = slices.iter().map(|b| b.len()).sum();
        let mut done = 0;
        loop {
            if done == total {
                break Ok(done);
            }
            let res = if done == 0 {
                $stream.$write(slices).await
            } else {
                let rest = $crate::tls::io_wrapper::sub_slices(slices, done, usize::MAX);
                $stream.$write(&rest).await
            };
            match res {
                Ok(0) => break Ok(done),
                Ok(n) => done += n,
                Err(e) => break Err(e),
            }
        }
    }};
}
pub(crate) use write_all_slices;

/// Clamp a user-requested buffer size; `None` means the default.
pub(crate) fn buffer_size(size: Option<usize>) -> usize {
    size.map_or(DEFAULT_BUFFER_SIZE, |s| s.max(MIN_BUFFER_SIZE))
}

struct Buffer {
    read: usize,
    write: usize,
    buf: Box<[u8]>,
}

impl Buffer {
    fn new(size: usize) -> Self {
        Self {
            read: 0,
            write: 0,
            // `vec![0; n]` is a calloc: fresh zeroed pages, no memset for large sizes.
            buf: vec![0; size].into_boxed_slice(),
        }
    }

    fn len(&self) -> usize {
        self.write - self.read
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn available(&self) -> usize {
        self.buf.len() - self.write
    }

    fn is_full(&self) -> bool {
        self.available() == 0
    }

    fn advance(&mut self, n: usize) {
        assert!(self.read + n <= self.write);
        self.read += n;
        if self.read == self.write {
            self.read = 0;
            self.write = 0;
        }
    }
}

// SAFETY: the bytes live in a `Box<[u8]>`, so their address does not change when the `Buffer`
// moves into an op (or into the driver, when that op is cancelled in flight), and
// `read..write` is always initialized and inside the box.
unsafe impl crate::buf::IoBuf for Buffer {
    fn read_ptr(&self) -> *const u8 {
        // SAFETY: `read <= write <= buf.len()`, so the offset stays inside the allocation.
        unsafe { self.buf.as_ptr().add(self.read) }
    }

    fn bytes_init(&self) -> usize {
        self.write - self.read
    }
}

// SAFETY: as for `IoBuf`: a stable heap allocation; `write..buf.len()` is the writable tail.
unsafe impl crate::buf::IoBufMut for Buffer {
    fn write_ptr(&mut self) -> *mut u8 {
        // SAFETY: `write <= buf.len()`, so the offset stays inside (or one past) the allocation.
        unsafe { self.buf.as_mut_ptr().add(self.write) }
    }

    fn bytes_total(&mut self) -> usize {
        self.buf.len() - self.write
    }

    unsafe fn set_init(&mut self, pos: usize) {
        self.write += pos;
    }
}

/// The error every call returns once a staging buffer was lost to a cancelled `do_io`.
///
/// When a `do_io` future is dropped with its read or write in flight, the buffer belongs to that
/// io_uring op, and the driver keeps it until the CQE arrives. It cannot come back: the kernel
/// may have read stream bytes into it, or written part of it to the socket. Both leave that
/// direction of the TLS stream in an unknown state, so it fails from then on: every read after a
/// cancelled read, and every write, flush or shutdown that reaches the lost write buffer (small
/// coalesced writes may still return `Ok` until then). The other direction keeps working. The
/// kind is neither `WouldBlock` nor `Interrupted`, which callers would retry.
fn lost_buffer() -> io::Error {
    io::Error::other("TLS IO was cancelled mid-operation; the stream state is lost")
}

pub(crate) struct ReadBuffer {
    // `None` only after a `do_io` future was dropped mid-read (see `lost_buffer`).
    buffer: Option<Buffer>,
    status: ReadStatus,
}

impl Debug for ReadBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadBuffer")
            .field("status", &self.status)
            .finish()
    }
}

#[derive(Debug)]
enum ReadStatus {
    Eof,
    Err(io::Error),
    Ok,
}

impl Default for ReadBuffer {
    fn default() -> Self {
        Self::new(None)
    }
}

impl ReadBuffer {
    /// Create a new ReadBuffer; `None` is the default size, smaller sizes are clamped up.
    pub(crate) fn new(size: Option<usize>) -> Self {
        Self {
            buffer: Some(Buffer::new(buffer_size(size))),
            status: ReadStatus::Ok,
        }
    }

    /// Whether received bytes are waiting in the buffer (so reading them needs no IO).
    #[cfg(feature = "tls-rustls")]
    pub(crate) fn has_buffered(&self) -> bool {
        self.buffer.as_ref().is_some_and(|b| !b.is_empty())
    }

    /// `do_io` do async read from io to inner buffer.
    /// # Handle return value
    /// _: the read result.
    pub(crate) async fn do_io<IO: AsyncReadRent>(&mut self, mut io: IO) -> io::Result<usize> {
        // if there are some data inside the buffer, just return.
        match &self.buffer {
            None => return Err(lost_buffer()),
            Some(buffer) if !buffer.is_empty() => return Ok(buffer.len()),
            Some(_) => (),
        }

        // read from raw io. The buffer moves into the read op: if this future is dropped before
        // the op completes, it stays `None` and the stream reports `lost_buffer` from then on.
        let Some(buffer) = self.buffer.take() else {
            return Err(lost_buffer());
        };
        let (result, buf) = io.read(buffer).await;
        self.buffer = Some(buf);
        match result {
            Ok(0) => {
                self.status = ReadStatus::Eof;
                result
            }
            Ok(_) => {
                self.status = ReadStatus::Ok;
                result
            }
            Err(e) => {
                let rerr = e.kind().into();
                self.status = ReadStatus::Err(e);
                Err(rerr)
            }
        }
    }
}

impl io::Read for ReadBuffer {
    /// `read` from buffer.
    /// # Handle return value
    /// 1. Err(WouldBlock): the buffer is empty, call do_io to fetch more.
    /// 2. _: handle it.
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // if buffer is empty, return WoundBlock.
        let buffer = self.buffer.as_mut().ok_or_else(lost_buffer)?;
        if buffer.is_empty() {
            return match mem::replace(&mut self.status, ReadStatus::Ok) {
                ReadStatus::Eof => Ok(0),
                ReadStatus::Err(e) => Err(e),
                ReadStatus::Ok => Err(io::ErrorKind::WouldBlock.into()),
            };
        }

        // now buffer is not empty. copy it.
        let to_copy = buffer.len().min(buf.len());
        // SAFETY: `read_ptr` points at `buffer.len()` initialized bytes inside `buffer`, `buf` has
        // room for `buf.len()` bytes, `to_copy` is at most both, and `buf` (a `&mut` the caller
        // owns) cannot overlap the staging buffer we own.
        unsafe { std::ptr::copy_nonoverlapping(buffer.read_ptr(), buf.as_mut_ptr(), to_copy) };
        buffer.advance(to_copy);

        Ok(to_copy)
    }
}

/// The kind a failed socket write is reported with: its own, except that `WouldBlock` and
/// `Interrupted` become `Other`. Callers retry those, and after a failed write a retry can
/// never succeed (`WriteStatus`).
fn failed_kind(kind: io::ErrorKind) -> io::ErrorKind {
    match kind {
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted => io::ErrorKind::Other,
        kind => kind,
    }
}

/// The error every write-side call returns after a socket write failed (see `WriteStatus`); the
/// failed write itself returned the socket's own error.
fn failed_write(kind: io::ErrorKind) -> io::Error {
    io::Error::new(
        kind,
        "an earlier TLS write failed after maybe sending part of a record; the stream cannot write",
    )
}

pub(crate) struct WriteBuffer {
    // `None` only after a `do_io` future was dropped mid-write (see `lost_buffer`).
    buffer: Option<Buffer>,
    status: WriteStatus,
}

impl Debug for WriteBuffer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteBuffer")
            .field("status", &self.status)
            .finish()
    }
}

/// Whether a write of the staging buffer to the IO failed.
///
/// A failed `write_all` may have sent any prefix of the buffer, and does not say how much: the
/// peer's TLS byte stream may end mid-record. Neither re-sending the buffer (the peer would get
/// that prefix twice and fail the record) nor dropping it (records lost) can continue the
/// stream, so writing fails for good, like after a lost buffer (`lost_buffer`).
#[derive(Debug)]
enum WriteStatus {
    Ok,
    /// A write failed with this kind (after `failed_kind`); every call returns `failed_write`.
    Failed(io::ErrorKind),
}

impl Default for WriteBuffer {
    fn default() -> Self {
        Self::new(None)
    }
}

impl WriteBuffer {
    /// Create a new WriteBuffer; `None` is the default size, smaller sizes are clamped up.
    pub(crate) fn new(size: Option<usize>) -> Self {
        Self {
            buffer: Some(Buffer::new(buffer_size(size))),
            status: WriteStatus::Ok,
        }
    }

    /// No bytes are waiting to be written. False once the buffer is lost or a write failed, so
    /// that flush loops go on to `do_io` and get its error.
    #[cfg(feature = "tls-rustls")]
    pub(crate) fn is_empty(&self) -> bool {
        self.is_ok() && self.buffer.as_ref().is_some_and(Buffer::is_empty)
    }

    /// Free space at the end of the buffer (none once the buffer is lost or a write failed, so
    /// that nothing more is staged and callers go on to `do_io`).
    pub(crate) fn available(&self) -> usize {
        if !self.is_ok() {
            return 0;
        }
        self.buffer.as_ref().map_or(0, Buffer::available)
    }

    fn is_ok(&self) -> bool {
        matches!(self.status, WriteStatus::Ok)
    }

    /// `Ok` until a write to the IO failed, then `failed_write` (`WriteStatus`).
    fn check(&self) -> io::Result<()> {
        match self.status {
            WriteStatus::Ok => Ok(()),
            WriteStatus::Failed(kind) => Err(failed_write(kind)),
        }
    }

    /// `do_io` do async write from inner buffer to io.
    /// # Handle return value
    /// _: the write_all result. After an error (part of the data may have been written) every
    /// later call fails without IO (`WriteStatus`).
    pub(crate) async fn do_io<IO: AsyncWriteRent>(&mut self, mut io: IO) -> io::Result<usize> {
        // A failed write is never retried: that would send the written prefix a second time.
        self.check()?;
        // if the buffer is empty, just return.
        let buffer = match self.buffer.take() {
            None => return Err(lost_buffer()),
            Some(buffer) if buffer.is_empty() => {
                self.buffer = Some(buffer);
                return Ok(0);
            }
            Some(buffer) => buffer,
        };

        // buffer is not empty now. write it. The buffer moves into the write op: if this future
        // is dropped before the op completes, it stays `None` and the stream reports
        // `lost_buffer` from then on.
        let (result, mut buffer) = io.write_all(buffer).await;
        if let Ok(written_len) = result {
            buffer.advance(written_len);
        }
        self.buffer = Some(buffer);
        match result {
            Ok(written_len) => Ok(written_len),
            Err(e) => {
                let kind = failed_kind(e.kind());
                self.status = WriteStatus::Failed(kind);
                // The IO's own error (and its OS code), unless its kind must change.
                Err(if kind == e.kind() {
                    e
                } else {
                    io::Error::new(kind, e)
                })
            }
        }
    }
}

impl io::Write for WriteBuffer {
    /// `write` to buffer.
    /// # Handle return value
    /// 1. Err(WouldBlock): the buffer is full, call do_io to flush it.
    /// 2. _: handle it.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.check()?;
        // if there is too much data inside the buffer, return WoundBlock
        let buffer = self.buffer.as_mut().ok_or_else(lost_buffer)?;
        if buffer.is_full() {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        // there is space inside the buffer, copy to it.
        let to_copy = buf.len().min(buffer.available());
        // SAFETY: `write_ptr` points at `available()` writable bytes inside the staging buffer we
        // own, `buf` has `buf.len()` readable bytes, `to_copy` is at most both, and the caller's
        // `buf` cannot overlap our buffer.
        unsafe { std::ptr::copy_nonoverlapping(buf.as_ptr(), buffer.write_ptr(), to_copy) };
        // SAFETY: the copy above initialized `to_copy` bytes at `write_ptr`.
        unsafe { buffer.set_init(to_copy) };
        Ok(to_copy)
    }

    /// `write_vectored` to buffer: copies as many slices as fit (the last one maybe partially).
    /// rustls' `write_tls` hands over all queued records this way.
    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.check()?;
        let buffer = self.buffer.as_mut().ok_or_else(lost_buffer)?;
        if buffer.is_full() {
            return Err(io::ErrorKind::WouldBlock.into());
        }

        let mut copied = 0;
        for buf in bufs {
            let to_copy = buf.len().min(buffer.available());
            if to_copy == 0 && !buf.is_empty() {
                break;
            }
            // SAFETY: as in `write`: `to_copy` fits both the slice and the free space at
            // `write_ptr`, and the caller's slice cannot overlap our buffer.
            unsafe { std::ptr::copy_nonoverlapping(buf.as_ptr(), buffer.write_ptr(), to_copy) };
            // SAFETY: the copy above initialized `to_copy` bytes at `write_ptr`.
            unsafe { buffer.set_init(to_copy) };
            copied += to_copy;
        }
        Ok(copied)
    }

    /// `flush` to buffer.
    /// # Handle return value
    /// 1. Err(WouldBlock): the buffer is full, call do_io to flush it.
    /// 2. _: handle it.
    fn flush(&mut self) -> io::Result<()> {
        self.check()?;
        let buffer = self.buffer.as_mut().ok_or_else(lost_buffer)?;
        if !buffer.is_empty() {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(())
    }
}
