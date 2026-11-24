#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    cell::{Cell, Ref, RefCell, UnsafeCell},
    fmt,
    future::Future,
    io::{self, IoSlice, Read, Write},
    mem,
    ops::{Deref, DerefMut},
};

use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut, RawBuf},
    io::{AsyncReadRent, AsyncWriteRent, Split},
    tls::io_wrapper::{
        iovec_slices, sub_slices, write_all_slices, ReadBuffer, WriteBuffer, MAX_FRAGMENT_LEN,
        RECORD_OVERHEAD,
    },
    BufResult,
};
use rustls::{ClientConnection, ConnectionCommon, ServerConnection, SideData};

/// Per-stream options shared by [`TlsAcceptor`](super::TlsAcceptor) and
/// [`TlsConnector`](super::TlsConnector).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StreamOptions {
    pub(crate) read_buffer: Option<usize>,
    pub(crate) write_buffer: Option<usize>,
    pub(crate) write_coalescing: bool,
}

/// A TLS stream over `IO` (see [`ClientTlsStream`](super::ClientTlsStream) and
/// [`ServerTlsStream`](super::ServerTlsStream)).
///
/// Data moves through a read and a write staging buffer (64 KiB plus record overhead by default,
/// see `read_buffer`/`write_buffer` on the acceptor and connector).
///
/// The stream can be split ([`Splitable::into_split`](crate::io::Splitable::into_split)) when
/// `IO` can: the read half and the write half then share the stream through `&Stream` (see
/// [`Split`]). The read half never writes: records rustls queues while reading (alerts, key
/// update replies) go out with the write half's next `write`/`flush`/`shutdown`.
///
/// # Cancellation and failed writes
///
/// A read waits for the socket with the read staging buffer inside the read op, and a write
/// (or `flush`/`shutdown` with records to send) with the write staging buffer inside the write
/// op. Dropping such a future before it completes (a [`timeout`](crate::time::timeout) that
/// fires, a `select!` that takes another branch, an aborted task) leaves that buffer with the
/// cancelled op: the kernel may already have taken part of the TLS byte stream into it, or sent
/// part of it. That **direction of the stream then fails for good**:
/// - after a cancelled read, every later read that needs the socket returns an error;
/// - after a cancelled write, every later `write`, `writev`, `flush` and `shutdown` that has
///   bytes to send returns an error.
///
/// These errors have kind [`Other`](std::io::ErrorKind::Other), so retry loops (which retry
/// `WouldBlock` and `Interrupted`) stop. The other direction keeps working, so a split read half
/// can still drain what the peer sends after the write half failed.
///
/// A write that the socket fails is the same: the error may come after part of a record was
/// sent, so the write side keeps failing from then on (with the socket error's kind, `Other` in
/// place of `WouldBlock` or `Interrupted`), and never sends those bytes again.
///
/// With write coalescing on, small writes only buffer: after either failure they may still
/// return `Ok`, and the error comes from the next `flush` or `shutdown`.
///
/// Such a stream cannot be resumed, because the TLS byte stream is cut at an unknown point.
/// **To recover, drop the stream** (this closes the connection; the peer sees it end without
/// `close_notify`) and open a new connection. So treat a timeout around a read or write as the
/// end of the connection, not as a pause in it.
//
// Aliasing rules (what makes the `&self` split paths sound; `Stream` is `!Sync` through the
// cells, so all of this is on one thread):
// - `session` is used by both sides, through a `RefCell`: every access is one `with_session`
//   call, a `RefMut` that lives for a synchronous closure and never across an `.await`. So the
//   other side (or user code calling `alpn_protocol`) always finds it free. A re-entrant access
//   (a rustls callback of the user's that reaches this stream while rustls runs) panics instead
//   of aliasing.
// - `rd` is only used by the read side, `wr` only by the write side. A side's future holds a
//   `&mut` to its state across awaits; `Split`'s caller contract allows at most one future per
//   side at a time and no `&mut Stream` meanwhile, and no `&self` method touches `rd`/`wr`.
// - `io` is used by the read side only through `Split::read_shared` (`SharedReader`) and by the
//   write side only through the write-side `*_shared` methods (`SharedWriter`), each side's calls
//   being sequential: that is `IO`'s own `Split` contract.
// - `coalesce` is a `Cell`: it is copied out, never borrowed.
// The `&mut self` paths reach the same state through `get_mut` or a `&RefCell`/`&UnsafeCell`
// reborrowed from `&mut self`, so nothing else can alias it there.
pub struct Stream<IO, C> {
    pub(crate) io: IO,
    session: RefCell<C>,
    rd: UnsafeCell<ReadState>,
    wr: UnsafeCell<WriteState>,
    /// Write coalescing: `write` only buffers, `flush`/`shutdown` (or a full buffer) send.
    coalesce: Cell<bool>,
}

/// State used only by the read side.
struct ReadState {
    r_buffer: ReadBuffer,
    /// Error found while decrypting already buffered data after some plaintext was returned;
    /// reported by the next read.
    read_err: Option<io::Error>,
}

/// State used only by the write side.
struct WriteState {
    w_buffer: WriteBuffer,
    /// Plaintext gathered by coalesced small writes, encrypted as one record (at most 16 KiB).
    pending: Vec<u8>,
}

/// Run `f` on the session. The borrow ends when the synchronous `f` returns, so it is never held
/// across an `.await` (aliasing rules on [`Stream`]).
///
/// # Panics
///
/// If the session is already borrowed: only a re-entrant call can do that (a rustls callback of
/// the user's that reaches this stream while rustls runs).
#[inline]
fn with_session<C, T>(session: &RefCell<C>, f: impl FnOnce(&mut C) -> T) -> T {
    f(&mut session.borrow_mut())
}

impl<IO: fmt::Debug, C: fmt::Debug> fmt::Debug for Stream<IO, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("io", &self.io)
            .field("session", &self.session)
            .field("coalesce", &self.coalesce.get())
            .finish_non_exhaustive()
    }
}

impl<IO> Stream<IO, ServerConnection> {
    #[inline]
    /// The ALPN protocol negotiated during the handshake, if any.
    pub fn alpn_protocol(&self) -> Option<Vec<u8>> {
        self.session_ref().alpn_protocol().map(|s| s.to_vec())
    }
}

impl<IO> Stream<IO, ClientConnection> {
    #[inline]
    /// The ALPN protocol negotiated during the handshake, if any.
    pub fn alpn_protocol(&self) -> Option<Vec<u8>> {
        self.session_ref().alpn_protocol().map(|s| s.to_vec())
    }
}

impl<IO, C> Stream<IO, C> {
    /// Wrap `io` with an already created (not yet handshaken) rustls session, using the default
    /// buffer sizes and no write coalescing.
    pub fn new(io: IO, session: C) -> Self {
        Self::with_options(io, session, StreamOptions::default())
    }

    pub(crate) fn with_options(io: IO, session: C, opts: StreamOptions) -> Self {
        Self {
            io,
            session: RefCell::new(session),
            rd: UnsafeCell::new(ReadState {
                r_buffer: ReadBuffer::new(opts.read_buffer),
                read_err: None,
            }),
            wr: UnsafeCell::new(WriteState {
                w_buffer: WriteBuffer::new(opts.write_buffer),
                pending: Vec::new(),
            }),
            coalesce: Cell::new(opts.write_coalescing),
        }
    }

    /// Split into the underlying IO and the rustls session. Buffered data is discarded.
    pub fn into_parts(self) -> (IO, C) {
        (self.io, self.session.into_inner())
    }

    /// Enable or disable write coalescing (off by default).
    ///
    /// When enabled, `write`/`writev` only encrypt into memory: small writes are gathered into
    /// records of up to 16 KiB, and bytes reach the socket only when the write staging buffer is
    /// full, or on [`flush`](AsyncWriteRent::flush) / [`shutdown`](AsyncWriteRent::shutdown).
    /// **You must call `flush()`** before waiting for the peer, otherwise data may never be
    /// sent. When disabled, data is on the socket when `write` returns.
    pub fn set_write_coalescing(&mut self, enabled: bool) {
        self.coalesce.set(enabled);
    }

    /// Whether write coalescing is enabled.
    pub fn write_coalescing(&self) -> bool {
        self.coalesce.get()
    }

    /// The session, shared. Free whenever user code runs: the split futures borrow it only
    /// inside synchronous `with_session` calls.
    fn session_ref(&self) -> Ref<'_, C> {
        self.session.borrow()
    }

    /// The read side of the TLS logic over `&mut self.io`.
    fn reader(&mut self) -> Reader<'_, C, &mut IO> {
        Reader {
            st: self.rd.get_mut(),
            session: &self.session,
            io: &mut self.io,
            send_alert: false,
        }
    }

    /// The write side of the TLS logic over `&mut self.io`.
    fn writer(&mut self) -> Writer<'_, C, &mut IO> {
        Writer {
            st: self.wr.get_mut(),
            session: &self.session,
            io: &mut self.io,
            coalesce: self.coalesce.get(),
        }
    }
}

impl<IO: Split, C> Stream<IO, C> {
    /// The read side of the TLS logic through `&self`, for [`Split`].
    ///
    /// # Safety
    ///
    /// Only for the read side of `Split`, under its caller contract: while the returned value
    /// (and the futures of its methods) lives, no other read-side future of this stream exists
    /// and no `&mut Self`.
    unsafe fn shared_reader(&self) -> Reader<'_, C, SharedReader<'_, IO>> {
        Reader {
            // SAFETY: `rd` is only touched by the read side (aliasing rules on `Stream`), and the
            // caller guarantees that this is the only read side alive.
            st: unsafe { &mut *self.rd.get() },
            session: &self.session,
            // SAFETY: same contract, forwarded to `IO`'s read side.
            io: unsafe { SharedReader::new(&self.io) },
            send_alert: false,
        }
    }

    /// The write side of the TLS logic through `&self`, for [`Split`].
    ///
    /// # Safety
    ///
    /// Only for the write side of `Split`, under its caller contract: while the returned value
    /// (and the futures of its methods) lives, no other write-side future of this stream exists
    /// and no `&mut Self`.
    unsafe fn shared_writer(&self) -> Writer<'_, C, SharedWriter<'_, IO>> {
        Writer {
            // SAFETY: `wr` is only touched by the write side (aliasing rules on `Stream`), and
            // the caller guarantees that this is the only write side alive.
            st: unsafe { &mut *self.wr.get() },
            session: &self.session,
            // SAFETY: same contract, forwarded to `IO`'s write side.
            io: unsafe { SharedWriter::new(&self.io) },
            coalesce: self.coalesce.get(),
        }
    }
}

/// `IO`'s read side through `&IO` ([`Split::read_shared`]), as an [`AsyncReadRent`].
struct SharedReader<'a, IO>(&'a IO);

impl<'a, IO: Split> SharedReader<'a, IO> {
    /// # Safety
    ///
    /// While the value lives, the owner only uses `io`'s read side through it, and `Split`'s
    /// caller contract holds for `io`'s read side (no other read-side future, no `&mut IO`).
    unsafe fn new(io: &'a IO) -> Self {
        Self(io)
    }
}

impl<IO: Split> AsyncReadRent for SharedReader<'_, IO> {
    #[inline]
    fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: by `new`'s contract this adapter is `io`'s only read side; its futures borrow
        // it mutably, so they run one at a time, and no `&mut IO` exists meanwhile.
        unsafe { self.0.read_shared(buf) }
    }

    #[inline]
    fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `read`.
        unsafe { self.0.readv_shared(buf) }
    }
}

/// `IO`'s write side through `&IO` ([`Split::write_shared`] etc.), as an [`AsyncWriteRent`].
struct SharedWriter<'a, IO>(&'a IO);

impl<'a, IO: Split> SharedWriter<'a, IO> {
    /// # Safety
    ///
    /// While the value lives, the owner only uses `io`'s write side through it, and `Split`'s
    /// caller contract holds for `io`'s write side (no other write-side future, no `&mut IO`).
    unsafe fn new(io: &'a IO) -> Self {
        Self(io)
    }
}

impl<IO: Split> AsyncWriteRent for SharedWriter<'_, IO> {
    #[inline]
    fn write<T: IoBuf>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: by `new`'s contract this adapter is `io`'s only write side; its futures
        // borrow it mutably, so they run one at a time, and no `&mut IO` exists meanwhile.
        unsafe { self.0.write_shared(buf) }
    }

    #[inline]
    fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: as in `write`.
        unsafe { self.0.writev_shared(buf_vec) }
    }

    #[inline]
    fn flush(&mut self) -> impl Future<Output = io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.flush_shared() }
    }

    #[inline]
    fn shutdown(&mut self) -> impl Future<Output = io::Result<()>> {
        // SAFETY: as in `write`.
        unsafe { self.0.shutdown_shared() }
    }
}

/// The read-side TLS logic: read state, the session (short accesses) and `IO`'s read side `R`
/// (`&mut IO`, or [`SharedReader`] when split). It never writes.
struct Reader<'a, C, R> {
    st: &'a mut ReadState,
    session: &'a RefCell<C>,
    io: R,
    /// Set with an error after which rustls has an alert for the peer: the `&mut` path sends it
    /// through the write side; the split read side leaves it to the write half.
    send_alert: bool,
}

impl<C, SD: SideData, R: AsyncReadRent> Reader<'_, C, R>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    async fn read_io(&mut self) -> io::Result<usize> {
        let n = loop {
            let r_buffer = &mut self.st.r_buffer;
            match with_session(self.session, |s| s.read_tls(r_buffer)) {
                Ok(n) => {
                    break n;
                }
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    self.st.r_buffer.do_io(&mut self.io).await?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        };

        let state = with_session(self.session, |s| {
            s.process_new_packets()
                .map(|state| state.peer_has_closed() && s.is_handshaking())
        });
        match state {
            Ok(true) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "tls handshake alert",
            )),
            Ok(false) => Ok(n),
            Err(err) => {
                // Only the `&mut` path sends the alert: when split, the write half may be in use.
                // The user should manually shut down the stream on error.
                self.send_alert = true;
                Err(io::Error::new(io::ErrorKind::InvalidData, err))
            }
        }
    }

    /// Feed bytes already in the read staging buffer to rustls (no IO) until some plaintext (or
    /// the peer's close) is available. Returns false if nothing more can be had without IO.
    fn read_buffered(&mut self) -> bool {
        let ReadState { r_buffer, read_err } = &mut *self.st;
        with_session(self.session, |s| {
            if s.is_handshaking() {
                return false;
            }
            while r_buffer.has_buffered() {
                match s.read_tls(r_buffer) {
                    Ok(n) if n > 0 => (),
                    _ => return false,
                }
                match s.process_new_packets() {
                    Ok(state) if state.plaintext_bytes_to_read() > 0 || state.peer_has_closed() => {
                        return true
                    }
                    Ok(_) => (),
                    Err(err) => {
                        *read_err = Some(io::Error::new(io::ErrorKind::InvalidData, err));
                        return false;
                    }
                }
            }
            false
        })
    }

    async fn read<T: IoBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        // SAFETY: `buf` owns `bytes_total` writable bytes at `write_ptr` and is not touched
        // through any other path until `set_init` below; rustls only writes into the slice.
        let slice = unsafe { std::slice::from_raw_parts_mut(buf.write_ptr(), buf.bytes_total()) };
        let mut filled = 0;
        loop {
            if filled == 0 {
                if let Some(err) = self.st.read_err.take() {
                    self.send_alert = true;
                    return (Err(err), buf);
                }
            }
            // read from rustls to buffer
            let dst = &mut slice[filled..];
            match with_session(self.session, |s| s.reader().read(dst)) {
                Ok(n) => {
                    filled += n;
                    // Keep filling from records already received, as long as that needs no IO.
                    if n == 0 || filled == slice.len() || !self.read_buffered() {
                        break;
                    }
                    continue;
                }
                // we need more data, read something.
                Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if filled > 0 {
                        break;
                    }
                }
                // The error is sticky in rustls: report it on the next read.
                Err(_) if filled > 0 => break,
                Err(e) => {
                    return (Err(e), buf);
                }
            }

            // now we need data, read something into rustls
            if let Err(e) = self.read_io().await {
                return (Err(e), buf);
            }
        }
        // SAFETY: rustls wrote the first `filled` bytes of the slice.
        unsafe { buf.set_init(filled) };
        (Ok(filled), buf)
    }

    async fn readv<T: IoVecBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        // SAFETY: the raw buffer points into `buf`, which is kept alive (and not otherwise used)
        // until the read through it has finished.
        let n = match unsafe { RawBuf::new_from_iovec_mut(&mut buf) } {
            Some(raw_buf) => self.read(raw_buf).await.0,
            None => Ok(0),
        };
        if let Ok(n) = n {
            // SAFETY: the read initialized `n` bytes of the first iovec.
            unsafe { buf.set_init(n) };
        }
        (n, buf)
    }
}

/// The write-side TLS logic: write state, the session (short accesses) and `IO`'s write side
/// `W` (`&mut IO`, or [`SharedWriter`] when split).
struct Writer<'a, C, W> {
    st: &'a mut WriteState,
    session: &'a RefCell<C>,
    io: W,
    coalesce: bool,
}

impl<C, SD: SideData, W: AsyncWriteRent> Writer<'_, C, W>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    /// Whether rustls has records to send.
    fn wants_write(&self) -> bool {
        with_session(self.session, |s| s.wants_write())
    }

    /// Move queued TLS records from rustls into the write staging buffer, as many as fit.
    fn fill_w_buffer(&mut self) -> io::Result<usize> {
        let w_buffer = &mut self.st.w_buffer;
        with_session(self.session, |s| {
            let mut n = 0;
            while s.wants_write() && w_buffer.available() > 0 {
                match s.write_tls(w_buffer) {
                    Ok(0) => break,
                    Ok(k) => n += k,
                    Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => break,
                    Err(err) => return Err(err),
                }
            }
            Ok(n)
        })
    }

    /// Fill the write staging buffer from rustls, then write it out with one `write_all`.
    /// Returns the number of TLS bytes taken from rustls.
    async fn write_io(&mut self) -> io::Result<usize> {
        let n = self.fill_w_buffer()?;
        self.st.w_buffer.do_io(&mut self.io).await?;
        Ok(n)
    }

    /// Send everything rustls and the staging buffer hold.
    async fn flush_tls(&mut self) -> io::Result<()> {
        while self.wants_write() || !self.st.w_buffer.is_empty() {
            self.write_io().await?;
        }
        Ok(())
    }

    /// How much plaintext can be encrypted so that its records still fit the staging buffer.
    fn plaintext_budget(&self) -> usize {
        let avail = self.st.w_buffer.available();
        let records = avail.div_ceil(MAX_FRAGMENT_LEN + RECORD_OVERHEAD);
        avail.saturating_sub(records * RECORD_OVERHEAD)
    }

    /// Encrypt plaintext from `bufs` into the staging buffer, writing the staging buffer to the
    /// socket only when it has no room. Does not flush at the end. Returns the bytes accepted
    /// (at most about one staging buffer).
    async fn push_plaintext(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let total: usize = bufs.iter().map(|b| b.len()).sum();
        if total == 0 {
            return Ok(0);
        }
        // Make room for at least one record (or all of `bufs` if smaller) without splitting it.
        loop {
            self.fill_w_buffer()?;
            if self.plaintext_budget() >= total.min(MAX_FRAGMENT_LEN) || self.st.w_buffer.is_empty()
            {
                break;
            }
            self.st.w_buffer.do_io(&mut self.io).await?;
        }

        let mut done = 0;
        while done < total {
            let budget = self.plaintext_budget();
            // Do not make a short record just to use the last bytes of the buffer.
            if budget == 0 || (done > 0 && budget < (total - done).min(MAX_FRAGMENT_LEN)) {
                break;
            }
            // Only full records unless this finishes the input.
            let mut take = (total - done).min(budget);
            if take < total - done && take >= MAX_FRAGMENT_LEN {
                take -= take % MAX_FRAGMENT_LEN;
            }
            let k = if bufs.len() == 1 {
                let src = &bufs[0][done..done + take];
                with_session(self.session, |s| s.writer().write(src))?
            } else {
                let limited = sub_slices(bufs, done, take);
                with_session(self.session, |s| s.writer().write_vectored(&limited))?
            };
            if k == 0 {
                break;
            }
            done += k;
            self.fill_w_buffer()?;
        }
        Ok(done)
    }

    /// Encrypt the coalesced plaintext, if any.
    async fn push_pending(&mut self) -> io::Result<()> {
        if self.st.pending.is_empty() {
            return Ok(());
        }
        let mut pending = mem::take(&mut self.st.pending);
        let mut off = 0;
        let res = loop {
            if off == pending.len() {
                break Ok(());
            }
            match self.push_plaintext(&[IoSlice::new(&pending[off..])]).await {
                Ok(0) => break Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => off += n,
                Err(e) => break Err(e),
            }
        };
        pending.clear();
        self.st.pending = pending;
        res
    }

    async fn write_slices(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let total: usize = bufs.iter().map(|b| b.len()).sum();
        if self.coalesce {
            if self.st.pending.len() + total > MAX_FRAGMENT_LEN {
                self.push_pending().await?;
            }
            if total >= MAX_FRAGMENT_LEN {
                // Large write: encrypt directly; it is sent once the staging buffer fills up.
                return self.push_plaintext(bufs).await;
            }
            if self.st.pending.capacity() == 0 {
                self.st.pending.reserve_exact(MAX_FRAGMENT_LEN);
            }
            for b in bufs {
                self.st.pending.extend_from_slice(b);
            }
            return Ok(total);
        }

        self.push_pending().await?;
        let n = self.push_plaintext(bufs).await?;
        self.flush_tls().await?;
        Ok(n)
    }

    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        // SAFETY: `buf` owns `bytes_init` initialized bytes at `read_ptr` and outlives the slice
        // (it is returned after the last use).
        let slice = unsafe { std::slice::from_raw_parts(buf.read_ptr(), buf.bytes_init()) };
        let res = self.write_slices(&[IoSlice::new(slice)]).await;
        (res, buf)
    }

    async fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> BufResult<usize, T> {
        // SAFETY: the memory is owned by `buf_vec`, which outlives this use.
        let slices = unsafe { iovec_slices(&buf_vec) };
        let res = write_all_slices!(self, write_slices, &slices);
        (res, buf_vec)
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.push_pending().await?;
        with_session(self.session, |s| s.writer().flush())?;
        self.flush_tls().await?;
        self.io.flush().await
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.push_pending().await?;
        with_session(self.session, |s| s.send_close_notify());
        self.flush_tls().await?;
        self.io.shutdown().await
    }
}

impl<IO: AsyncReadRent + AsyncWriteRent, C, SD: SideData> Stream<IO, C>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    /// Read TLS bytes into rustls; on a TLS error, send rustls' alert first.
    async fn read_io(&mut self) -> io::Result<usize> {
        let mut reader = self.reader();
        let res = reader.read_io().await;
        if reader.send_alert {
            let _ = self.writer().write_io().await;
        }
        res
    }

    pub(crate) async fn handshake(&mut self) -> io::Result<(usize, usize)> {
        let mut wrlen = 0;
        let mut rdlen = 0;
        let mut eof = false;

        loop {
            while self.session.get_mut().wants_write() && self.session.get_mut().is_handshaking() {
                wrlen += self.writer().write_io().await?;
            }
            while !eof
                && self.session.get_mut().wants_read()
                && self.session.get_mut().is_handshaking()
            {
                let n = self.read_io().await?;
                rdlen += n;
                if n == 0 {
                    eof = true;
                }
            }

            match (eof, self.session.get_mut().is_handshaking()) {
                (true, true) => {
                    let err = io::Error::new(io::ErrorKind::UnexpectedEof, "tls handshake eof");
                    return Err(err);
                }
                (false, true) => (),
                (_, false) => {
                    break;
                }
            };
        }

        // flush buffer
        while self.session.get_mut().wants_write() {
            wrlen += self.writer().write_io().await?;
        }

        Ok((rdlen, wrlen))
    }
}

impl<IO: AsyncReadRent + AsyncWriteRent, C, SD: SideData + 'static> AsyncReadRent for Stream<IO, C>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    async fn read<T: IoBufMut>(&mut self, buf: T) -> BufResult<usize, T> {
        let mut reader = self.reader();
        let (res, buf) = reader.read(buf).await;
        if reader.send_alert {
            let _ = self.writer().write_io().await;
        }
        (res, buf)
    }

    async fn readv<T: IoVecBufMut>(&mut self, mut buf: T) -> BufResult<usize, T> {
        // SAFETY: the raw buffer points into `buf`, which is kept alive (and not otherwise used)
        // until the read through it has finished.
        let n = match unsafe { RawBuf::new_from_iovec_mut(&mut buf) } {
            Some(raw_buf) => self.read(raw_buf).await.0,
            None => Ok(0),
        };
        if let Ok(n) = n {
            // SAFETY: the read initialized `n` bytes of the first iovec.
            unsafe { buf.set_init(n) };
        }
        (n, buf)
    }
}

impl<IO: AsyncReadRent + AsyncWriteRent, C, SD: SideData + 'static> AsyncWriteRent for Stream<IO, C>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    async fn write<T: IoBuf>(&mut self, buf: T) -> BufResult<usize, T> {
        self.writer().write(buf).await
    }

    async fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> BufResult<usize, T> {
        self.writer().writev(buf_vec).await
    }

    async fn flush(&mut self) -> io::Result<()> {
        self.writer().flush().await
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.writer().shutdown().await
    }
}

// SAFETY: aliasing rules on `Stream`. The shared session is a `RefCell` borrowed only inside
// synchronous `with_session` scopes; a read-side future uses only `rd`, the session and `IO`'s
// read side (`SharedReader`), a write-side one only `wr`, the session and `IO`'s write side
// (`SharedWriter`): one per side may interleave. The safe `&self` methods and `Debug` touch only
// the session (`RefCell`), `coalesce` (`Cell`) and `IO`'s own `Debug`. `Stream` is `!Sync`. The
// read side never writes (a TLS error's alert is left to the write half).
unsafe impl<IO: Split, C, SD: SideData + 'static> Split for Stream<IO, C>
where
    C: DerefMut + Deref<Target = ConnectionCommon<SD>>,
{
    async unsafe fn read_shared<T: IoBufMut>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: read side, under `Split`'s caller contract (forwarded by this method's).
        unsafe { self.shared_reader() }.read(buf).await
    }

    async unsafe fn readv_shared<T: IoVecBufMut>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: as in `read_shared`.
        unsafe { self.shared_reader() }.readv(buf).await
    }

    async unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
        // SAFETY: write side, under `Split`'s caller contract (forwarded by this method's).
        unsafe { self.shared_writer() }.write(buf).await
    }

    async unsafe fn writev_shared<T: IoVecBuf>(&self, buf_vec: T) -> BufResult<usize, T> {
        // SAFETY: as in `write_shared`.
        unsafe { self.shared_writer() }.writev(buf_vec).await
    }

    async unsafe fn flush_shared(&self) -> io::Result<()> {
        // SAFETY: as in `write_shared`.
        unsafe { self.shared_writer() }.flush().await
    }

    async unsafe fn shutdown_shared(&self) -> io::Result<()> {
        // SAFETY: as in `write_shared`.
        unsafe { self.shared_writer() }.shutdown().await
    }
}

/// Run under miri (`scripts/check/loom-miri.sh`): both halves of split client and server streams
/// active at once over an in-memory IO, with a pure-Rust test crypto provider.
#[cfg(test)]
mod split_tests;
