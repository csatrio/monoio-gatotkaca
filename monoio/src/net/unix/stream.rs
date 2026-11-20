use std::{
    future::Future,
    io::{self},
    os::unix::prelude::{AsRawFd, FromRawFd, IntoRawFd, RawFd},
    path::Path,
};

use super::{
    socket_addr::{local_addr, pair, peer_addr, socket_addr, SocketAddr},
    ucred::UCred,
};
use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    driver::{op::Op, shared_fd::SharedFd},
    io::{
        as_fd::{AsReadFd, AsWriteFd, SharedFdWrapper},
        futures::{ReadvFuture, RecvFuture, SendFuture, WritevFuture},
        operation_canceled, AsyncReadRent, AsyncWriteRent, CancelHandle, CancelableAsyncReadRent,
        CancelableAsyncWriteRent, CancelableSplit, Split,
    },
    net::{flags, new_socket, MsgFlags},
    BufResult,
};

/// UnixStream
pub struct UnixStream {
    pub(super) fd: SharedFd,
}

impl UnixStream {
    pub(crate) fn from_shared_fd(fd: SharedFd) -> Self {
        Self { fd }
    }

    /// Connect UnixStream to a path.
    pub async fn connect<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        let (addr, addr_len) = socket_addr(path.as_ref())?;
        Self::inner_connect(addr, addr_len).await
    }

    /// Connects the socket to an address.
    pub async fn connect_addr(addr: SocketAddr) -> io::Result<Self> {
        let (addr, addr_len) = addr.into_parts();
        Self::inner_connect(addr, addr_len).await
    }

    #[inline(always)]
    async fn inner_connect(
        sockaddr: libc::sockaddr_un,
        socklen: libc::socklen_t,
    ) -> io::Result<Self> {
        let socket = new_socket(libc::AF_UNIX, libc::SOCK_STREAM)?;
        let op = Op::connect_unix(SharedFd::new(socket)?, sockaddr, socklen)?;
        let completion = op.await;
        completion.meta.result?;

        let stream = Self::from_shared_fd(completion.data.fd);
        // getsockopt
        let sys_socket = unsafe { std::os::unix::net::UnixStream::from_raw_fd(stream.fd.raw_fd()) };
        let err = sys_socket.take_error();
        let _ = sys_socket.into_raw_fd();
        if let Some(e) = err? {
            return Err(e);
        }
        Ok(stream)
    }

    /// Put the socket into the runtime's fixed file table, so every op submitted from now on
    /// names the table slot instead of the fd. The fd stays open. See
    /// [`TcpStream::register_fixed`](crate::net::TcpStream::register_fixed).
    pub fn register_fixed(&self) -> io::Result<()> {
        self.fd.register_fixed()
    }

    /// Whether the socket is in the fixed file table.
    ///
    /// The slot belongs to the runtime (ring) that registered it. On another runtime (the
    /// value moved threads, `sync` feature) this is `false` and ops use the fd instead.
    pub fn is_fixed(&self) -> bool {
        self.fd.fixed_slot().is_some()
    }

    /// Creates an unnamed pair of connected sockets.
    ///
    /// Returns two `UnixStream`s which are connected to each other.
    pub fn pair() -> io::Result<(Self, Self)> {
        let (a, b) = pair(libc::SOCK_STREAM)?;
        Ok((Self::from_std(a)?, Self::from_std(b)?))
    }

    /// Sends `buf` with extra `MSG_*` flags, e.g. [`MsgFlags::MORE`] on a response head that a
    /// body follows. `MSG_NOSIGNAL` is always added.
    ///
    /// Like `write`, it may send fewer bytes than `buf` holds.
    pub async fn send_with_flags<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> BufResult<usize, T> {
        flags::send_with_flags(&self.fd, buf, flags).await
    }

    /// Receives into `buf` with `MSG_*` flags, e.g. [`MsgFlags::WAITALL`] to fill the whole
    /// buffer (it still returns less on EOF, an error or a signal).
    pub async fn recv_with_flags<T: IoBufMut>(
        &self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        flags::recv_with_flags(&self.fd, buf, flags, false).await
    }

    /// Like [`recv_with_flags`](Self::recv_with_flags), with `IORING_RECVSEND_POLL_FIRST` set:
    /// the kernel waits for data before it tries the receive. Use it on connections that are
    /// probably idle (keep-alive waits), where the first try would just get `EAGAIN`.
    /// Kernel 5.19+; older kernels reject it with `EINVAL`.
    pub async fn recv_poll_first<T: IoBufMut>(
        &self,
        buf: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        flags::recv_with_flags(&self.fd, buf, flags, true).await
    }

    /// Vectored send through `sendmsg` with `MSG_NOSIGNAL`.
    ///
    /// Unlike `writev` (`IORING_OP_WRITEV`), a reset peer gives `EPIPE`/`ECONNRESET` and never
    /// raises `SIGPIPE`. Pair it with [`IoVecArray`](crate::buf::IoVecArray) to avoid an iovec
    /// allocation per write. It may send fewer bytes than the buffers hold.
    pub async fn send_vectored<T: IoVecBuf>(&self, buf_vec: T) -> BufResult<usize, T> {
        flags::send_vectored_with_flags(&self.fd, buf_vec, MsgFlags::EMPTY).await
    }

    /// [`send_vectored`](Self::send_vectored) with extra `MSG_*` flags.
    pub async fn send_vectored_with_flags<T: IoVecBuf>(
        &self,
        buf_vec: T,
        flags: MsgFlags,
    ) -> BufResult<usize, T> {
        flags::send_vectored_with_flags(&self.fd, buf_vec, flags).await
    }

    // Named op futures (see [`crate::io::futures`]). Each pushes its SQE now and returns an
    // `Unpin`, `'static` future that a struct can store without boxing.

    /// Starts a receive into `buf` and returns it as a named [`RecvFuture`].
    ///
    /// Same SQE and result as [`AsyncReadRent::read`]; the future does not borrow `self`.
    /// Also usable as an op token: drive it with [`RecvFuture::poll_result`].
    #[inline]
    pub fn recv_op<T: IoBufMut>(&self, buf: T) -> RecvFuture<T> {
        RecvFuture::new(Op::recv(self.fd.clone(), buf))
    }

    /// [`recv_with_flags`](Self::recv_with_flags) as a named [`RecvFuture`].
    #[inline]
    pub fn recv_with_flags_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        RecvFuture::new(Op::recv_with(self.fd.clone(), buf, flags.bits(), false))
    }

    /// [`recv_poll_first`](Self::recv_poll_first) as a named [`RecvFuture`].
    #[inline]
    pub fn recv_poll_first_op<T: IoBufMut>(&self, buf: T, flags: MsgFlags) -> RecvFuture<T> {
        RecvFuture::new(Op::recv_with(self.fd.clone(), buf, flags.bits(), true))
    }

    /// Starts a send of `buf` (`MSG_NOSIGNAL`) and returns it as a named [`SendFuture`].
    ///
    /// Same SQE and result as [`AsyncWriteRent::write`]; it may send fewer bytes than `buf`
    /// holds.
    #[inline]
    pub fn send_op<T: IoBuf>(&self, buf: T) -> SendFuture<T> {
        SendFuture::new(Op::send(self.fd.clone(), buf))
    }

    /// [`send_with_flags`](Self::send_with_flags) as a named [`SendFuture`].
    #[inline]
    pub fn send_with_flags_op<T: IoBuf>(&self, buf: T, flags: MsgFlags) -> SendFuture<T> {
        SendFuture::new(Op::send_with_flags(self.fd.clone(), buf, flags.bits()))
    }

    /// Starts a vectored read (`IORING_OP_READV`) and returns it as a named [`ReadvFuture`].
    ///
    /// Same SQE and result as [`AsyncReadRent::readv`].
    #[inline]
    pub fn readv_op<T: IoVecBufMut>(&self, buf_vec: T) -> ReadvFuture<T> {
        ReadvFuture::new(Op::readv(self.fd.clone(), buf_vec))
    }

    /// Starts a vectored write (`IORING_OP_WRITEV`) and returns it as a named
    /// [`WritevFuture`].
    ///
    /// Same SQE and result as [`AsyncWriteRent::writev`].
    #[inline]
    pub fn writev_op<T: IoVecBuf>(&self, buf_vec: T) -> WritevFuture<T> {
        WritevFuture::new(Op::writev(self.fd.clone(), buf_vec))
    }

    /// Returns effective credentials of the process which called `connect` or
    /// `pair`.
    pub fn peer_cred(&self) -> io::Result<UCred> {
        super::ucred::get_peer_cred(self)
    }

    /// Creates new `UnixStream` from a `std::os::unix::net::UnixStream`.
    pub fn from_std(stream: std::os::unix::net::UnixStream) -> io::Result<Self> {
        match SharedFd::new(stream.as_raw_fd()) {
            Ok(shared) => {
                let _ = stream.into_raw_fd();
                Ok(Self::from_shared_fd(shared))
            }
            Err(e) => Err(e),
        }
    }

    /// Returns the socket address of the local half of this connection.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        local_addr(self.as_raw_fd())
    }

    /// Returns the socket address of the remote half of this connection.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        peer_addr(self.as_raw_fd())
    }

    /// See [`TcpStream::ready`](crate::net::TcpStream::ready): wait for any of `interest` (may be
    /// spurious; every waiter is woken; cancel safe). Clear with
    /// [`try_io`](Self::try_io) or [`clear_readiness`](Self::clear_readiness) on `WouldBlock`.
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        self.fd.ready(interest).await
    }

    /// Wait for read readiness: [`ready(Interest::READABLE)`](Self::ready).
    #[inline]
    pub async fn readable(&self) -> io::Result<()> {
        self.fd
            .ready(crate::io::Interest::READABLE)
            .await
            .map(|_| ())
    }

    /// Wait for write readiness: [`ready(Interest::WRITABLE)`](Self::ready).
    #[inline]
    pub async fn writable(&self) -> io::Result<()> {
        self.fd
            .ready(crate::io::Interest::WRITABLE)
            .await
            .map(|_| ())
    }

    /// See [`TcpStream::try_io`](crate::net::TcpStream::try_io).
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.fd.try_io(interest, f)
    }

    /// See [`TcpStream::async_io`](crate::net::TcpStream::async_io).
    #[inline]
    pub async fn async_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.fd.async_io(interest, f).await
    }

    /// See [`TcpStream::poll_read_ready`](crate::net::TcpStream::poll_read_ready): cached
    /// readiness fed by a multishot poll, armed on demand.
    #[inline]
    pub fn poll_read_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.fd.poll_read_ready(cx)
    }

    /// See [`TcpStream::poll_write_ready`](crate::net::TcpStream::poll_write_ready).
    #[inline]
    pub fn poll_write_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.fd.poll_write_ready(cx)
    }

    /// See [`TcpStream::clear_readiness`](crate::net::TcpStream::clear_readiness).
    #[inline]
    pub fn clear_readiness(&self, ready: crate::io::Ready) {
        self.fd.clear_readiness(ready)
    }

    /// [`try_recv`](Self::try_recv) into memory that may be uninitialized, e.g. the unfilled
    /// part of a tokio-style `ReadBuf`: the kernel writes straight into the caller's buffer.
    /// `Ok(n)`: the first `n` bytes of `buf` are initialized. Same `WouldBlock` cases.
    #[inline]
    pub fn try_recv_uninit(&self, buf: &mut [std::mem::MaybeUninit<u8>]) -> io::Result<usize> {
        self.fd.try_recv_uninit(buf)
    }
}

impl AsReadFd for UnixStream {
    #[inline]
    fn as_reader_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl AsWriteFd for UnixStream {
    #[inline]
    fn as_writer_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl IntoRawFd for UnixStream {
    /// Returns the fd without closing it.
    ///
    /// # Panics
    /// Panics while an op dropped in flight still holds the fd (until the runtime reaped its
    /// final completion), and for a direct-only file (no fd).
    /// [`UnixStream::try_into_raw_fd`] gives the stream back instead.
    #[inline]
    fn into_raw_fd(self) -> RawFd {
        self.try_into_raw_fd()
            .unwrap_or_else(|_| panic!("unexpected multiple reference to rawfd"))
    }
}

impl UnixStream {
    /// Takes the fd out without closing it, if nothing else holds it; otherwise gives the stream
    /// back unchanged. Never panics.
    ///
    /// `Ok(fd)` exactly when [`into_raw_fd`](IntoRawFd::into_raw_fd) would succeed: this is the
    /// last handle (no op dropped in flight still holds the file; such an op lets go of it when
    /// the runtime reaps its final completion, usually within a round or two). The readiness
    /// polls are released and a fixed slot leaves its table first, as in `into_raw_fd`, so the
    /// engine never touches the fd again: the caller owns it and must close it. A direct-only file has no fd: `Err`.
    pub fn try_into_raw_fd(self) -> Result<RawFd, Self> {
        self.fd.try_unwrap().map_err(|fd| Self { fd })
    }
}

impl AsRawFd for UnixStream {
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd.raw_fd()
    }
}

impl std::fmt::Debug for UnixStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnixStream").field("fd", &self.fd).finish()
    }
}

// SAFETY: every method only reads `self.fd` (an `Arc`-backed handle whose shared state is in
// cells/atomics) and starts an op or a direct syscall on it. No `&mut UnixStream` and no
// `&mut` into it is ever formed, so a read-side and a write-side future can run interleaved (or
// on two threads when `UnixStream: Sync`), and the `&self` methods stay sound meanwhile.
// Not run under miri: these paths submit io_uring ops (FFI miri cannot execute). The generic
// halves they instantiate are miri-tested in `io::util::split` over a mock stream; the halves of
// this type run concurrently in the native io_uring tests (tcp_split, uds_split, tcp_into_split,
// tls_split).
unsafe impl Split for UnixStream {
    #[inline]
    unsafe fn read_shared<T: IoBufMut>(&self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // Submit the read operation
        self.recv_op(buf)
    }

    #[inline]
    unsafe fn readv_shared<T: IoVecBufMut>(
        &self,
        buf: T,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // Submit the read operation
        self.readv_op(buf)
    }

    #[inline]
    unsafe fn write_shared<T: IoBuf>(&self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // Submit the write operation; with `set_eager_send`, a direct send first.
        if self.fd.eager_send() {
            self.send_eager(buf)
        } else {
            self.send_op(buf)
        }
    }

    #[inline]
    unsafe fn writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
    ) -> impl Future<Output = BufResult<usize, T>> {
        if self.fd.eager_send() {
            crate::driver::op::write::writev_eager(&self.fd, buf_vec)
        } else {
            self.writev_op(buf_vec)
        }
    }

    #[inline]
    async unsafe fn flush_shared(&self) -> std::io::Result<()> {
        // Unix stream does not need flush.
        Ok(())
    }

    unsafe fn shutdown_shared(&self) -> impl Future<Output = std::io::Result<()>> {
        // We could use shutdown op here, which requires kernel 5.11+.
        // However, for simplicity, we just close the socket using direct syscall.
        let fd = self.as_raw_fd();
        async move {
            // SAFETY: `shutdown(2)` takes no memory; on a stale fd it only fails.
            match unsafe { libc::shutdown(fd, libc::SHUT_WR) } {
                -1 => Err(io::Error::last_os_error()),
                _ => Ok(()),
            }
        }
    }
}

// SAFETY: as for `Split`.
unsafe impl CancelableSplit for UnixStream {
    #[inline]
    async unsafe fn cancelable_read_shared<T: IoBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        let fd = self.fd.clone();

        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::recv(fd, buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.result().await
    }

    #[inline]
    async unsafe fn cancelable_readv_shared<T: IoVecBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        let fd = self.fd.clone();

        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::readv(fd, buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.result().await
    }

    #[inline]
    async unsafe fn cancelable_write_shared<T: IoBuf>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        let fd = self.fd.clone();

        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::send(fd, buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.result().await
    }

    #[inline]
    async unsafe fn cancelable_writev_shared<T: IoVecBuf>(
        &self,
        buf_vec: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        let fd = self.fd.clone();

        if c.canceled() {
            return (Err(operation_canceled()), buf_vec);
        }

        let op = match Op::writev(fd.clone(), buf_vec) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.result().await
    }

    #[inline]
    async unsafe fn cancelable_flush_shared(&self, _c: CancelHandle) -> io::Result<()> {
        // Unix stream does not need flush.
        Ok(())
    }

    async unsafe fn cancelable_shutdown_shared(&self, _c: CancelHandle) -> io::Result<()> {
        // We could use shutdown op here, which requires kernel 5.11+.
        // However, for simplicity, we just close the socket using direct syscall.
        let fd = self.as_raw_fd();
        // SAFETY: `shutdown(2)` takes no memory; on a stale fd it only fails.
        match unsafe { libc::shutdown(fd, libc::SHUT_WR) } {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }
}

// The `&mut self` traits forward to the shared methods of `Split`/`CancelableSplit`, whose only
// precondition is the trait's caller contract; `&mut self` is its strongest form.
impl AsyncWriteRent for UnixStream {
    #[inline]
    fn write<T: IoBuf>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.write_shared(buf) }
    }

    #[inline]
    fn writev<T: IoVecBuf>(&mut self, buf_vec: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.writev_shared(buf_vec) }
    }

    #[inline]
    fn flush(&mut self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.flush_shared() }
    }

    #[inline]
    fn shutdown(&mut self) -> impl Future<Output = std::io::Result<()>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.shutdown_shared() }
    }
}

impl CancelableAsyncWriteRent for UnixStream {
    #[inline]
    fn cancelable_write<T: IoBuf>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_write_shared(buf, c) }
    }

    #[inline]
    fn cancelable_writev<T: IoVecBuf>(
        &mut self,
        buf_vec: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_writev_shared(buf_vec, c) }
    }

    #[inline]
    fn cancelable_flush(&mut self, c: CancelHandle) -> impl Future<Output = io::Result<()>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_flush_shared(c) }
    }

    #[inline]
    fn cancelable_shutdown(&mut self, c: CancelHandle) -> impl Future<Output = io::Result<()>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_shutdown_shared(c) }
    }
}

impl AsyncReadRent for UnixStream {
    #[inline]
    fn read<T: IoBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.read_shared(buf) }
    }

    #[inline]
    fn readv<T: IoVecBufMut>(&mut self, buf: T) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.readv_shared(buf) }
    }
}

impl CancelableAsyncReadRent for UnixStream {
    #[inline]
    fn cancelable_read<T: IoBufMut>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_read_shared(buf, c) }
    }

    #[inline]
    fn cancelable_readv<T: IoVecBufMut>(
        &mut self,
        buf: T,
        c: CancelHandle,
    ) -> impl Future<Output = BufResult<usize, T>> {
        // SAFETY: `&mut self` excludes every other future of this stream while this one lives.
        unsafe { self.cancelable_readv_shared(buf, c) }
    }
}
