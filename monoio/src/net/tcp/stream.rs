use std::{
    future::Future,
    io,
    net::{SocketAddr, ToSocketAddrs},
    sync::OnceLock,
    time::Duration,
};

use {
    libc::{AF_INET, AF_INET6, SHUT_WR, SOCK_STREAM},
    std::os::unix::prelude::{AsRawFd, FromRawFd, IntoRawFd, RawFd},
};

use crate::{
    buf::{IoBuf, IoBufMut, IoVecBuf, IoVecBufMut},
    driver::{
        op::Op,
        shared_fd::{direct_only_error, SharedFd},
    },
    io::{
        as_fd::{AsReadFd, AsWriteFd, SharedFdWrapper},
        futures::{ReadvFuture, RecvFuture, SendFuture, WritevFuture},
        operation_canceled, AsyncReadRent, AsyncWriteRent, CancelHandle, CancelableAsyncReadRent,
        CancelableAsyncWriteRent, CancelableSplit, Split,
    },
    net::{flags, MsgFlags},
    BufResult,
};

/// Custom tcp connect options
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct TcpConnectOpts {
    /// TCP fast open.
    pub tcp_fast_open: bool,
}

impl Default for TcpConnectOpts {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl TcpConnectOpts {
    /// Create a default TcpConnectOpts.
    #[inline]
    pub const fn new() -> Self {
        Self {
            tcp_fast_open: false,
        }
    }

    /// Specify FastOpen
    /// Note: This option only works for linux 4.1+
    /// and macos/ios 9.0+.
    /// If it is enabled, the connection will be
    /// established on the first call to write.
    #[must_use]
    #[inline]
    pub fn tcp_fast_open(mut self, fast_open: bool) -> Self {
        self.tcp_fast_open = fast_open;
        self
    }
}
/// TcpStream
pub struct TcpStream {
    pub(super) fd: SharedFd,
    meta: StreamMeta,
}

impl TcpStream {
    pub(crate) fn from_shared_fd(fd: SharedFd) -> Self {
        let meta = StreamMeta::new(&fd);
        #[cfg(feature = "zero-copy")]
        // enable SOCK_ZEROCOPY
        meta.set_zero_copy();

        Self { fd, meta }
    }

    /// Open a TCP connection to a remote host.
    /// Note: This function may block the current thread while resolution is
    /// performed.
    // TODO(chihai): Fix it, maybe spawn_blocking like tokio.
    pub async fn connect<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        // TODO(chihai): loop for all addrs
        let addr = addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::other("empty address"))?;

        Self::connect_addr(addr).await
    }

    /// Establish a connection to the specified `addr`.
    pub async fn connect_addr(addr: SocketAddr) -> io::Result<Self> {
        const DEFAULT_OPTS: TcpConnectOpts = TcpConnectOpts {
            tcp_fast_open: false,
        };
        Self::connect_addr_with_config(addr, &DEFAULT_OPTS).await
    }

    /// Establish a connection to the specified `addr` with given config.
    pub async fn connect_addr_with_config(
        addr: SocketAddr,
        opts: &TcpConnectOpts,
    ) -> io::Result<Self> {
        let domain = match addr {
            SocketAddr::V4(_) => AF_INET,
            SocketAddr::V6(_) => AF_INET6,
        };
        let socket = crate::net::new_socket(domain, SOCK_STREAM)?;
        #[allow(unused_mut)]
        let mut tfo = opts.tcp_fast_open;

        if tfo {
            super::tfo::try_set_tcp_fastopen_connect(&socket);
        }
        let completion = Op::connect(SharedFd::new(socket)?, addr, tfo)?.await;
        completion.meta.result?;

        let stream = TcpStream::from_shared_fd(completion.data.fd);
        Ok(stream)
    }

    /// Return the local address that this stream is bound to.
    #[inline]
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.meta.local_addr()
    }

    /// Return the remote address that this stream is connected to.
    #[inline]
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.meta.peer_addr()
    }

    /// Get the value of the `TCP_NODELAY` option on this socket.
    ///
    /// `Unsupported` on a direct-only stream ([`is_direct`](Self::is_direct)): the kernel's
    /// ring `getsockopt` only knows `SOL_SOCKET` options (see
    /// [`get_sockopt`](Self::get_sockopt)).
    #[inline]
    pub fn nodelay(&self) -> io::Result<bool> {
        self.meta.no_delay()
    }

    /// Set the value of the `TCP_NODELAY` option on this socket.
    ///
    /// `Unsupported` on a direct-only stream ([`is_direct`](Self::is_direct)), which has no
    /// fd for the syscall: use [`set_nodelay_async`](Self::set_nodelay_async) there.
    #[inline]
    pub fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        self.meta.set_no_delay(nodelay)
    }

    /// Set the value of the `SO_KEEPALIVE` option on this socket.
    ///
    /// `Unsupported` on a direct-only stream ([`is_direct`](Self::is_direct)): use
    /// [`set_tcp_keepalive_async`](Self::set_tcp_keepalive_async) there.
    #[inline]
    pub fn set_tcp_keepalive(
        &self,
        time: Option<Duration>,
        interval: Option<Duration>,
        retries: Option<u32>,
    ) -> io::Result<()> {
        self.meta.set_tcp_keepalive(time, interval, retries)
    }

    /// Creates new `TcpStream` from a `std::net::TcpStream`.
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<Self> {
        let fd = stream.as_raw_fd();
        match SharedFd::new(fd) {
            Ok(shared) => {
                let _ = stream.into_raw_fd();
                Ok(Self::from_shared_fd(shared))
            }
            Err(e) => Err(e),
        }
    }

    /// A direct-only stream (from [`TcpListener::accept_direct`]) with its peer address.
    pub(crate) fn from_direct(fd: SharedFd, peer: Option<SocketAddr>) -> Self {
        let stream = Self::from_shared_fd(fd);
        if let Some(peer) = peer {
            let _ = stream.meta.peer_addr.set(peer);
        }
        stream
    }

    /// Put the socket into the runtime's fixed file table
    /// ([`RuntimeBuilder::with_fixed_files`](crate::RuntimeBuilder::with_fixed_files)): every
    /// op submitted from now on names the table slot (`IOSQE_FIXED_FILE`) instead of the fd,
    /// which saves the kernel a file lookup and an atomic refcount pair per op.
    ///
    /// The fd stays open, so everything that needs it ([`as_raw_fd`](AsRawFd::as_raw_fd),
    /// [`set_nodelay`](Self::set_nodelay), [`peer_addr`](Self::peer_addr), ...) keeps working.
    /// Dropping the stream closes the slot and the fd; the slot is reused once that close
    /// completed. A no-op if the stream already has a slot.
    ///
    /// Fails with `Unsupported` if the ring has no fixed file table and with `ENFILE` if the
    /// table is full. The slot belongs to the current thread's ring: keep using the stream on
    /// that runtime.
    pub fn register_fixed(&self) -> io::Result<()> {
        self.fd.register_fixed()
    }

    /// Whether the socket is in the fixed file table (registered with
    /// [`register_fixed`](Self::register_fixed), or accepted with
    /// [`TcpListener::accept_direct`]).
    ///
    /// [`TcpListener::accept_direct`]: crate::net::TcpListener::accept_direct
    ///
    /// The slot belongs to the runtime (ring) that registered it. On another runtime (the
    /// value moved threads, `sync` feature) this is `false` and ops use the fd instead.
    pub fn is_fixed(&self) -> bool {
        self.fd.fixed_slot().is_some()
    }

    /// The socket's slot in the fixed file table, for SQEs built by hand with
    /// [`types::Fixed`](crate::uring::types::Fixed). `None` if it has none.
    ///
    /// The slot belongs to the runtime (ring) that registered it. On another runtime (the
    /// value moved threads, `sync` feature) this is ``None`` and ops use the fd instead.
    pub fn fixed_slot(&self) -> Option<u32> {
        self.fd.fixed_slot()
    }

    /// Whether the socket exists only in the fixed file table, with no fd (accepted with
    /// [`TcpListener::accept_direct`] or
    /// [`accept_multi_direct`](crate::net::TcpListener::accept_multi_direct)).
    ///
    /// Such a stream supports all the IO ops, [`shutdown`](AsyncWriteRent::shutdown) and
    /// [`shutdown_with`](Self::shutdown_with) (as `IORING_OP_SHUTDOWN`), and socket options
    /// through the ring (Linux 6.7+): [`set_sockopt`](Self::set_sockopt),
    /// [`set_nodelay_async`](Self::set_nodelay_async),
    /// [`set_tcp_keepalive_async`](Self::set_tcp_keepalive_async), and
    /// [`get_sockopt`](Self::get_sockopt) for `SOL_SOCKET` options. Everything that needs an
    /// fd fails with `Unsupported` instead: [`local_addr`](Self::local_addr), the synchronous
    /// option calls ([`nodelay`](Self::nodelay), [`set_nodelay`](Self::set_nodelay),
    /// [`set_tcp_keepalive`](Self::set_tcp_keepalive): a synchronous call cannot wait for a
    /// ring completion; options set on the listener are inherited instead), and
    /// [`peer_addr`](Self::peer_addr) unless the accept reported it.
    /// [`as_raw_fd`](AsRawFd::as_raw_fd) returns `-1`,
    /// [`into_raw_fd`](IntoRawFd::into_raw_fd) panics and
    /// [`try_into_raw_fd`](Self::try_into_raw_fd) gives the stream back.
    ///
    /// A direct-only value is bound to the runtime (ring) that made it: moved to another runtime
    /// (`sync` feature) its ops fail with `EBADF` there, as it has no fd to fall back on.
    ///
    /// [`TcpListener::accept_direct`]: crate::net::TcpListener::accept_direct
    pub fn is_direct(&self) -> bool {
        self.fd.is_direct()
    }

    /// Takes the fd out without closing it, if nothing else holds it; otherwise gives the stream
    /// back unchanged. Never panics.
    ///
    /// `Ok(fd)` exactly when [`into_raw_fd`](IntoRawFd::into_raw_fd) would succeed: this is the
    /// last handle (no op dropped in flight still holds the file; such an op lets go of it when
    /// the runtime reaps its final completion, usually within a round or two). The
    /// readiness polls are released and a fixed slot leaves its table first, as in
    /// `into_raw_fd`, so the engine never touches the fd again: the caller owns it and must close
    /// it. A direct-only stream ([`is_direct`](Self::is_direct)) has no fd: `Err`.
    pub fn try_into_raw_fd(self) -> Result<RawFd, Self> {
        let TcpStream { fd, meta } = self;
        match fd.try_unwrap() {
            // `meta`'s socket only borrows the fd: its drop gives it up without closing.
            Ok(raw) => Ok(raw),
            Err(fd) => Err(TcpStream { fd, meta }),
        }
    }

    /// Wait until the socket is ready for any of `interest` and return the set bits (tokio's
    /// `ready`): some of [`READABLE`], [`READ_CLOSED`], [`WRITABLE`], [`WRITE_CLOSED`],
    /// [`ERROR`].
    ///
    /// - Readiness is a hint and may be spurious: make the syscall, and on `WouldBlock` clear
    ///   what you saw ([`try_io`](Self::try_io), [`try_recv`](Self::try_recv),
    ///   [`try_recv_uninit`](Self::try_recv_uninit), [`try_send`](Self::try_send) and
    ///   [`try_send_vectored`](Self::try_send_vectored) do it; a raw syscall must be followed
    ///   by [`clear_readiness`](Self::clear_readiness)). Until then `ready` returns at once;
    ///   ring ops (`read`, `recv_op`, ...) never clear it.
    /// - It waits for the kernel: on a fresh socket `readable()` waits for data (the
    ///   optimistic initial bits of [`poll_read_ready`](Self::poll_read_ready) do not count).
    /// - Every concurrent waiter is woken by an event (unlike `poll_read_ready` /
    ///   `poll_write_ready`, where the last poller wins).
    /// - Cancel safe: dropping the future (e.g. losing a `select!`) only removes its waker;
    ///   the socket's multishot `POLL_ADD` stays armed and no event is lost.
    ///
    /// [`READABLE`]: crate::io::Ready::READABLE
    /// [`READ_CLOSED`]: crate::io::Ready::READ_CLOSED
    /// [`WRITABLE`]: crate::io::Ready::WRITABLE
    /// [`WRITE_CLOSED`]: crate::io::Ready::WRITE_CLOSED
    /// [`ERROR`]: crate::io::Ready::ERROR
    #[inline]
    pub async fn ready(&self, interest: crate::io::Interest) -> io::Result<crate::io::Ready> {
        self.fd.ready(interest).await
    }

    /// Wait for read readiness: [`ready(Interest::READABLE)`](Self::ready) (read closed and
    /// errors count too). Same rules: spurious wakeups possible, every waiter woken, cancel
    /// safe.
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

    /// One IO attempt guarded by the cached readiness (tokio's `try_io`): `WouldBlock`
    /// without calling `f` if no bit of `interest` is set; otherwise `f()` (a direct
    /// non-blocking syscall on [`as_raw_fd`](AsRawFd::as_raw_fd)), and if it returns
    /// `WouldBlock` the readiness seen is cleared, so the next [`ready`](Self::ready) waits.
    /// An event that arrived meanwhile is not cleared.
    #[inline]
    pub fn try_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnOnce() -> io::Result<R>,
    ) -> io::Result<R> {
        self.fd.try_io(interest, f)
    }

    /// Wait for `interest`, call `f`, and on `WouldBlock` clear and wait again (tokio's
    /// `async_io`). Cancel safe as long as `f` is.
    #[inline]
    pub async fn async_io<R>(
        &self,
        interest: crate::io::Interest,
        f: impl FnMut() -> io::Result<R>,
    ) -> io::Result<R> {
        self.fd.async_io(interest, f).await
    }

    /// Poll the read readiness of the socket: the readiness mode under borrowed-buffer IO.
    ///
    /// `Ready(Ok(r))` with `r` holding some of [`READABLE`], [`READ_CLOSED`], [`ERROR`]: make
    /// the syscall now ([`try_recv_uninit`](Self::try_recv_uninit),
    /// [`try_recv`](Self::try_recv)). On `WouldBlock` from those calls the readiness is cleared
    /// by the call itself, so just poll again; [`clear_readiness(r)`](Self::clear_readiness) is
    /// only needed after a `WouldBlock` from a syscall you make on the raw fd yourself.
    /// `Pending`: the task is woken by the next event. Readiness is a hint and can be spurious,
    /// as in tokio.
    ///
    /// How it works: the readiness is cached per socket (shared by the split halves). It starts
    /// as readable and writable, so the first syscall is tried at once. Once a direction's bits
    /// are cleared, polling it arms one multishot `IORING_OP_POLL_ADD` (Linux 5.13+;
    /// single-shot and re-armed on older kernels) that stays armed for the life of the socket:
    /// no SQE per wait, and dropping the poller at any point is sound (no op ever holds the
    /// caller's buffer). One waker per direction: a reader and a writer can wait at once; two
    /// tasks polling the same direction are last-poller-wins. Do not mix with ring receives
    /// (`read`, `recv_op`, ...) on the same socket: `try_recv` returns `WouldBlock` while one is
    /// in flight, and that `WouldBlock` does not clear the readiness (it says nothing about the
    /// socket), so polling again returns at once.
    ///
    /// Must be polled on the runtime thread that owns the socket.
    ///
    /// [`READABLE`]: crate::io::Ready::READABLE
    /// [`READ_CLOSED`]: crate::io::Ready::READ_CLOSED
    /// [`ERROR`]: crate::io::Ready::ERROR
    #[inline]
    pub fn poll_read_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.fd.poll_read_ready(cx)
    }

    /// The write twin of [`poll_read_ready`](Self::poll_read_ready): `Ready` with some of
    /// [`WRITABLE`], [`WRITE_CLOSED`], [`ERROR`]; then [`try_send`](Self::try_send) /
    /// [`try_send_vectored`](Self::try_send_vectored). On `WouldBlock` from those calls the
    /// readiness is cleared by the call itself, so just poll again;
    /// [`clear_readiness(r)`](Self::clear_readiness) is only needed after a `WouldBlock` from a
    /// syscall you make on the raw fd yourself. As for reads, a `WouldBlock` because a ring send
    /// is in flight does not clear it.
    ///
    /// [`WRITABLE`]: crate::io::Ready::WRITABLE
    /// [`WRITE_CLOSED`]: crate::io::Ready::WRITE_CLOSED
    /// [`ERROR`]: crate::io::Ready::ERROR
    #[inline]
    pub fn poll_write_ready(
        &self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<crate::io::Ready>> {
        self.fd.poll_write_ready(cx)
    }

    /// Clear readiness returned by [`poll_read_ready`](Self::poll_read_ready) /
    /// [`poll_write_ready`](Self::poll_write_ready) after the syscall said `WouldBlock`. The
    /// crate's `try_recv`, `try_recv_uninit`, `try_send` and `try_send_vectored` already do this
    /// on `WouldBlock`; call it after your own syscall. The closed bits (`READ_CLOSED`,
    /// `WRITE_CLOSED`) are sticky and stay set.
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

    /// Attempts a zero-copy write using `IORING_OP_SEND_ZC` (Linux 6.0+).
    ///
    /// When supported by the kernel, NIC and socket configuration, the kernel
    /// may pin the userspace buffer and DMA directly from it, avoiding a copy
    /// into the socket buffer. The buffer is then held until the kernel
    /// signals it is safe to release via a notification CQE.
    ///
    /// In practice, `SEND_ZC` is best-effort: it may fall back to a regular
    /// send (with copying) or fail with errors such as `EOPNOTSUPP` or
    /// `EINVAL`. Callers should treat this like a normal write and must not
    /// assume that a successful call always performed true zero-copy.
    ///
    /// This is most effective for large writes (e.g. 10KB+).
    pub async fn write_zc<T: IoBuf>(&self, buf: T) -> BufResult<usize, T> {
        let op = match Op::send_zc(self.fd.clone(), buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        op.result().await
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
}

impl AsReadFd for TcpStream {
    #[inline]
    fn as_reader_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl AsWriteFd for TcpStream {
    #[inline]
    fn as_writer_fd(&mut self) -> &SharedFdWrapper {
        SharedFdWrapper::new(&self.fd)
    }
}

impl IntoRawFd for TcpStream {
    /// Returns the fd without closing it. A registered stream leaves the fixed file table.
    ///
    /// # Panics
    /// Panics if the stream is direct-only ([`is_direct`](TcpStream::is_direct)): it has no fd;
    /// and while an op dropped in flight still holds the fd (until the runtime reaped its final
    /// completion). [`TcpStream::try_into_raw_fd`] gives the stream back in both cases instead.
    #[inline]
    fn into_raw_fd(self) -> RawFd {
        assert!(!self.fd.is_direct(), "a direct-only TcpStream has no fd");
        self.try_into_raw_fd()
            .unwrap_or_else(|_| panic!("unexpected multiple reference to rawfd"))
    }
}
impl AsRawFd for TcpStream {
    /// The socket's fd; `-1` for a direct-only stream ([`is_direct`](TcpStream::is_direct)).
    #[inline]
    fn as_raw_fd(&self) -> RawFd {
        self.fd.raw_fd()
    }
}

impl std::fmt::Debug for TcpStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpStream").field("fd", &self.fd).finish()
    }
}

// SAFETY: every method only reads `self.fd` (an `Arc`-backed handle whose shared state is in
// cells/atomics) and starts an op or a direct syscall on it; `meta` is only read (its address
// caches are `OnceLock`s). No `&mut TcpStream` and no `&mut` into it is ever formed, so a
// read-side and a write-side future can run interleaved (or on two threads when
// `TcpStream: Sync`), and the `&self` methods stay sound meanwhile.
// Not run under miri: these paths submit io_uring ops (FFI miri cannot execute). The generic
// halves they instantiate are miri-tested in `io::util::split` over a mock stream; the halves of
// this type run concurrently in the native io_uring tests (tcp_split, uds_split, tcp_into_split,
// tls_split).
unsafe impl Split for TcpStream {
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
    unsafe fn flush_shared(&self) -> impl Future<Output = std::io::Result<()>> {
        // Tcp stream does not need flush.
        std::future::ready(Ok(()))
    }

    unsafe fn shutdown_shared(&self) -> impl Future<Output = std::io::Result<()>> {
        shutdown_write(&self.fd)
    }
}

// SAFETY: as for `Split`.
unsafe impl CancelableSplit for TcpStream {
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
        // Tcp stream does not need flush.
        Ok(())
    }

    unsafe fn cancelable_shutdown_shared(
        &self,
        _c: CancelHandle,
    ) -> impl Future<Output = io::Result<()>> {
        shutdown_write(&self.fd)
    }
}

// The `&mut self` traits forward to the shared methods of `Split`/`CancelableSplit`, whose only
// precondition is the trait's caller contract; `&mut self` is its strongest form.
impl AsyncWriteRent for TcpStream {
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

impl CancelableAsyncWriteRent for TcpStream {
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

impl AsyncReadRent for TcpStream {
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

impl CancelableAsyncReadRent for TcpStream {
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

/// `shutdown(SHUT_WR)`: a direct syscall (no op needed), or `IORING_OP_SHUTDOWN` (5.11+) for a
/// direct-only socket, which has no fd.
fn shutdown_write(fd: &SharedFd) -> impl Future<Output = io::Result<()>> {
    crate::driver::op::shutdown::shutdown(fd, SHUT_WR)
}

struct StreamMeta {
    // `None` for a direct-only socket (no fd).
    socket: Option<socket2::Socket>,
    // The addresses, read once (`Sync`: any thread may ask).
    local_addr: OnceLock<SocketAddr>,
    peer_addr: OnceLock<SocketAddr>,
}

impl StreamMeta {
    fn new(fd: &SharedFd) -> Self {
        Self {
            // SAFETY: the socket only borrows the fd, `Drop` gives it back without closing it.
            socket: (!fd.is_direct()).then(|| unsafe { socket2::Socket::from_raw_fd(fd.raw_fd()) }),
            local_addr: OnceLock::new(),
            peer_addr: OnceLock::new(),
        }
    }

    fn socket(&self) -> io::Result<&socket2::Socket> {
        self.socket.as_ref().ok_or_else(direct_only_error)
    }

    /// The socket for a synchronous option call. A direct-only socket has none; the error
    /// names the async calls that work there.
    fn option_socket(&self) -> io::Result<&socket2::Socket> {
        self.socket
            .as_ref()
            .ok_or_else(super::sockctl::direct_only_option_error)
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        if let Some(addr) = self.local_addr.get() {
            return Ok(*addr);
        }

        let ret = self
            .socket()?
            .local_addr()
            .map(|addr| addr.as_socket().expect("tcp socket is expected"));
        if let Ok(addr) = ret {
            let _ = self.local_addr.set(addr);
        }
        ret
    }

    fn peer_addr(&self) -> io::Result<SocketAddr> {
        if let Some(addr) = self.peer_addr.get() {
            return Ok(*addr);
        }

        let ret = self
            .socket()?
            .peer_addr()
            .map(|addr| addr.as_socket().expect("tcp socket is expected"));
        if let Ok(addr) = ret {
            let _ = self.peer_addr.set(addr);
        }
        ret
    }

    fn no_delay(&self) -> io::Result<bool> {
        self.option_socket()?.tcp_nodelay()
    }

    fn set_no_delay(&self, no_delay: bool) -> io::Result<()> {
        self.option_socket()?.set_tcp_nodelay(no_delay)
    }

    #[allow(unused_variables)]
    fn set_tcp_keepalive(
        &self,
        time: Option<Duration>,
        interval: Option<Duration>,
        retries: Option<u32>,
    ) -> io::Result<()> {
        let mut t = socket2::TcpKeepalive::new();
        if let Some(time) = time {
            t = t.with_time(time)
        }
        if let Some(interval) = interval {
            t = t.with_interval(interval)
        }
        if let Some(retries) = retries {
            t = t.with_retries(retries)
        }
        self.option_socket()?.set_tcp_keepalive(&t)
    }

    #[cfg(feature = "zero-copy")]
    fn set_zero_copy(&self) {
        let Some(socket) = self.socket.as_ref() else {
            return;
        };
        unsafe {
            let fd = socket.as_raw_fd();
            let v: libc::c_int = 1;
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                libc::SO_ZEROCOPY,
                &v as *const _ as *const _,
                std::mem::size_of::<libc::c_int>() as _,
            );
        }
    }
}

impl Drop for StreamMeta {
    fn drop(&mut self) {
        if let Some(socket) = self.socket.take() {
            let _ = socket.into_raw_fd();
        }
    }
}
