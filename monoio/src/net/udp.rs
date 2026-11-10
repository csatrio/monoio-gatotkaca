//! UDP impl.

use std::os::unix::prelude::{AsRawFd, FromRawFd, IntoRawFd};
use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
};

use crate::{
    buf::{IoBuf, IoBufMut},
    driver::{op::Op, shared_fd::SharedFd},
    io::{operation_canceled, CancelHandle, Split},
};

/// A UDP socket.
///
/// After creating a `UdpSocket` by [`bind`](UdpSocket::bind)ing it to a socket address, data can be
/// [sent to] and [received from] any other socket address.
///
/// Although UDP is a connectionless protocol, this implementation provides an interface
/// to set an address where data should be sent and received from. After setting a remote
/// address with [`connect`](UdpSocket::connect), data can be sent to and received from that address with
/// [`send`](UdpSocket::send) and [`recv`](UdpSocket::recv).
#[derive(Debug)]
pub struct UdpSocket {
    fd: SharedFd,
}

/// UdpSocket is safe to split to two parts
unsafe impl Split for UdpSocket {}

impl UdpSocket {
    pub(crate) fn from_shared_fd(fd: SharedFd) -> Self {
        Self { fd }
    }

    /// Creates a UDP socket from the given address.
    pub fn bind<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        let addr = addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::other("empty address"))?;
        let domain = if addr.is_ipv6() {
            socket2::Domain::IPV6
        } else {
            socket2::Domain::IPV4
        };
        let socket =
            socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;

        let addr = socket2::SockAddr::from(addr);
        socket.bind(&addr)?;

        let fd = socket.into_raw_fd();

        Ok(Self::from_shared_fd(SharedFd::new(fd)?))
    }

    /// Like [`bind`](Self::bind) with `SO_REUSEPORT` set first, so several sockets (one per
    /// core) can share the address; the kernel spreads datagrams over them by a hash of the
    /// 4-tuple, or by CPU after [`attach_reuseport_cbpf_cpu`](crate::net::attach_reuseport_cbpf_cpu).
    /// All members must set the option. With port 0 each call gets its own port.
    pub fn bind_reuseport<A: ToSocketAddrs>(addr: A) -> io::Result<Self> {
        let addr = addr
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| io::Error::other("empty address"))?;
        let domain = if addr.is_ipv6() {
            socket2::Domain::IPV6
        } else {
            socket2::Domain::IPV4
        };
        let socket =
            socket2::Socket::new(domain, socket2::Type::DGRAM, Some(socket2::Protocol::UDP))?;
        socket.set_reuse_port(true)?;
        socket.bind(&socket2::SockAddr::from(addr))?;
        let fd = socket.into_raw_fd();
        Ok(Self::from_shared_fd(SharedFd::new(fd)?))
    }

    /// Receives a single datagram message on the socket. On success, returns the number
    /// of bytes read and the origin.
    pub async fn recv_from<T: IoBufMut>(&self, buf: T) -> crate::BufResult<(usize, SocketAddr), T> {
        let op = match Op::recv_msg(self.fd.clone(), buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        op.wait().await
    }

    /// Sends data on the socket to the given address. On success, returns the
    /// number of bytes written.
    pub async fn send_to<T: IoBuf>(
        &self,
        buf: T,
        socket_addr: SocketAddr,
    ) -> crate::BufResult<usize, T> {
        let op = match Op::send_msg(self.fd.clone(), buf, Some(socket_addr)) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        op.wait().await
    }

    /// Returns the socket address of the remote peer this socket was connected to.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        let socket = unsafe { socket2::Socket::from_raw_fd(self.fd.as_raw_fd()) };
        let addr = socket.peer_addr();
        let _ = socket.into_raw_fd();
        addr?
            .as_socket()
            .ok_or_else(|| io::ErrorKind::InvalidInput.into())
    }

    /// Returns the socket address that this socket was created from.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        let socket = unsafe { socket2::Socket::from_raw_fd(self.fd.as_raw_fd()) };
        let addr = socket.local_addr();
        let _ = socket.into_raw_fd();
        addr?
            .as_socket()
            .ok_or_else(|| io::ErrorKind::InvalidInput.into())
    }

    /// Connects this UDP socket to a remote address, allowing the `send` and
    /// `recv` syscalls to be used to send data and also applies filters to only
    /// receive data from the specified address.
    pub async fn connect(&self, socket_addr: SocketAddr) -> io::Result<()> {
        let op = Op::connect(self.fd.clone(), socket_addr, false)?;
        let completion = op.await;
        completion.meta.result?;
        Ok(())
    }

    /// Sends data on the socket to the remote address to which it is connected.
    pub async fn send<T: IoBuf>(&self, buf: T) -> crate::BufResult<usize, T> {
        let op = match Op::send_msg(self.fd.clone(), buf, None) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        op.wait().await
    }

    /// Receives a single datagram message on the socket from the remote address to
    /// which it is connected. On success, returns the number of bytes read.
    pub async fn recv<T: IoBufMut>(&self, buf: T) -> crate::BufResult<usize, T> {
        let op = match Op::recv(self.fd.clone(), buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        op.result().await
    }

    /// Creates new `UdpSocket` from a `std::net::UdpSocket`.
    pub fn from_std(socket: std::net::UdpSocket) -> io::Result<Self> {
        let fd = socket.as_raw_fd();
        match SharedFd::new(fd) {
            Ok(shared) => {
                let _ = socket.into_raw_fd();
                Ok(Self::from_shared_fd(shared))
            }
            Err(e) => Err(e),
        }
    }

    /// Set value for the `SO_REUSEADDR` option on this socket.
    pub fn set_reuse_address(&self, reuse: bool) -> io::Result<()> {
        let socket = unsafe { socket2::Socket::from_raw_fd(self.fd.as_raw_fd()) };
        let r = socket.set_reuse_address(reuse);
        let _ = socket.into_raw_fd();
        r
    }

    /// Set value for the `SO_REUSEPORT` option on this socket.
    pub fn set_reuse_port(&self, reuse: bool) -> io::Result<()> {
        let socket = unsafe { socket2::Socket::from_raw_fd(self.fd.as_raw_fd()) };
        let r = socket.set_reuse_port(reuse);
        let _ = socket.into_raw_fd();
        r
    }

    /// See [`TcpStream::ready`](crate::net::TcpStream::ready): wait for any of `interest` (may be
    /// spurious; every waiter is woken; cancel safe). Clear with
    /// [`try_io`](Self::try_io) or [`clear_readiness`](Self::clear_readiness) on `WouldBlock`;
    /// the ring ops (`recv`, `recv_from`, `send_to`, ...) never clear it.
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
}

impl AsRawFd for UdpSocket {
    fn as_raw_fd(&self) -> std::os::fd::RawFd {
        self.fd.raw_fd()
    }
}

/// Cancelable related methods
impl UdpSocket {
    /// Receives a single datagram message on the socket. On success, returns the number
    /// of bytes read and the origin.
    pub async fn cancelable_recv_from<T: IoBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<(usize, SocketAddr), T> {
        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::recv_msg(self.fd.clone(), buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.wait().await
    }

    /// Sends data on the socket to the given address. On success, returns the
    /// number of bytes written.
    pub async fn cancelable_send_to<T: IoBuf>(
        &self,
        buf: T,
        socket_addr: SocketAddr,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::send_msg(self.fd.clone(), buf, Some(socket_addr)) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.wait().await
    }

    /// Sends data on the socket to the remote address to which it is connected.
    pub async fn cancelable_send<T: IoBuf>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::send_msg(self.fd.clone(), buf, None) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.wait().await
    }

    /// Receives a single datagram message on the socket from the remote address to
    /// which it is connected. On success, returns the number of bytes read.
    pub async fn cancelable_recv<T: IoBufMut>(
        &self,
        buf: T,
        c: CancelHandle,
    ) -> crate::BufResult<usize, T> {
        if c.canceled() {
            return (Err(operation_canceled()), buf);
        }

        let op = match Op::recv(self.fd.clone(), buf) {
            Ok(op) => op,
            Err((e, buf)) => return (Err(e), buf),
        };
        let _guard = c.associate_op(op.op_canceller());
        op.result().await
    }
}
