//! UDP impl.

#[cfg(feature = "udp-zc")]
use std::net::IpAddr;
use std::os::unix::prelude::{AsRawFd, FromRawFd, IntoRawFd};
use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
};

use crate::{
    buf::{IoBuf, IoBufMut},
    driver::{op::Op, shared_fd::SharedFd},
    io::{operation_canceled, CancelHandle},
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

/// Control messages of a [`UdpSocket::send_msg_zc`] (feature `udp-zc`).
///
/// They are copied into the op's pooled `msghdr` (a few dozen bytes; the payload is never
/// copied). The default sends no control messages.
#[cfg(feature = "udp-zc")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UdpCmsg {
    /// `UDP_SEGMENT` (GSO, Linux 4.18+): the kernel splits the payload into datagrams of this
    /// many bytes (the last may be shorter). The kernel caps the segments per send
    /// (`UDP_MAX_SEGMENTS`: 64 on older kernels, 128 on recent ones such as 7.0) and rejects
    /// more with `EINVAL`. `None` sends one datagram.
    pub segment_size: Option<u16>,
    /// The source address (`IP_PKTINFO` `ipi_spec_dst` for IPv4, `IPV6_PKTINFO` for IPv6),
    /// for sockets bound to a wildcard address. `None` lets the kernel pick it. No interface
    /// index is sent (so no IPv6 link-local source), and the kernel ignores an IPv4 source on
    /// a send to a (non-mapped) IPv6 destination.
    pub src_ip: Option<IpAddr>,
    /// The ECN codepoint (the low two bits are used) as `IP_TOS` when the destination is IPv4
    /// or IPv4-mapped IPv6, else `IPV6_TCLASS`. 0 sends no cmsg, so the socket's own TOS or
    /// traffic class applies. A non-zero value replaces the whole TOS / traffic class byte of
    /// these datagrams (DSCP 0, and on IPv4 the priority derived from it), as quinn-udp does.
    pub ecn: u8,
}

#[cfg(feature = "udp-zc")]
impl UdpSocket {
    /// Zero-copy send (`IORING_OP_SENDMSG_ZC`, Linux 6.1+) of the buffers in `bufs` as one
    /// datagram, or as a GSO batch of datagrams with [`UdpCmsg::segment_size`], to `dst`
    /// (`None`: the connected peer), with `MSG_NOSIGNAL`.
    ///
    /// Resolves after the kernel released the buffers (the notification CQE,
    /// `IORING_CQE_F_NOTIF`), with the bytes sent and the buffers. Dropping the future before
    /// it resolved keeps the buffers until the kernel is done with them (and, with
    /// `async-cancel`, asks it to cancel the send). The payload is never copied in user space;
    /// over loopback (and on devices without scatter-gather) the kernel copies anyway.
    ///
    /// Errors come back with the buffers: `EINVAL` from a kernel without `SENDMSG_ZC` or for
    /// a bad segment size, `EOPNOTSUPP` from a socket that cannot do zero-copy.
    ///
    /// When `dst` is `None`, `cmsg.ecn != 0` and `cmsg.src_ip` is `None`, choosing between
    /// `IP_TOS` and `IPV6_TCLASS` costs one `getpeername` call.
    pub async fn send_msg_zc<T: crate::buf::IoVecBuf>(
        &self,
        bufs: T,
        dst: Option<SocketAddr>,
        cmsg: UdpCmsg,
    ) -> crate::BufResult<usize, T> {
        let ctrl = match self.udp_ctrl(dst, cmsg) {
            Ok(ctrl) => ctrl,
            Err(e) => return (Err(e), bufs),
        };
        match Op::send_msg_zc_udp(self.fd.clone(), bufs, dst, &ctrl) {
            Ok(op) => op.result().await,
            Err((e, bufs)) => (Err(e), bufs),
        }
    }

    /// [`send_msg_zc`](Self::send_msg_zc), but the send is pushed to the ring *and submitted to
    /// the kernel* before this method returns, not at the future's first poll: datagrams sent
    /// with it and with direct `sendmsg(2)` calls on the same socket leave in call order (unless
    /// the kernel has to wait for socket buffer space). Costs one `io_uring_enter` per call.
    ///
    /// `Ok` holds a future that borrows nothing (`'static`, so the socket may go first: the op
    /// holds the fd) and resolves after the notification CQE, like `send_msg_zc`, with the
    /// result of the send and the buffers; dropping it keeps the buffers until the kernel
    /// released them. `Err` means that nothing was submitted and hands the buffers back:
    /// outside of a monoio runtime (`ErrorKind::Other`), `EDESTADDRREQ` (see `send_msg_zc`), or
    /// a full submission queue.
    #[allow(clippy::type_complexity)]
    pub fn send_msg_zc_eager<T: crate::buf::IoVecBuf>(
        &self,
        bufs: T,
        dst: Option<SocketAddr>,
        cmsg: UdpCmsg,
    ) -> Result<
        impl std::future::Future<Output = crate::BufResult<usize, T>> + 'static,
        (io::Error, T),
    > {
        if !crate::driver::CURRENT.is_set() {
            return Err((
                io::Error::other("send_msg_zc_eager outside of a monoio runtime"),
                bufs,
            ));
        }
        let ctrl = match self.udp_ctrl(dst, cmsg) {
            Ok(ctrl) => ctrl,
            Err(e) => return Err((e, bufs)),
        };
        let op = Op::send_msg_zc_udp(self.fd.clone(), bufs, dst, &ctrl)?;
        crate::driver::ring::flush_current();
        Ok(op.result())
    }

    /// The control messages of a zero-copy send, resolved to the socket family.
    fn udp_ctrl(
        &self,
        dst: Option<SocketAddr>,
        cmsg: UdpCmsg,
    ) -> io::Result<crate::driver::op::send_zc::UdpCtrl> {
        let ecn = cmsg.ecn & 0b11;
        let tos = if ecn == 0 {
            None
        } else {
            let v4 = match (dst, cmsg.src_ip) {
                (Some(d), _) => is_v4_path(d.ip()),
                (None, Some(ip)) => is_v4_path(ip),
                (None, None) => match self.peer_addr() {
                    Ok(peer) => is_v4_path(peer.ip()),
                    // Not connected: the error the send itself gives without `ecn`.
                    Err(e) if e.raw_os_error() == Some(libc::ENOTCONN) => {
                        return Err(io::Error::from_raw_os_error(libc::EDESTADDRREQ))
                    }
                    Err(e) => return Err(e),
                },
            };
            Some((v4, ecn))
        };
        Ok(crate::driver::op::send_zc::UdpCtrl {
            segment_size: cmsg.segment_size,
            src_ip: cmsg.src_ip,
            tos,
        })
    }
}

/// Whether datagrams to (or from) `ip` take the IPv4 path: an IPv4 or IPv4-mapped IPv6
/// address (a dual-stack socket sends those as IPv4, which reads `IP_TOS`, not `IPV6_TCLASS`).
#[cfg(feature = "udp-zc")]
fn is_v4_path(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(_) => true,
        IpAddr::V6(v6) => v6.to_ipv4_mapped().is_some(),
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
