//! `mio::net::UdpSocket` over std's (see the module docs of `net::sys`).
//!
//! `send`, `recv`, `recv_from`, `peek`, `peek_from` and the socket options are std's (one
//! `send(2)`/`recv(2)`/`recvfrom(2)` each) through `Deref`.

use std::io;
use std::net::{self, SocketAddr};

use socket2::{Domain, SockAddr, Socket, Type};

use super::std_wrapper;

std_wrapper!(
    /// A non-blocking UDP socket (mio's `UdpSocket`).
    UdpSocket,
    net::UdpSocket
);

impl UdpSocket {
    /// `socket` (non-blocking, close-on-exec) and `bind`: mio's `UdpSocket::bind`.
    pub(crate) fn bind(addr: SocketAddr) -> io::Result<UdpSocket> {
        let socket = Socket::new(Domain::for_address(addr), Type::DGRAM.nonblocking(), None)?;
        socket.bind(&SockAddr::from(addr))?;
        Ok(UdpSocket::from_std(socket.into()))
    }

    /// `connect(2)`: sets the default peer (never blocks for UDP).
    pub(crate) fn connect(&self, addr: SocketAddr) -> io::Result<()> {
        self.inner.connect(addr)
    }

    /// One `sendto(2)` (mio's signature: a resolved address, never a lookup).
    pub(crate) fn send_to(&self, buf: &[u8], target: SocketAddr) -> io::Result<usize> {
        self.inner.send_to(buf, target)
    }
}
