//! `mio::net::{TcpStream, TcpListener}` over std's (see the module docs of `net::sys`).

use std::io;
use std::net::{self, SocketAddr};

use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use super::{connect_nonblocking, read_by_ref, std_wrapper, write_by_ref, ACCEPT_FLAGS, BACKLOG};

std_wrapper!(
    /// A non-blocking TCP stream (mio's `TcpStream`).
    TcpStream,
    net::TcpStream
);
read_by_ref!(TcpStream);
write_by_ref!(TcpStream);

impl TcpStream {
    /// A non-blocking `connect(2)` to `addr`: returns at once, maybe with the connection still in
    /// progress (`EINPROGRESS`), as mio's. The caller waits for writability, then reads
    /// `take_error` (an `ECONNREFUSED` shows up there).
    pub(crate) fn connect(addr: SocketAddr) -> io::Result<TcpStream> {
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM.nonblocking(), None)?;
        connect_nonblocking(&socket, &SockAddr::from(addr))?;
        Ok(TcpStream::from_std(socket.into()))
    }
}

std_wrapper!(
    /// A non-blocking TCP listener (mio's `TcpListener`).
    TcpListener,
    net::TcpListener
);

impl TcpListener {
    /// `socket` (non-blocking, close-on-exec), `SO_REUSEADDR`, `bind`, `listen(1024)`: mio's
    /// `TcpListener::bind`.
    pub(crate) fn bind(addr: SocketAddr) -> io::Result<TcpListener> {
        let socket = Socket::new(Domain::for_address(addr), Type::STREAM.nonblocking(), None)?;
        socket.set_reuse_address(true)?;
        socket.bind(&SockAddr::from(addr))?;
        socket.listen(BACKLOG)?;
        Ok(TcpListener::from_std(socket.into()))
    }

    /// One `accept4(2)` with `SOCK_NONBLOCK | SOCK_CLOEXEC`; the peer address is the one the
    /// kernel stored (no extra syscall). `WouldBlock` when no connection is pending.
    pub(crate) fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (socket, addr) = SockRef::from(&self.inner).accept4(ACCEPT_FLAGS)?;
        let addr = addr.as_socket().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "accept returned a non-IP peer address",
            )
        })?;
        Ok((TcpStream::from_std(socket.into()), addr))
    }
}
