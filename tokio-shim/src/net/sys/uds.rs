//! `mio::net::{UnixStream, UnixListener, UnixDatagram}` over std's (see the module docs of
//! `net::sys`). Addresses are std's `std::os::unix::net::SocketAddr`, as in mio 1.x.

use std::io;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::net::{self, SocketAddr};
use std::path::Path;

use socket2::{Domain, SockAddr, SockRef, Socket, Type};

use super::{connect_nonblocking, read_by_ref, std_wrapper, write_by_ref, ACCEPT_FLAGS, BACKLOG};

/// std's Unix address as a `sockaddr_un` for `bind`/`connect`: pathname, abstract name (a leading
/// NUL for socket2), or unnamed (`sun_family` only: `bind` autobinds).
fn to_sockaddr(addr: &SocketAddr) -> io::Result<SockAddr> {
    if let Some(path) = addr.as_pathname() {
        SockAddr::unix(path)
    } else if let Some(name) = addr.as_abstract_name() {
        let mut bytes = Vec::with_capacity(name.len() + 1);
        bytes.push(0);
        bytes.extend_from_slice(name);
        SockAddr::unix(std::ffi::OsStr::from_bytes(&bytes))
    } else {
        SockAddr::unix("")
    }
}

/// The address `accept4(2)` stored, as std's. std has no constructor for an unnamed address (the
/// usual client), so that case asks the accepted socket (`getpeername(2)`, which returns the same).
fn from_sockaddr(addr: &SockAddr, accepted: &net::UnixStream) -> io::Result<SocketAddr> {
    if let Some(path) = addr.as_pathname() {
        SocketAddr::from_pathname(path)
    } else if let Some(name) = addr.as_abstract_namespace() {
        SocketAddr::from_abstract_name(name)
    } else {
        accepted.peer_addr()
    }
}

fn new_socket(ty: Type) -> io::Result<Socket> {
    Socket::new(Domain::UNIX, ty.nonblocking(), None)
}

std_wrapper!(
    /// A non-blocking Unix stream socket (mio's `UnixStream`).
    UnixStream,
    net::UnixStream
);
read_by_ref!(UnixStream);
write_by_ref!(UnixStream);

impl UnixStream {
    /// A non-blocking `connect(2)` to `addr` (mio's `connect_addr`). For Unix sockets it completes
    /// or fails at once (`EAGAIN` when the listener's backlog is full is returned as an error).
    pub(crate) fn connect_addr(addr: &SocketAddr) -> io::Result<UnixStream> {
        let socket = new_socket(Type::STREAM)?;
        connect_nonblocking(&socket, &to_sockaddr(addr)?)?;
        Ok(UnixStream::from_std(socket.into()))
    }

    /// `socketpair(2)` with `SOCK_NONBLOCK | SOCK_CLOEXEC`.
    pub(crate) fn pair() -> io::Result<(UnixStream, UnixStream)> {
        let (a, b) = Socket::pair(Domain::UNIX, Type::STREAM.nonblocking(), None)?;
        Ok((
            UnixStream::from_std(a.into()),
            UnixStream::from_std(b.into()),
        ))
    }
}

std_wrapper!(
    /// A non-blocking Unix listener (mio's `UnixListener`).
    UnixListener,
    net::UnixListener
);

impl UnixListener {
    /// `socket` (non-blocking, close-on-exec), `bind`, `listen(1024)` (mio's `bind_addr`).
    pub(crate) fn bind_addr(addr: &SocketAddr) -> io::Result<UnixListener> {
        let socket = new_socket(Type::STREAM)?;
        socket.bind(&to_sockaddr(addr)?)?;
        socket.listen(BACKLOG)?;
        Ok(UnixListener::from_std(socket.into()))
    }

    /// One `accept4(2)` with `SOCK_NONBLOCK | SOCK_CLOEXEC` (plus `getpeername(2)` for an unnamed
    /// peer, see `from_sockaddr`). `WouldBlock` when no connection is pending.
    pub(crate) fn accept(&self) -> io::Result<(UnixStream, SocketAddr)> {
        let (socket, addr) = SockRef::from(&self.inner).accept4(ACCEPT_FLAGS)?;
        let stream: net::UnixStream = socket.into();
        let addr = from_sockaddr(&addr, &stream)?;
        Ok((UnixStream::from_std(stream), addr))
    }
}

std_wrapper!(
    /// A non-blocking Unix datagram socket (mio's `UnixDatagram`). `send`, `recv`, `send_to`,
    /// `recv_from`, `connect` (never blocks for datagram sockets), `shutdown`, the addresses are
    /// std's through `Deref`.
    UnixDatagram,
    net::UnixDatagram
);

impl UnixDatagram {
    /// `socket` (non-blocking, close-on-exec) and `bind` to `path` (a leading NUL byte names an
    /// abstract address, as socket2's `SockAddr::unix`).
    pub(crate) fn bind<P: AsRef<Path>>(path: P) -> io::Result<UnixDatagram> {
        let socket = new_socket(Type::DGRAM)?;
        socket.bind(&SockAddr::unix(path)?)?;
        Ok(UnixDatagram::from_std(socket.into()))
    }

    /// A socket bound to nothing.
    pub(crate) fn unbound() -> io::Result<UnixDatagram> {
        Ok(UnixDatagram::from_std(new_socket(Type::DGRAM)?.into()))
    }

    /// `socketpair(2)` with `SOCK_NONBLOCK | SOCK_CLOEXEC`.
    pub(crate) fn pair() -> io::Result<(UnixDatagram, UnixDatagram)> {
        let (a, b) = Socket::pair(Domain::UNIX, Type::DGRAM.nonblocking(), None)?;
        Ok((
            UnixDatagram::from_std(a.into()),
            UnixDatagram::from_std(b.into()),
        ))
    }
}
