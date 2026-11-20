//! The shim's replacement for the parts of `mio` 1.x the vendored `net` code uses (shim code; `mio`
//! itself is banned from the tree).
//!
//! The vendored files name these types through `use crate::net::sys as mio;` (marked `gk:`), so
//! `mio::net::TcpStream`, `mio::unix::pipe::Sender`, … keep their upstream spelling. Each type is a
//! thin wrapper over the std socket (or a `File` for pipes) with mio's constructors and the
//! `Read`/`Write` impls on `&T` that `PollEvented` and the `try_*` methods drive; everything else
//! (`local_addr`, `set_ttl`, `peek`, `recv_from`, …) is std's method through `Deref`, exactly the
//! syscall mio would make.
//!
//! Rules (they are what makes borrowed-buffer IO sound over io_uring readiness):
//! - every fd is `O_NONBLOCK | O_CLOEXEC` from its creation: `socket(2)`/`socketpair(2)` with
//!   `SOCK_NONBLOCK | SOCK_CLOEXEC` (socket2 adds `SOCK_CLOEXEC`), `accept4(2)` with both flags,
//!   `pipe2(2)` with `O_NONBLOCK | O_CLOEXEC`. `from_std`/`from_raw_fd` take the fd as it is (as
//!   mio; tokio's `from_std` debug-asserts non-blocking mode);
//! - `Read for &T` is exactly one `recv(2)` (sockets) or `read(2)` (pipes) into the given slice,
//!   which may be uninitialized memory viewed as `[u8]`: the kernel only stores into it, nothing
//!   reads it (std's `read` for these types goes through `BorrowedBuf`, never reading the slice);
//! - `Write for &T`: `write` is one `send(2)` with `MSG_NOSIGNAL` (sockets) or `write(2)` (pipes),
//!   `write_vectored` exactly one `writev(2)` over the caller's slices (std clamps the count to
//!   `IOV_MAX`): no flattening, no copy;
//! - no io_uring op anywhere: every data syscall is a direct non-blocking syscall made by the
//!   polling task; readiness comes only from `PollEvented` (engine multishot `POLL_ADD`, which
//!   holds no buffer).

#![cfg_attr(not(feature = "net"), allow(dead_code))]

use std::io;

pub(crate) mod pipe;
mod tcp;
mod udp;
mod uds;

/// `mio::net`.
pub(crate) mod net {
    pub(crate) use super::tcp::{TcpListener, TcpStream};
    pub(crate) use super::udp::UdpSocket;
    pub(crate) use super::uds::{UnixDatagram, UnixListener, UnixStream};
}

/// `mio::unix`.
pub(crate) mod unix {
    pub(crate) use super::pipe;
}

/// `connect(2)` on a non-blocking socket: `EINPROGRESS` means the connection is being made (the
/// caller waits for writability and reads `SO_ERROR`), as mio's `connect`.
fn connect_nonblocking(socket: &socket2::Socket, addr: &socket2::SockAddr) -> io::Result<()> {
    match socket.connect(addr) {
        Err(e) if e.raw_os_error() != Some(libc::EINPROGRESS) => Err(e),
        _ => Ok(()),
    }
}

/// `SOCK_NONBLOCK | SOCK_CLOEXEC`, for `accept4(2)`.
const ACCEPT_FLAGS: libc::c_int = libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC;

/// mio's listen backlog.
const BACKLOG: libc::c_int = 1024;

/// The wrapper boilerplate shared by every type: the std value inside, `Deref` to it, the fd
/// traits, `Debug`, mio's `from_std` and `try_io`.
macro_rules! std_wrapper {
    ($(#[$m:meta])* $name:ident, $std:ty) => {
        $(#[$m])*
        pub(crate) struct $name {
            inner: $std,
        }

        impl $name {
            /// Wrap a std value; its fd must already be in non-blocking mode (as mio).
            pub(crate) fn from_std(inner: $std) -> Self {
                Self { inner }
            }

            /// mio's `try_io`: call `f` (on Unix mio adds nothing around it).
            pub(crate) fn try_io<F, T>(&self, f: F) -> std::io::Result<T>
            where
                F: FnOnce() -> std::io::Result<T>,
            {
                f()
            }
        }

        impl std::ops::Deref for $name {
            type Target = $std;

            fn deref(&self) -> &$std {
                &self.inner
            }
        }

        impl std::os::fd::AsRawFd for $name {
            fn as_raw_fd(&self) -> std::os::fd::RawFd {
                self.inner.as_raw_fd()
            }
        }

        impl std::os::fd::AsFd for $name {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.inner.as_fd()
            }
        }

        impl std::os::fd::IntoRawFd for $name {
            fn into_raw_fd(self) -> std::os::fd::RawFd {
                self.inner.into_raw_fd()
            }
        }

        impl std::os::fd::FromRawFd for $name {
            /// # Safety
            ///
            /// `fd` must be an open, owned fd of the right kind, in non-blocking mode.
            unsafe fn from_raw_fd(fd: std::os::fd::RawFd) -> Self {
                // SAFETY: forwarded to the caller.
                Self::from_std(unsafe { <$std>::from_raw_fd(fd) })
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.inner.fmt(f)
            }
        }
    };
}
use std_wrapper;

/// `impl Read for &T` forwarding to the std value's: one `recv(2)`/`read(2)` (see the module docs).
macro_rules! read_by_ref {
    ($name:ident) => {
        impl std::io::Read for &$name {
            /// One `recv(2)`/`read(2)` into `buf` (never read from).
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                std::io::Read::read(&mut &self.inner, buf)
            }

            /// One `readv(2)`.
            fn read_vectored(
                &mut self,
                bufs: &mut [std::io::IoSliceMut<'_>],
            ) -> std::io::Result<usize> {
                std::io::Read::read_vectored(&mut &self.inner, bufs)
            }
        }
    };
}
use read_by_ref;

/// `impl Write for &T` forwarding to the std value's: one `send(2)`/`write(2)`, one `writev(2)`
/// (see the module docs).
macro_rules! write_by_ref {
    ($name:ident) => {
        impl std::io::Write for &$name {
            /// One `send(2)` (`MSG_NOSIGNAL`) / `write(2)`.
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                std::io::Write::write(&mut &self.inner, buf)
            }

            /// One `writev(2)` over the caller's slices.
            fn write_vectored(&mut self, bufs: &[std::io::IoSlice<'_>]) -> std::io::Result<usize> {
                std::io::Write::write_vectored(&mut &self.inner, bufs)
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
    };
}
use write_by_ref;

#[cfg(test)]
mod tests {
    use std::io::{IoSlice, Read, Write};
    use std::net::SocketAddr;
    use std::os::fd::{AsRawFd, RawFd};

    use super::net::{TcpListener, TcpStream, UdpSocket, UnixDatagram, UnixListener, UnixStream};

    fn assert_nonblocking_cloexec(fd: RawFd) {
        // SAFETY: fcntl on an open fd only reads its flags.
        let fl = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        let fd_fl = unsafe { libc::fcntl(fd, libc::F_GETFD) };
        assert!(fl & libc::O_NONBLOCK != 0, "fd {fd} is not O_NONBLOCK");
        assert!(fd_fl & libc::FD_CLOEXEC != 0, "fd {fd} is not FD_CLOEXEC");
    }

    #[test]
    fn tcp_fds_are_nonblocking_cloexec() {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let listener = TcpListener::bind(any).unwrap();
        assert_nonblocking_cloexec(listener.as_raw_fd());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).unwrap();
        assert_nonblocking_cloexec(client.as_raw_fd());
        let (server, peer) = loop {
            match listener.accept() {
                Ok(pair) => break pair,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("{e}"),
            }
        };
        assert_nonblocking_cloexec(server.as_raw_fd());
        assert_eq!(peer, client.local_addr().unwrap());

        let n = (&client)
            .write_vectored(&[IoSlice::new(b"ab"), IoSlice::new(b"cd")])
            .unwrap();
        assert_eq!(n, 4);
        let mut buf = [0u8; 8];
        let n = loop {
            match (&server).read(&mut buf) {
                Ok(n) => break n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("{e}"),
            }
        };
        assert_eq!(&buf[..n], b"abcd");
    }

    #[test]
    fn udp_and_unix_fds_are_nonblocking_cloexec() {
        use std::os::linux::net::SocketAddrExt;

        let udp = UdpSocket::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        assert_nonblocking_cloexec(udp.as_raw_fd());

        let (a, b) = UnixStream::pair().unwrap();
        assert_nonblocking_cloexec(a.as_raw_fd());
        assert_nonblocking_cloexec(b.as_raw_fd());
        let (a, b) = UnixDatagram::pair().unwrap();
        assert_nonblocking_cloexec(a.as_raw_fd());
        assert_nonblocking_cloexec(b.as_raw_fd());
        assert_nonblocking_cloexec(UnixDatagram::unbound().unwrap().as_raw_fd());

        let name = format!("tokio-shim-sys-test-{}", std::process::id());
        let addr = std::os::unix::net::SocketAddr::from_abstract_name(name.as_bytes())
            .unwrap_or_else(|e| panic!("{e}"));
        let listener = UnixListener::bind_addr(&addr).unwrap();
        assert_nonblocking_cloexec(listener.as_raw_fd());
        let client = UnixStream::connect_addr(&addr).unwrap();
        assert_nonblocking_cloexec(client.as_raw_fd());
        let (server, peer) = listener.accept().unwrap();
        assert_nonblocking_cloexec(server.as_raw_fd());
        assert!(peer.is_unnamed());
        assert_eq!(
            server.peer_addr().unwrap().as_pathname(),
            peer.as_pathname()
        );
    }

    #[test]
    fn pipe_fds_are_nonblocking_cloexec() {
        let (tx, rx) = super::pipe::new().unwrap();
        assert_nonblocking_cloexec(tx.as_raw_fd());
        assert_nonblocking_cloexec(rx.as_raw_fd());
        assert_eq!(
            (&rx).read(&mut [0u8; 4]).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
        assert_eq!(
            (&tx)
                .write_vectored(&[IoSlice::new(b"x"), IoSlice::new(b"yz")])
                .unwrap(),
            3
        );
        let mut buf = [0u8; 4];
        assert_eq!((&rx).read(&mut buf).unwrap(), 3);
        assert_eq!(&buf[..3], b"xyz");
    }

    #[test]
    fn resolution_runs_on_blocking_pool() {
        // A host name goes through the blocking pool (`localhost` is in /etc/hosts, no network).
        let rt = crate::runtime::Builder::new_current_thread().build().unwrap();
        let addrs: Vec<_> = rt
            .block_on(crate::net::lookup_host("localhost:4242"))
            .unwrap()
            .collect();
        assert!(!addrs.is_empty());
        assert!(addrs
            .iter()
            .all(|a| a.port() == 4242 && a.ip().is_loopback()));
    }

    #[test]
    fn net_types_are_send_sync() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<crate::net::TcpStream>();
        send_sync::<crate::net::TcpListener>();
        send_sync::<crate::net::TcpSocket>();
        send_sync::<crate::net::UdpSocket>();
        send_sync::<crate::net::UnixStream>();
        send_sync::<crate::net::UnixListener>();
        send_sync::<crate::net::UnixDatagram>();
        send_sync::<crate::net::UnixSocket>();
        send_sync::<crate::net::unix::pipe::Sender>();
        send_sync::<crate::net::unix::pipe::Receiver>();
        send_sync::<crate::net::tcp::OwnedReadHalf>();
        send_sync::<crate::net::tcp::OwnedWriteHalf>();
        send_sync::<crate::net::unix::OwnedReadHalf>();
        send_sync::<crate::net::unix::OwnedWriteHalf>();
        send_sync::<crate::net::tcp::ReadHalf<'static>>();
        send_sync::<crate::net::tcp::WriteHalf<'static>>();
        fn send<T: Send>(_: T) {}
        send(crate::net::lookup_host("localhost:1"));
        send(crate::net::lookup_host(("localhost", 1)));
        send(crate::net::lookup_host(String::new()));
    }
}
