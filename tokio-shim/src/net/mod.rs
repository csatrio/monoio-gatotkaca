#![cfg(not(loom))]

//! TCP/UDP/Unix bindings for `tokio`.
//!
//! This module contains the TCP/UDP/Unix networking types, similar to the standard
//! library, which can be used to implement networking protocols.
//!
//! # Organization
//!
//! * [`TcpListener`] and [`TcpStream`] provide functionality for communication over TCP
//! * [`UdpSocket`] provides functionality for communication over UDP
//! * [`UnixListener`] and [`UnixStream`] provide functionality for communication over a
//!   Unix Domain Stream Socket **(available on Unix only)**
//! * [`UnixDatagram`] provides functionality for communication
//!   over Unix Domain Datagram Socket **(available on Unix only)**
//! * [`tokio::net::unix::pipe`] for FIFO pipes **(available on Unix only)**
//! * gk: no `tokio::net::windows::named_pipe` (Named Pipes, Windows only): the shim is Linux only
//!
//! For IO resources not available in `tokio::net`, you can use [`AsyncFd`].
//!
//! [`TcpListener`]: TcpListener
//! [`TcpStream`]: TcpStream
//! [`UdpSocket`]: UdpSocket
//! [`UnixListener`]: UnixListener
//! [`UnixStream`]: UnixStream
//! [`UnixDatagram`]: UnixDatagram
//! [`tokio::net::unix::pipe`]: unix::pipe
//! [`AsyncFd`]: crate::io::unix::AsyncFd
//!
//! # gk: how this module runs on the engine
//!
//! The code is tokio 1.54.1's `src/net` (minus `windows/`), with `mio` replaced by the shim's
//! own `net::sys` (non-blocking std sockets and pipes) and tokio's IO driver replaced by the
//! engine's readiness (`io::PollEvented` over `monoio::io::AsyncFd`, one multishot io_uring
//! `POLL_ADD` per direction). It runs in **readiness mode**: every `read`/`write`/`send`/`recv`/
//! `accept` is a direct non-blocking syscall from the polling task into the caller's memory
//! (`AsyncRead` reads go straight into the `ReadBuf`, `poll_write_vectored` is one `writev(2)`
//! and `is_write_vectored()` is `true`); no io_uring op ever holds a borrowed buffer. Every fd is
//! created `O_NONBLOCK | O_CLOEXEC`. Differences from tokio:
//!
//! - **Lazy registration.** Nothing is registered when a socket is created: constructors such as
//!   `from_std`, `pair` or `bind` work outside a runtime, and the first readiness wait arms the
//!   poll on the current monoio runtime's ring (it panics there without one).
//! - **Empty initial readiness, as tokio.** A fresh registration has no readiness: the first
//!   wait (`poll_*`, `readable()`, `async_io`) arms the poll, which reports the current state at
//!   once. Accepted and connected sockets and `pair()`s `assume_ready` (tokio's rule), and UDP and
//!   Unix datagram sockets assume WRITABLE at creation (what tokio's first driver turn reports), so
//!   their first syscall is tried without a wait. `try_io` never arms anything: it sees only what a
//!   prior wait folded (tokio's epoll registration would deliver the initial event after a
//!   yield). `TcpStream::connect` waits for the kernel's writability before checking `SO_ERROR`.
//! - **No `Interest::PRIORITY`**: `ready(Interest::PRIORITY)` & co. return
//!   `ErrorKind::Unsupported` (io_uring poll completions cannot tell `POLLPRI` apart).
//! - **Host name resolution** (`lookup_host`, `connect("host:port")`, …) runs `getaddrinfo` on a
//!   short-lived `std::thread` until the shim has `spawn_blocking` (SH-RT). IP literals are
//!   parsed without it, as in tokio.
//! - **No `windows` module** (Linux only).

mod addr;
cfg_not_wasip1! {
    #[cfg(feature = "net")]
    pub(crate) use addr::to_socket_addrs;
}
pub use addr::ToSocketAddrs;

cfg_net! {
    // gk: the shim's replacement for `mio` (std sockets, pipes, resolution thread).
    pub(crate) mod sys;

    mod lookup_host;
    pub use lookup_host::lookup_host;

    pub mod tcp;
    pub use tcp::listener::TcpListener;
    pub use tcp::stream::TcpStream;
    cfg_not_wasip1! {
        pub use tcp::socket::TcpSocket;

        mod udp;
        #[doc(inline)]
        pub use udp::UdpSocket;
    }
}

cfg_net_unix! {
    pub mod unix;
    pub use unix::datagram::socket::UnixDatagram;
    pub use unix::listener::UnixListener;
    pub use unix::stream::UnixStream;
    pub use unix::socket::UnixSocket;
}

// gk: no `windows` module (`named_pipe`): the shim is Linux only.
