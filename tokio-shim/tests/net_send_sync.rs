//! Static `Send`/`Sync`/`Unpin` assertions for every `tokio::net` type and the futures its methods
//! return, after the net section of tokio 1.54.1 `tests/async_send_sync.rs` (MIT, Copyright (c)
//! Tokio Contributors), extended to the split halves' futures, `TcpSocket`, `UnixSocket`, the UDP
//! `peek`/`peek_sender`/`recv_buf*` futures and the unix pipe. Plus a runtime test that every
//! `AsyncWrite` in `tokio::net` reports `is_write_vectored() == true` (the shim writes with `writev`).
//!
//! Adaptations: the vectored-write test runs on a monoio io_uring runtime (`support::run`; no tokio
//! runtime yet, SH-RT). The windows named-pipe section is skipped (Windows only).
#![warn(rust_2018_idioms)]
#![cfg(all(
    unix,
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]
#![allow(clippy::type_complexity, clippy::diverging_sub_expression)]

mod support;

use std::net::SocketAddr;

#[allow(dead_code)]
fn require_send<T: Send>(_t: &T) {}
#[allow(dead_code)]
fn require_sync<T: Sync>(_t: &T) {}
#[allow(dead_code)]
fn require_unpin<T: Unpin>(_t: &T) {}

#[allow(dead_code)]
struct Invalid;

#[allow(unused)]
trait AmbiguousIfSend<A> {
    fn some_item(&self) {}
}
impl<T: ?Sized> AmbiguousIfSend<()> for T {}
impl<T: ?Sized + Send> AmbiguousIfSend<Invalid> for T {}

#[allow(unused)]
trait AmbiguousIfSync<A> {
    fn some_item(&self) {}
}
impl<T: ?Sized> AmbiguousIfSync<()> for T {}
impl<T: ?Sized + Sync> AmbiguousIfSync<Invalid> for T {}

#[allow(unused)]
trait AmbiguousIfUnpin<A> {
    fn some_item(&self) {}
}
impl<T: ?Sized> AmbiguousIfUnpin<()> for T {}
impl<T: ?Sized + Unpin> AmbiguousIfUnpin<Invalid> for T {}

macro_rules! into_todo {
    ($typ:ty) => {{
        let x: $typ = todo!();
        x
    }};
}

macro_rules! async_assert_fn_send {
    (Send & $(!)?Sync & $(!)?Unpin, $value:expr) => {
        require_send(&$value);
    };
    (!Send & $(!)?Sync & $(!)?Unpin, $value:expr) => {
        AmbiguousIfSend::some_item(&$value);
    };
}
macro_rules! async_assert_fn_sync {
    ($(!)?Send & Sync & $(!)?Unpin, $value:expr) => {
        require_sync(&$value);
    };
    ($(!)?Send & !Sync & $(!)?Unpin, $value:expr) => {
        AmbiguousIfSync::some_item(&$value);
    };
}
macro_rules! async_assert_fn_unpin {
    ($(!)?Send & $(!)?Sync & Unpin, $value:expr) => {
        require_unpin(&$value);
    };
    ($(!)?Send & $(!)?Sync & !Unpin, $value:expr) => {
        AmbiguousIfUnpin::some_item(&$value);
    };
}

macro_rules! async_assert_fn {
    ($($f:ident $(< $($generic:ty),* > )? )::+($($arg:ty),*): $($tok:tt)*) => {
        #[allow(unreachable_code)]
        #[allow(unused_variables)]
        const _: fn() = || {
            let f = $($f $(::<$($generic),*>)? )::+( $( into_todo!($arg) ),* );
            async_assert_fn_send!($($tok)*, f);
            async_assert_fn_sync!($($tok)*, f);
            async_assert_fn_unpin!($($tok)*, f);
        };
    };
}
macro_rules! assert_value {
    ($type:ty: $($tok:tt)*) => {
        #[allow(unreachable_code)]
        #[allow(unused_variables)]
        const _: fn() = || {
            let f: $type = todo!();
            async_assert_fn_send!($($tok)*, f);
            async_assert_fn_sync!($($tok)*, f);
            async_assert_fn_unpin!($($tok)*, f);
        };
    };
}

// Upstream's net section.
assert_value!(tokio::net::TcpSocket: Send & Sync & Unpin);
async_assert_fn!(tokio::net::TcpListener::bind(SocketAddr): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::TcpStream::connect(SocketAddr): Send & Sync & !Unpin);

assert_value!(tokio::net::TcpListener: Send & Sync & Unpin);
assert_value!(tokio::net::TcpStream: Send & Sync & Unpin);
assert_value!(tokio::net::tcp::OwnedReadHalf: Send & Sync & Unpin);
assert_value!(tokio::net::tcp::OwnedWriteHalf: Send & Sync & Unpin);
assert_value!(tokio::net::tcp::ReadHalf<'_>: Send & Sync & Unpin);
assert_value!(tokio::net::tcp::ReuniteError: Send & Sync & Unpin);
assert_value!(tokio::net::tcp::WriteHalf<'_>: Send & Sync & Unpin);
async_assert_fn!(tokio::net::TcpListener::accept(_): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::TcpStream::peek(_, &mut [u8]): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::TcpStream::readable(_): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::TcpStream::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::TcpStream::writable(_): Send & Sync & !Unpin);

mod udp_socket {
    use super::*;
    assert_value!(tokio::net::UdpSocket: Send & Sync & Unpin);
    async_assert_fn!(tokio::net::UdpSocket::bind(SocketAddr): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::connect(_, SocketAddr): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::peek_from(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::recv(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::recv_from(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::send(_, &[u8]): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::send_to(_, &[u8], SocketAddr): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::writable(_): Send & Sync & !Unpin);
    // Shim additions.
    async_assert_fn!(tokio::net::UdpSocket::peek(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::peek_sender(_): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::recv_buf(_, &mut Vec<u8>): Send & Sync & !Unpin);
    async_assert_fn!(tokio::net::UdpSocket::recv_buf_from(_, &mut Vec<u8>): Send & Sync & !Unpin);
}
async_assert_fn!(tokio::net::lookup_host(SocketAddr): Send & Sync & !Unpin);
async_assert_fn!(tokio::net::tcp::ReadHalf::peek(_, &mut [u8]): Send & Sync & !Unpin);

// Shim additions: the split halves' futures and `TcpSocket::connect`.
mod tcp_halves {
    use super::*;
    use tokio::io::Interest;
    use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf, ReadHalf, WriteHalf};
    async_assert_fn!(tokio::net::TcpSocket::connect(_, SocketAddr): Send & Sync & !Unpin);
    async_assert_fn!(ReadHalf::ready(_, Interest): Send & Sync & !Unpin);
    async_assert_fn!(ReadHalf::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(WriteHalf::ready(_, Interest): Send & Sync & !Unpin);
    async_assert_fn!(WriteHalf::writable(_): Send & Sync & !Unpin);
    async_assert_fn!(OwnedReadHalf::peek(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(OwnedReadHalf::ready(_, Interest): Send & Sync & !Unpin);
    async_assert_fn!(OwnedReadHalf::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(OwnedWriteHalf::ready(_, Interest): Send & Sync & !Unpin);
    async_assert_fn!(OwnedWriteHalf::writable(_): Send & Sync & !Unpin);
}

mod unix_datagram {
    use super::*;
    use tokio::net::*;
    assert_value!(UnixDatagram: Send & Sync & Unpin);
    assert_value!(UnixListener: Send & Sync & Unpin);
    assert_value!(UnixStream: Send & Sync & Unpin);
    assert_value!(unix::OwnedReadHalf: Send & Sync & Unpin);
    assert_value!(unix::OwnedWriteHalf: Send & Sync & Unpin);
    assert_value!(unix::ReadHalf<'_>: Send & Sync & Unpin);
    assert_value!(unix::ReuniteError: Send & Sync & Unpin);
    assert_value!(unix::SocketAddr: Send & Sync & Unpin);
    assert_value!(unix::UCred: Send & Sync & Unpin);
    assert_value!(unix::WriteHalf<'_>: Send & Sync & Unpin);
    async_assert_fn!(UnixDatagram::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::recv(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::recv_from(_, &mut [u8]): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::send(_, &[u8]): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::send_to(_, &[u8], &str): Send & Sync & !Unpin);
    async_assert_fn!(UnixDatagram::writable(_): Send & Sync & !Unpin);
    async_assert_fn!(UnixListener::accept(_): Send & Sync & !Unpin);
    async_assert_fn!(UnixStream::connect(&str): Send & Sync & !Unpin);
    async_assert_fn!(UnixStream::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(UnixStream::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(UnixStream::writable(_): Send & Sync & !Unpin);
    // Shim additions.
    assert_value!(UnixSocket: Send & Sync & Unpin);
    async_assert_fn!(UnixSocket::connect(_, &str): Send & Sync & !Unpin);
    async_assert_fn!(UnixStream::connect_addr(&unix::SocketAddr): Send & Sync & !Unpin);
    async_assert_fn!(unix::ReadHalf::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(unix::ReadHalf::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(unix::WriteHalf::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(unix::WriteHalf::writable(_): Send & Sync & !Unpin);
    async_assert_fn!(unix::OwnedReadHalf::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(unix::OwnedReadHalf::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(unix::OwnedWriteHalf::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(unix::OwnedWriteHalf::writable(_): Send & Sync & !Unpin);
}

mod unix_pipe {
    use super::*;
    use tokio::net::unix::pipe::*;
    assert_value!(OpenOptions: Send & Sync & Unpin);
    assert_value!(Receiver: Send & Sync & Unpin);
    assert_value!(Sender: Send & Sync & Unpin);
    async_assert_fn!(Receiver::readable(_): Send & Sync & !Unpin);
    async_assert_fn!(Receiver::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(Sender::ready(_, tokio::io::Interest): Send & Sync & !Unpin);
    async_assert_fn!(Sender::writable(_): Send & Sync & !Unpin);
}

/// Every `AsyncWrite` in `tokio::net` writes vectored (`writev`/`sendmsg`), so tokio-util, hyper and
/// h2 take their vectored paths.
#[test]
fn every_net_writer_is_write_vectored() {
    use tokio::io::AsyncWrite;
    use tokio::net::{TcpListener, TcpStream, UnixStream};

    fn vectored<W: AsyncWrite>(w: &W) -> bool {
        w.is_write_vectored()
    }

    support::run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut tcp = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (_peer, _) = listener.accept().await.unwrap();
        assert!(vectored(&tcp), "TcpStream");
        {
            let (_r, w) = tcp.split();
            assert!(vectored(&w), "tcp::WriteHalf");
        }
        let (_r, w) = tcp.into_split();
        assert!(vectored(&w), "tcp::OwnedWriteHalf");

        let (mut unix, _peer) = UnixStream::pair().unwrap();
        assert!(vectored(&unix), "UnixStream");
        {
            let (_r, w) = unix.split();
            assert!(vectored(&w), "unix::WriteHalf");
        }
        let (_r, w) = unix.into_split();
        assert!(vectored(&w), "unix::OwnedWriteHalf");

        let (tx, _rx) = tokio::net::unix::pipe::pipe().unwrap();
        assert!(vectored(&tx), "unix::pipe::Sender");
    })
}
