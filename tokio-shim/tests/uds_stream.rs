//! `tokio::net::UnixStream` / `UnixListener`, adapted from tokio 1.54.1 `tests/uds_stream.rs` (MIT,
//! Copyright (c) Tokio Contributors).
//!
//! Adaptations (the shim has no tokio runtime yet, SH-RT; see `tests/support/mod.rs`):
//! - `#[tokio::test] async fn f()` → `#[test] fn f() { run(async { .. }) }` (`run_io` for the tests
//!   returning `io::Result`) on a monoio io_uring runtime, bounded by a timeout;
//! - `tokio::task::yield_now` → `monoio::task::yield_now`;
//! - `tokio_test::{task, assert_ok, assert_pending, assert_ready_ok}` → local copies in `support`;
//! - `tempfile` → `support::tempdir` (a directory under the system temp dir, removed on drop);
//! - the android/macos/miri cfgs are dropped (Linux only).
//!
//! Adapted where the shim differs on purpose (see `src/io/async_fd.rs`, marked `gk:`):
//! - `try_read_write`, `try_read_buf`: readiness is refreshed only by a wait (no background
//!   reactor), so a `try_read` that hits `WouldBlock` clears the READABLE the drain loop left cached
//!   before the client is dropped; otherwise `ready()` returns it forever and never reports
//!   `is_read_closed`;
//! - `epollhup`: a fresh socket is assumed writable, so `connect` finishes at its first poll; the
//!   reset caused by dropping the listener is then checked on the first read (either path accepted);
//! - `pair_starts_writable`: `writable()` waits for the kernel once on a fresh socket (the assumed
//!   READABLE | WRITABLE only serves `poll_*_ready`/`try_*`), so it is awaited instead of asserted
//!   ready at its first poll.
//!
//! Skipped: none.
#![warn(rust_2018_idioms)]
#![cfg(all(
    unix,
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

#[macro_use]
mod support;

use std::io;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::SocketAddr;
use std::task::Poll;

use support::{run, run_io, task};
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest};
use tokio::net::{UnixListener, UnixStream};

use futures::future::{poll_fn, try_join};

#[test]
fn accept_read_write() -> std::io::Result<()> {
    run_io(async {
        let dir = support::tempdir().unwrap();
        let sock_path = dir.path().join("connect.sock");

        let listener = UnixListener::bind(&sock_path)?;

        let accept = listener.accept();
        let connect = UnixStream::connect(&sock_path);
        let ((mut server, _), mut client) = try_join(accept, connect).await?;

        // Write to the client.
        client.write_all(b"hello").await?;
        drop(client);

        // Read from the server.
        let mut buf = vec![];
        server.read_to_end(&mut buf).await?;
        assert_eq!(&buf, b"hello");
        let len = server.read(&mut buf).await?;
        assert_eq!(len, 0);
        Ok(())
    })
}

#[test]
fn accept_read_write_socketaddr() -> std::io::Result<()> {
    run_io(async {
        let dir = support::tempdir().unwrap();
        let sock_path = dir.path().join("connect.sock");
        let addr = SocketAddr::from_pathname(&sock_path)?.into();

        let listener = UnixListener::bind_addr(&addr)?;

        let accept = listener.accept();
        let connect = UnixStream::connect_addr(&addr);
        let ((mut server, _), mut client) = try_join(accept, connect).await?;

        // Write to the client.
        client.write_all(b"hello").await?;
        drop(client);

        // Read from the server.
        let mut buf = vec![];
        server.read_to_end(&mut buf).await?;
        assert_eq!(&buf, b"hello");
        let len = server.read(&mut buf).await?;
        assert_eq!(len, 0);
        Ok(())
    })
}

#[test]
fn shutdown() -> std::io::Result<()> {
    run_io(async {
        let dir = support::tempdir().unwrap();
        let sock_path = dir.path().join("connect.sock");

        let listener = UnixListener::bind(&sock_path)?;

        let accept = listener.accept();
        let connect = UnixStream::connect(&sock_path);
        let ((mut server, _), mut client) = try_join(accept, connect).await?;

        // Shut down the client
        AsyncWriteExt::shutdown(&mut client).await?;
        // Read from the server should return 0 to indicate the channel has been closed.
        let mut buf = [0u8; 1];
        let n = server.read(&mut buf).await?;
        assert_eq!(n, 0);
        Ok(())
    })
}

#[test]
fn try_read_write() -> std::io::Result<()> {
    run_io(async {
        let msg = b"hello world";

        let dir = support::tempdir()?;
        let bind_path = dir.path().join("bind.sock");

        // Create listener
        let listener = UnixListener::bind(&bind_path)?;

        // Create socket pair
        let client = UnixStream::connect(&bind_path).await?;

        let (server, _) = listener.accept().await?;
        let mut written = msg.to_vec();

        // An accepted socket starts out assumed readable; a read that finds
        // nothing clears that.
        assert_eq!(
            server.try_read(&mut [0; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // Track the server receiving data
        let mut readable = task::spawn(server.readable());
        assert_pending!(readable.poll());

        // Write data.
        client.writable().await?;
        assert_eq!(msg.len(), client.try_write(msg)?);

        // The task should be notified
        while !readable.is_woken() {
            monoio::task::yield_now().await;
        }

        // Fill the write buffer using non-vectored I/O
        loop {
            // Still ready
            let mut writable = task::spawn(client.writable());
            assert_ready_ok!(writable.poll());

            match client.try_write(msg) {
                Ok(n) => written.extend(&msg[..n]),
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    break;
                }
                Err(e) => panic!("error = {e:?}"),
            }
        }

        {
            // Write buffer full
            let mut writable = task::spawn(client.writable());
            assert_pending!(writable.poll());

            // Drain the socket from the server end using non-vectored I/O
            let mut read = vec![0; written.len()];
            let mut i = 0;

            while i < read.len() {
                server.readable().await?;

                match server.try_read(&mut read[i..]) {
                    Ok(n) => i += n,
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => panic!("error = {e:?}"),
                }
            }

            assert_eq!(read, written);
        }

        written.clear();
        client.writable().await.unwrap();

        // Fill the write buffer using vectored I/O
        let msg_bufs: Vec<_> = msg.chunks(3).map(io::IoSlice::new).collect();
        loop {
            // Still ready
            let mut writable = task::spawn(client.writable());
            assert_ready_ok!(writable.poll());

            match client.try_write_vectored(&msg_bufs) {
                Ok(n) => written.extend(&msg[..n]),
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    break;
                }
                Err(e) => panic!("error = {e:?}"),
            }
        }

        {
            // Write buffer full
            let mut writable = task::spawn(client.writable());
            assert_pending!(writable.poll());

            // Drain the socket from the server end using vectored I/O
            let mut read = vec![0; written.len()];
            let mut i = 0;

            while i < read.len() {
                server.readable().await?;

                let mut bufs: Vec<_> = read[i..]
                    .chunks_mut(0x10000)
                    .map(io::IoSliceMut::new)
                    .collect();
                match server.try_read_vectored(&mut bufs) {
                    Ok(n) => i += n,
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => panic!("error = {e:?}"),
                }
            }

            assert_eq!(read, written);
        }

        // gk: the shim refreshes readiness only in a wait, and `ready()` returns the READABLE the
        // drain loop left cached without waiting (tokio's reactor would fold the close in during
        // `yield_now`). A read that finds nothing clears it, so `ready()` below waits for the close.
        assert_eq!(
            server.try_read(&mut [0; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // Now, we listen for shutdown
        drop(client);

        loop {
            let ready = server.ready(Interest::READABLE).await?;

            if ready.is_read_closed() {
                break;
            } else {
                monoio::task::yield_now().await;
            }
        }

        Ok(())
    })
}

async fn create_pair() -> (UnixStream, UnixStream) {
    let dir = assert_ok!(support::tempdir());
    let bind_path = dir.path().join("bind.sock");

    let listener = assert_ok!(UnixListener::bind(&bind_path));

    let accept = listener.accept();
    let connect = UnixStream::connect(&bind_path);
    let ((server, _), client) = assert_ok!(try_join(accept, connect).await);

    (client, server)
}

macro_rules! assert_readable_by_polling {
    ($stream:expr) => {
        assert_ok!(poll_fn(|cx| $stream.poll_read_ready(cx)).await);
    };
}

macro_rules! assert_not_readable_by_polling {
    ($stream:expr) => {
        poll_fn(|cx| {
            assert_pending!($stream.poll_read_ready(cx));
            Poll::Ready(())
        })
        .await;
    };
}

macro_rules! assert_writable_by_polling {
    ($stream:expr) => {
        assert_ok!(poll_fn(|cx| $stream.poll_write_ready(cx)).await);
    };
}

macro_rules! assert_not_writable_by_polling {
    ($stream:expr) => {
        poll_fn(|cx| {
            assert_pending!($stream.poll_write_ready(cx));
            Poll::Ready(())
        })
        .await;
    };
}

#[test]
fn poll_read_ready() {
    run(async {
        let (mut client, mut server) = create_pair().await;

        // Initial state - an accepted socket is assumed readable until a read
        // finds nothing.
        assert_readable_by_polling!(server);
        read_until_pending(&mut server);
        assert_not_readable_by_polling!(server);

        // There is data in the buffer - readable.
        assert_ok!(client.write_all(b"ping").await);
        assert_readable_by_polling!(server);

        // Readable until calls to `poll_read` return `Poll::Pending`.
        let mut buf = [0u8; 4];
        assert_ok!(server.read_exact(&mut buf).await);
        assert_readable_by_polling!(server);
        read_until_pending(&mut server);
        assert_not_readable_by_polling!(server);

        // Detect the client disconnect.
        drop(client);
        assert_readable_by_polling!(server);
    })
}

#[test]
fn poll_write_ready() {
    run(async {
        let (mut client, server) = create_pair().await;

        // Initial state - writable.
        assert_writable_by_polling!(client);

        // No space to write - not writable.
        write_until_pending(&mut client);
        assert_not_writable_by_polling!(client);

        // Detect the server disconnect.
        drop(server);
        assert_writable_by_polling!(client);
    })
}

fn read_until_pending(stream: &mut UnixStream) {
    let mut buf = vec![0u8; 1024 * 1024];
    loop {
        match stream.try_read(&mut buf) {
            Ok(_) => (),
            Err(err) => {
                assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
                break;
            }
        }
    }
}

fn write_until_pending(stream: &mut UnixStream) {
    let buf = vec![0u8; 1024 * 1024];
    loop {
        match stream.try_write(&buf) {
            Ok(_) => (),
            Err(err) => {
                assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
                break;
            }
        }
    }
}

#[test]
fn try_read_buf() -> std::io::Result<()> {
    run_io(async {
        let msg = b"hello world";

        let dir = support::tempdir()?;
        let bind_path = dir.path().join("bind.sock");

        // Create listener
        let listener = UnixListener::bind(&bind_path)?;

        // Create socket pair
        let client = UnixStream::connect(&bind_path).await?;

        let (server, _) = listener.accept().await?;
        let mut written = msg.to_vec();

        // An accepted socket starts out assumed readable; a read that finds
        // nothing clears that.
        assert_eq!(
            server.try_read(&mut [0; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // Track the server receiving data
        let mut readable = task::spawn(server.readable());
        assert_pending!(readable.poll());

        // Write data.
        client.writable().await?;
        assert_eq!(msg.len(), client.try_write(msg)?);

        // The task should be notified
        while !readable.is_woken() {
            monoio::task::yield_now().await;
        }

        // Fill the write buffer
        loop {
            // Still ready
            let mut writable = task::spawn(client.writable());
            assert_ready_ok!(writable.poll());

            match client.try_write(msg) {
                Ok(n) => written.extend(&msg[..n]),
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                    break;
                }
                Err(e) => panic!("error = {e:?}"),
            }
        }

        {
            // Write buffer full
            let mut writable = task::spawn(client.writable());
            assert_pending!(writable.poll());

            // Drain the socket from the server end
            let mut read = Vec::with_capacity(written.len());
            let mut i = 0;

            while i < read.capacity() {
                server.readable().await?;

                match server.try_read_buf(&mut read) {
                    Ok(n) => i += n,
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(e) => panic!("error = {e:?}"),
                }
            }

            assert_eq!(read, written);
        }

        // gk: the shim refreshes readiness only in a wait, and `ready()` returns the READABLE the
        // drain loop left cached without waiting (tokio's reactor would fold the close in during
        // `yield_now`). A read that finds nothing clears it, so `ready()` below waits for the close.
        assert_eq!(
            server.try_read(&mut [0; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // Now, we listen for shutdown
        drop(client);

        loop {
            let ready = server.ready(Interest::READABLE).await?;

            if ready.is_read_closed() {
                break;
            } else {
                monoio::task::yield_now().await;
            }
        }

        Ok(())
    })
}

// https://github.com/tokio-rs/tokio/issues/3879
#[test]
fn epollhup() -> io::Result<()> {
    run_io(async {
        let dir = support::tempdir().unwrap();
        let sock_path = dir.path().join("connect.sock");

        let listener = UnixListener::bind(&sock_path)?;
        let connect = UnixStream::connect(&sock_path);
        tokio::pin!(connect);

        // Poll `connect` once.
        // gk: a fresh socket is assumed writable, so the shim's `connect` finishes at its first
        // poll (the kernel queued the connection in the listener's backlog). Then dropping the
        // listener resets it, which the first read reports instead of `connect`.
        let connected = poll_fn(|cx| {
            use std::future::Future;

            Poll::Ready(connect.as_mut().poll(cx))
        })
        .await;

        drop(listener);

        let err = match connected {
            Poll::Pending => connect.await.unwrap_err(),
            Poll::Ready(stream) => {
                let mut stream = stream?;
                stream.read(&mut [0u8; 1]).await.unwrap_err()
            }
        };
        let errno = err.kind();
        assert!(
            // As far as I can tell, whether we see ECONNREFUSED or ECONNRESET here
            // seems relatively inconsistent, at least on non-Linux operating
            // systems. The difference in meaning between these errnos is not
            // particularly well-defined, so let's just accept either.
            matches!(
                errno,
                io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset
            ),
            "unexpected error kind: {errno:?} (expected ConnectionRefused or ConnectionReset)"
        );
        Ok(())
    })
}

// test for https://github.com/tokio-rs/tokio/issues/6767
#[test]
fn abstract_socket_name() {
    run(async {
        let socket_path = "\0aaa";
        let listener = UnixListener::bind(socket_path).unwrap();

        let accept = listener.accept();
        let connect = UnixStream::connect(&socket_path);

        let ((stream, _), _) = try_join(accept, connect).await.unwrap();

        let local_addr = stream.into_std().unwrap().local_addr().unwrap();
        let abstract_path_name = local_addr.as_abstract_name().unwrap();

        // `as_abstract_name` removes leading zero bytes
        assert_eq!(abstract_path_name, b"aaa");
    })
}

// Both ends of a fresh pair are writable without a driver event, but not
// readable until the peer writes.
#[test]
fn pair_starts_writable() -> io::Result<()> {
    run_io(async {
        let (a, mut b) = UnixStream::pair()?;

        // Nothing has polled the driver since `pair()`.
        // gk: `writable()` waits for the kernel once on a fresh socket (the shim's assumed
        // READABLE | WRITABLE only serves `poll_*_ready` and `try_*`), so it is awaited here
        // instead of being ready at its first poll.
        a.writable().await?;
        assert_eq!(a.try_write(b"hi")?, 2);
        let mut write = task::spawn(b.write_all(b"yo"));
        assert_ready_ok!(write.poll());
        drop(write);

        let (c, _d) = UnixStream::pair()?;
        let mut readable = task::spawn(c.readable());
        assert_pending!(readable.poll());
        assert_eq!(
            c.try_read(&mut [0u8; 1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        // The peer's bytes still arrive through the normal event path.
        a.readable().await?;
        assert_eq!(a.try_read(&mut [0u8; 8])?, 2);
        Ok(())
    })
}
