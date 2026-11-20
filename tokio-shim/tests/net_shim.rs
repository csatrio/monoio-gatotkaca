//! Shim-specific `tokio::net` tests (no upstream counterpart): behaviour that depends on the
//! readiness implementation over the engine's `AsyncFd` rather than on tokio's reactor.
//!
//! - dropping a `TcpStream` while a read on it is pending closes it (the peer sees EOF, nothing
//!   hangs), 1000 times, without leaking fds;
//! - a `TcpStream` connected (and polled) on one thread's runtime keeps working after it moved to
//!   another thread with its own runtime;
//! - a stream dropped (poll armed) as `block_on` returns is closed at once (peer EOF);
//! - one vectored write of `[100 B header, 64 KiB body]` takes more than the first slice (`writev`).
//!
//! The tests run on monoio io_uring runtimes (no tokio runtime yet, SH-RT) and one at a time (`SERIAL`),
//! so the fd count of the leak test is not disturbed by the others.
#![warn(rust_2018_idioms)]
#![cfg(all(
    unix,
    feature = "net",
    feature = "macros",
    feature = "io-util",
    feature = "time"
))]

mod support;

use std::io::IoSlice;
use std::sync::{Mutex, MutexGuard};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use support::run;

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

async fn pair(listener: &TcpListener) -> (TcpStream, TcpStream) {
    let addr = listener.local_addr().unwrap();
    let (client, (server, _)) =
        tokio::try_join!(TcpStream::connect(addr), listener.accept()).unwrap();
    (client, server)
}

#[test]
fn drop_stream_with_pending_read_closes_it() {
    let _serial = serial();
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        // Warm up: the first connection allocates what the runtime keeps (ring buffers, timers).
        drop(pair(&listener).await);
        let before = open_fds();

        for i in 0..1000 {
            let (mut client, mut server) = pair(&listener).await;
            let mut buf = [0u8; 64];
            if i % 2 == 0 {
                tokio::select! {
                    res = client.read(&mut buf) => panic!("read finished: {res:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                }
            } else {
                let res =
                    tokio::time::timeout(Duration::from_millis(1), client.read(&mut buf)).await;
                assert!(res.is_err(), "read finished: {res:?}");
            }
            drop(client);

            // The peer sees the close (EOF) without anything hanging.
            let n = tokio::time::timeout(Duration::from_secs(5), server.read(&mut buf))
                .await
                .expect("peer did not see the close")
                .unwrap();
            assert_eq!(n, 0, "iteration {i}");
        }

        let after = open_fds();
        assert!(
            after <= before + 8,
            "fd leak: {before} open before, {after} after 1000 dropped streams"
        );
    })
}

#[test]
fn stream_moves_to_another_runtime() {
    let _serial = serial();
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut client, mut server) = pair(&listener).await;

        // Use (and arm the readiness polls of) the client on this runtime first.
        client.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
        server.write_all(b"world").await.unwrap();
        client.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"world");
        // A read left pending on this runtime's ring before the move.
        let mut one = [0u8; 1];
        let res = tokio::time::timeout(Duration::from_millis(5), client.read(&mut one)).await;
        assert!(res.is_err(), "read finished: {res:?}");

        // Move it (Send) to another thread with its own runtime and use it there both ways.
        let other = std::thread::spawn(move || {
            run(async move {
                client.write_all(b"ping").await.unwrap();
                let mut buf = [0u8; 4];
                client.read_exact(&mut buf).await.unwrap();
                assert_eq!(&buf, b"pong");
                // Readiness keeps working there: wait for data that is not there yet.
                client.readable().await.unwrap();
                let mut big = vec![0u8; 3];
                client.read_exact(&mut big).await.unwrap();
                assert_eq!(&big, b"bye");
                client.write_all(b"done").await.unwrap();
            })
        });

        let mut buf = [0u8; 4];
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");
        server.write_all(b"pong").await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        server.write_all(b"bye").await.unwrap();
        server.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"done");
        // The other thread dropped the stream: EOF here.
        assert_eq!(server.read(&mut buf).await.unwrap(), 0);
        other.join().unwrap();
    })
}

#[test]
fn write_vectored_takes_more_than_the_first_slice() {
    let _serial = serial();
    run(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (mut client, mut server) = pair(&listener).await;

        let header = [b'h'; 100];
        let body = vec![b'b'; 64 * 1024];
        let n = client
            .write_vectored(&[IoSlice::new(&header), IoSlice::new(&body)])
            .await
            .unwrap();
        assert!(
            n > header.len(),
            "write_vectored wrote {n} bytes, only the first slice"
        );

        let mut got = vec![0u8; n];
        server.read_exact(&mut got).await.unwrap();
        assert!(got[..100].iter().all(|&b| b == b'h'));
        assert!(got[100..].iter().all(|&b| b == b'b'));
    })
}

/// A stream dropped in the last round of a `block_on`, with its readiness poll armed, is closed
/// when `block_on` returns (the peer sees EOF at once), although nothing drives the ring
/// afterwards. The cancel of the armed poll must run before the return: on a `DEFER_TASKRUN`
/// ring its completion is task work, and until it runs the kernel keeps the file open (no FIN).
/// hyper's `aborted_body_isnt_completed` waits for this EOF on a std thread.
#[test]
fn stream_dropped_as_block_on_returns_closes_it() {
    let _serial = serial();
    let std_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = std_listener.local_addr().unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut buf = [0u8; 16];
        // Arm the read poll: nothing was sent, so the read stays pending.
        let read = stream.read(&mut buf);
        tokio::pin!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
        // `stream` (borrowed by `read`) is dropped as this future returns.
    });
    let (mut peer, _) = std_listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut buf = [0u8; 16];
    let n = std::io::Read::read(&mut peer, &mut buf).expect("EOF expected, not a read timeout");
    assert_eq!(n, 0);
    drop(rt);
}
