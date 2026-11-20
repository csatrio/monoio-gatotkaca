//! `try_into_raw_fd`: the fd comes out only when nothing else holds it, the stream comes back
//! intact otherwise, and the engine never closes or uses an fd it handed out.
// Each test holds `SERIAL` for its whole body, across awaits on its own single-thread runtime:
// nothing else on that thread waits for it.
#![allow(clippy::await_holding_lock)]
use std::{
    io::{Read, Write},
    os::unix::io::{AsRawFd, FromRawFd, RawFd},
    time::Duration,
};

use monoio::{
    io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRentExt},
    net::{
        unix::{new_pipe, UnixListener, UnixStream},
        TcpListener, TcpStream,
    },
};

fn fd_is_open(fd: RawFd) -> bool {
    // SAFETY: F_GETFD only reads the descriptor flags.
    unsafe { libc::fcntl(fd, libc::F_GETFD) != -1 }
}

/// Let the runtime run a few rounds (reap completions, run posted releases).
async fn settle() {
    monoio::time::sleep(Duration::from_millis(20)).await;
}

/// After the caller closed the handed-out fd `fd`: open new files until one takes the number
/// `fd` (the lowest free one is taken), let the runtime run, and check it is still open. A late
/// close of `fd` by the engine (a second close) would close it.
async fn assert_not_closed_again(fd: RawFd) {
    let mut held = Vec::new();
    let probe = loop {
        let f = std::fs::File::open("/dev/null").unwrap();
        match f.as_raw_fd() {
            n if n == fd => break f,
            n if n < fd => held.push(f),
            n => panic!("test setup: fd {fd} was taken by something else (got {n})"),
        }
    };
    settle().await;
    assert!(
        fd_is_open(probe.as_raw_fd()),
        "the engine closed a handed-out fd"
    );
    drop((probe, held));
}

/// The tests count on fd numbers (`assert_not_closed_again`): one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// A plain stream gives its fd; std can use it, and it is closed exactly once (by std).
#[monoio::test_all(timer_enabled = true)]
async fn tcp_plain_ok_and_usable() {
    let _serial = serial();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = listener.accept().unwrap();

    let fd = stream.try_into_raw_fd().expect("only handle");
    assert!(fd_is_open(fd));
    // SAFETY: `try_into_raw_fd` handed the fd over; std owns (and closes) it from here.
    let mut std_stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    std_stream.write_all(b"ping").unwrap();
    let mut buf = [0u8; 4];
    peer.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"ping");
    peer.write_all(b"pong").unwrap();
    std_stream.read_exact(&mut buf).unwrap();
    assert_eq!(&buf, b"pong");
    drop(std_stream);
    assert_not_closed_again(fd).await;
}

/// Readiness polls armed on the ring are released by the hand-over and never touch the fd
/// again.
#[monoio::test_all(timer_enabled = true)]
async fn tcp_with_readiness_poll_ok() {
    let _serial = serial();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let stream = TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    // Arm the read poll: no data, so `readable` waits on the ring.
    monoio::select! {
        _ = stream.readable() => panic!("no data was sent"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let fd = stream.try_into_raw_fd().expect("polls hold no handle");
    // SAFETY: handed over by `try_into_raw_fd`.
    let mut std_stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    peer.write_all(b"x").unwrap();
    settle().await;
    let mut b = [0u8; 1];
    std_stream.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"x");
    drop(std_stream);
    assert_not_closed_again(fd).await;
}

/// A read dropped in flight keeps a handle until its cancel completion is reaped: `Err` with
/// the stream intact right after the drop, `Ok` once the runtime reaped it.
#[monoio::test_all(timer_enabled = true)]
async fn tcp_read_dropped_in_flight() {
    let _serial = serial();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let (mut peer, _) = listener.accept().unwrap();

    monoio::select! {
        _ = stream.read(vec![0u8; 16]) => panic!("no data was sent"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let mut stream = match stream.try_into_raw_fd() {
        Ok(_) => panic!("the dropped read still holds the fd"),
        Err(s) => s,
    };
    // Intact: still usable.
    let (r, _) = stream.write_all(b"ok".to_vec()).await;
    r.unwrap();
    let mut b = [0u8; 2];
    peer.read_exact(&mut b).unwrap();
    assert_eq!(&b, b"ok");

    let mut stream = Some(stream);
    let mut fd = None;
    for _ in 0..100 {
        settle().await;
        match stream.take().unwrap().try_into_raw_fd() {
            Ok(f) => {
                fd = Some(f);
                break;
            }
            Err(s) => stream = Some(s),
        }
    }
    let fd = fd.expect("Ok once the cancel completion was reaped");
    // SAFETY: handed over by `try_into_raw_fd`.
    let mut std_stream = unsafe { std::net::TcpStream::from_raw_fd(fd) };
    peer.write_all(b"z").unwrap();
    std_stream.read_exact(&mut b[..1]).unwrap();
    assert_eq!(b[0], b'z');
    drop(std_stream);
    assert_not_closed_again(fd).await;
}

/// A direct-only stream has no fd: `Err`, the stream intact.
#[test]
fn tcp_direct_only_is_err() {
    let _serial = serial();
    let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
        .with_fixed_files(4)
        .enable_timer()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let client = std::thread::spawn(move || {
            let mut c = std::net::TcpStream::connect(addr).unwrap();
            let mut b = [0u8; 1];
            c.read_exact(&mut b).unwrap();
            b[0]
        });
        let (stream, _) = listener.accept_direct().await.unwrap();
        assert!(stream.is_direct());
        let mut stream = stream.try_into_raw_fd().expect_err("direct-only: no fd");
        let (r, _) = stream.write_all(b"d".to_vec()).await;
        r.unwrap();
        assert_eq!(client.join().unwrap(), b'd');
    });
}

/// `UnixStream` and `Pipe`: `Ok` when alone, `Err` while a dropped read is in flight.
#[monoio::test_all(timer_enabled = true)]
async fn unix_stream_and_pipe() {
    let _serial = serial();
    let (a, b) = UnixStream::pair().unwrap();
    let fd = a.try_into_raw_fd().expect("only handle");
    // SAFETY: handed over by `try_into_raw_fd`.
    let mut std_a = unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd) };
    let mut b = b;
    std_a.write_all(b"u").unwrap();
    let (r, buf) = b.read_exact(vec![0u8; 1]).await;
    r.unwrap();
    assert_eq!(buf, b"u");
    monoio::select! {
        _ = b.read(vec![0u8; 1]) => panic!("no data was sent"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let b = b
        .try_into_raw_fd()
        .expect_err("the dropped read holds the fd");
    settle().await;
    let fd_b = b.try_into_raw_fd().expect("reaped");
    // SAFETY: handed over by `try_into_raw_fd`.
    drop(unsafe { std::os::unix::net::UnixStream::from_raw_fd(fd_b) });
    drop(std_a);

    let (mut rx, tx) = new_pipe().unwrap();
    monoio::select! {
        _ = rx.read(vec![0u8; 1]) => panic!("no data was written"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let rx = rx
        .try_into_raw_fd()
        .expect_err("the dropped read holds the fd");
    settle().await;
    let rx_fd = rx.try_into_raw_fd().unwrap_or_else(|_| panic!("reaped"));
    let tx_fd = tx
        .try_into_raw_fd()
        .unwrap_or_else(|_| panic!("only handle"));
    // SAFETY: both handed over by `try_into_raw_fd`.
    unsafe {
        assert_eq!(libc::close(rx_fd), 0);
        assert_eq!(libc::close(tx_fd), 0);
    }
}

/// `UnixListener`: `Err` while a dropped accept is in flight, `Ok` once it was reaped.
#[monoio::test_all(timer_enabled = true)]
async fn unix_listener() {
    let _serial = serial();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("l.sock");
    let listener = UnixListener::bind(&path).unwrap();
    monoio::select! {
        _ = listener.accept() => panic!("nobody connected"),
        _ = monoio::time::sleep(Duration::from_millis(10)) => {}
    }
    let listener = listener
        .try_into_raw_fd()
        .expect_err("the dropped accept holds the fd");
    // Intact: still accepts.
    let p = path.clone();
    let client = std::thread::spawn(move || std::os::unix::net::UnixStream::connect(p).unwrap());
    let (_s, _) = listener.accept().await.unwrap();
    drop(client.join().unwrap());
    settle().await;
    let fd = listener.try_into_raw_fd().expect("reaped");
    // SAFETY: handed over by `try_into_raw_fd`.
    let std_l = unsafe { std::os::unix::net::UnixListener::from_raw_fd(fd) };
    let _c = std::os::unix::net::UnixStream::connect(&path).unwrap();
    std_l.accept().unwrap();
}

/// A readiness poll armed (and submitted) on the ring holds its own reference to the socket
/// until its cancel has run in the kernel. `try_into_raw_fd` must make that cancel take effect
/// before it returns: then the caller's `close` really closes the socket, and the peer sees EOF
/// at once, with no ring round in between (the read below blocks the runtime's thread). Before
/// the fix the cancel only sat in the SQ and the peer saw nothing until the next park (and a
/// still-queued POLL_ADD could watch a reused fd number). Issue #141.
///
/// `fixed`: the stream is in the fixed file table (the poll names the slot; the slot's close
/// is ordered behind the cancel). `outside`: the hand-over happens outside of `block_on` (the
/// ring is idle; its queue is submitted by `ring::run_on`).
fn handover_cancels_armed_poll_at_once(fixed: bool, outside: bool) {
    let _serial = serial();
    let mut builder = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new().enable_timer();
    if fixed {
        builder = builder.with_fixed_files(8);
    }
    let mut rt = builder.build().unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handover = |stream: TcpStream, peer: &mut std::net::TcpStream| {
        let fd = stream
            .try_into_raw_fd()
            .unwrap_or_else(|_| panic!("polls hold no handle"));
        // SAFETY: handed over by `try_into_raw_fd`: ours alone to close.
        assert_eq!(unsafe { libc::close(fd) }, 0);
        // No ring round from here on: this blocks the runtime's thread.
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let res = peer.read(&mut [0u8; 8]);
        assert_eq!(
            res.expect("peer must see EOF at once, not a timeout (the poll kept the socket)"),
            0,
            "fixed={fixed} outside={outside}"
        );
    };
    let (stream, mut peer) = rt.block_on(async {
        let stream = TcpStream::connect(addr).await.unwrap();
        let (peer, _) = listener.accept().unwrap();
        if fixed {
            stream.register_fixed().unwrap();
            assert!(stream.fixed_slot().is_some());
        }
        // Arm the read poll and let the ring submit it: no data, so `readable` waits.
        monoio::select! {
            _ = stream.readable() => panic!("no data was sent"),
            _ = monoio::time::sleep(Duration::from_millis(10)) => {}
        }
        (stream, peer)
    });
    if outside {
        handover(stream, &mut peer);
    } else {
        rt.block_on(async move { handover(stream, &mut peer) });
    }
}

#[test]
fn handover_cancels_armed_poll_in_block_on() {
    handover_cancels_armed_poll_at_once(false, false);
}

#[test]
fn handover_cancels_armed_poll_in_block_on_fixed() {
    handover_cancels_armed_poll_at_once(true, false);
}

#[test]
fn handover_cancels_armed_poll_outside_block_on() {
    handover_cancels_armed_poll_at_once(false, true);
}

#[test]
fn handover_cancels_armed_poll_outside_block_on_fixed() {
    handover_cancels_armed_poll_at_once(true, true);
}
