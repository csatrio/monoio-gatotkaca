#![warn(rust_2018_idioms)]
#![cfg(feature = "gk-udp-zc")]
//! `tokio::gk::udp_zc` (feature `gk-udp-zc`): zero-copy UDP sends of an owned `Vec<u8>` next to a
//! `tokio::net::UdpSocket`.
//!
//! Checked here: a GSO batch arrives split and intact; the buffer comes back to the callback (the
//! same allocation) only after the notification, counted by `zero_copy_usage` (over loopback the
//! kernel copies, so `copied` counts too); the send leaves before a later `try_send_to` on the
//! socket; a send in flight outlives the socket and the sender; the callback runs on the thread
//! that sent; a failed send hands the buffer back.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::gk::udp_zc::{zero_copy_usage, UdpCmsg, UdpZcSender};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;

type Done = (std::io::Result<usize>, Vec<u8>);

fn payload(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i % 251) as u8 ^ seed).collect()
}

fn gso(segment: u16) -> UdpCmsg {
    UdpCmsg {
        segment_size: Some(segment),
        ..Default::default()
    }
}

/// A blocking std receiver (with a timeout) on loopback.
fn receiver() -> (std::net::UdpSocket, SocketAddr) {
    let rx = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    rx.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let addr = rx.local_addr().unwrap();
    (rx, addr)
}

/// Send `buf` and wait for the callback.
async fn send_and_wait(zc: &UdpZcSender, buf: Vec<u8>, dst: SocketAddr, cmsg: UdpCmsg) -> Done {
    let (tx, rx) = oneshot::channel();
    zc.send(buf, dst, cmsg, move |res, buf| {
        let _ = tx.send((res, buf));
    })
    .unwrap();
    rx.await.unwrap()
}

#[test]
fn sender_is_send_sync() {
    fn is_send_sync<T: Send + Sync + 'static>() {}
    is_send_sync::<UdpZcSender>();
    is_send_sync::<UdpCmsg>();
}

/// 20 KiB in segments of 1200 bytes: 18 datagrams, in order; the callback gets the very same
/// allocation back, unchanged, and the notification is counted.
#[tokio::test]
async fn gso_batch_arrives_and_the_buffer_comes_back() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let zc = UdpZcSender::new(&sock).unwrap();
    let (rx, rx_addr) = receiver();
    let data = payload(20 * 1024, 5);
    let buf = data.clone();
    let ptr = buf.as_ptr();

    let before = zero_copy_usage();
    let (res, back) = send_and_wait(&zc, buf, rx_addr, gso(1200)).await;
    let after = zero_copy_usage();
    assert_eq!(res.unwrap(), data.len());
    assert_eq!(back.as_ptr(), ptr, "the same allocation, not a copy");
    assert_eq!(back, data, "the buffer is unchanged");
    assert!(
        after.notifications > before.notifications,
        "{before:?} -> {after:?}"
    );
    assert!(
        after.copied > before.copied,
        "loopback copies: {before:?} -> {after:?}"
    );

    let mut got = Vec::new();
    let mut buf = [0u8; 2048];
    while got.len() < data.len() {
        let (n, from) = rx.recv_from(&mut buf).unwrap();
        assert_eq!(from, sock.local_addr().unwrap());
        assert_eq!(n, (data.len() - got.len()).min(1200));
        got.extend_from_slice(&buf[..n]);
    }
    assert_eq!(got, data);
}

/// The zero-copy send is in the kernel when `send` returns: a `try_send_to` right after it
/// arrives after the batch.
#[tokio::test]
async fn send_leaves_before_a_later_try_send_to() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let zc = UdpZcSender::new(&sock).unwrap();
    let (rx, rx_addr) = receiver();
    for round in 0..10u8 {
        let (tx, done) = oneshot::channel::<Done>();
        zc.send(payload(3000, round), rx_addr, gso(1000), move |r, b| {
            let _ = tx.send((r, b));
        })
        .unwrap();
        sock.writable().await.unwrap();
        assert_eq!(sock.try_send_to(&[0xEE; 10], rx_addr).unwrap(), 10);
        let mut lens = Vec::new();
        let mut buf = [0u8; 2048];
        for _ in 0..4 {
            lens.push(rx.recv(&mut buf).unwrap());
        }
        assert_eq!(
            lens,
            [1000, 1000, 1000, 10],
            "round {round}: the batch first"
        );
        assert_eq!(done.await.unwrap().0.unwrap(), 3000);
    }
}

/// Dropping the socket and the sender right after `send` does not cut the send short: the
/// sender's own descriptor stays with the op until the notification.
#[tokio::test]
async fn send_in_flight_outlives_socket_and_sender() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let zc = UdpZcSender::new(&sock).unwrap();
    let (rx, rx_addr) = receiver();
    let (tx, done) = oneshot::channel::<Done>();
    zc.send(payload(30_000, 9), rx_addr, gso(1500), move |r, b| {
        let _ = tx.send((r, b));
    })
    .unwrap();
    drop(zc);
    drop(sock);
    let (res, back) = done.await.unwrap();
    assert_eq!(res.unwrap(), 30_000);
    assert_eq!(back, payload(30_000, 9));
    let mut buf = [0u8; 2048];
    assert_eq!(rx.recv(&mut buf).unwrap(), 1500);
}

/// On a multi-thread runtime the callback runs on the worker that sent (the op lives in that
/// worker's ring).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callback_runs_on_the_sending_thread() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let zc = Arc::new(UdpZcSender::new(&sock).unwrap());
    let (_rx, rx_addr) = receiver();
    let mut tasks = Vec::new();
    for i in 0..8u8 {
        let zc = zc.clone();
        tasks.push(tokio::spawn(async move {
            let sent_on = std::thread::current().id();
            let ran_on = Arc::new(Mutex::new(None));
            let (tx, done) = oneshot::channel::<Done>();
            let r = ran_on.clone();
            zc.send(payload(17_000, i), rx_addr, gso(1000), move |res, buf| {
                *r.lock().unwrap() = Some(std::thread::current().id());
                let _ = tx.send((res, buf));
            })
            .unwrap();
            let (res, _) = done.await.unwrap();
            assert_eq!(res.unwrap(), 17_000);
            assert_eq!(*ran_on.lock().unwrap(), Some(sent_on));
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
}

/// A send the kernel refuses still calls back with the error and the buffer (here: more GSO
/// segments than the kernel allows).
#[tokio::test]
async fn refused_send_calls_back_with_the_error() {
    let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let zc = UdpZcSender::new(&sock).unwrap();
    let (_rx, rx_addr) = receiver();
    let data = payload(200 * 100, 1);
    let (res, back) = send_and_wait(&zc, data.clone(), rx_addr, gso(100)).await;
    assert!(res.is_err(), "200 segments: {res:?}");
    assert_eq!(back, data);
}

/// Outside of a runtime nothing is sent and the buffer comes straight back; the callback is
/// dropped without running.
#[test]
fn send_outside_a_runtime_hands_the_buffer_back() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (sock, zc) = rt.block_on(async {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let zc = UdpZcSender::new(&sock).unwrap();
        (sock, zc)
    });
    let dst = sock.local_addr().unwrap();
    let ran = Arc::new(Mutex::new(false));
    let r = ran.clone();
    let data = payload(20_000, 2);
    let Err((e, back)) = std::thread::spawn(move || {
        zc.send(data, dst, gso(1000), move |_, _| *r.lock().unwrap() = true)
    })
    .join()
    .unwrap() else {
        panic!("sent outside of a runtime");
    };
    assert_eq!(e.kind(), std::io::ErrorKind::Other, "{e}");
    assert_eq!(back, payload(20_000, 2));
    assert!(!*ran.lock().unwrap());
    drop(sock);
}
