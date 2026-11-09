//! `sync` feature: IO types are `Send + Sync` and may move between runtime threads.
#![cfg(feature = "sync")]

use std::{
    future::{poll_fn, Future},
    io::{Read, Write},
    mem::MaybeUninit,
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd},
    pin::pin,
    sync::mpsc,
    task::Poll,
    thread,
    time::Duration,
};

use monoio::{
    fs::File,
    io::{AsyncReadRent, AsyncWriteRentExt, Ready},
    net::{TcpListener, TcpStream},
    time::{sleep, timeout},
    uring::{fixed_file_stats, libc},
    IoUringDriver, RuntimeBuilder,
};

const T5: Duration = Duration::from_secs(5);

fn build() -> monoio::Runtime<monoio::time::TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// A listener-side runtime thread: accepts one connection and hands it to the test thread.
fn accept_on_runtime_a() -> (SocketAddr, mpsc::Receiver<TcpStream>) {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        build().block_on(async move {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            addr_tx.send(l.local_addr().unwrap()).unwrap();
            let (s, _) = timeout(T5, l.accept()).await.unwrap().unwrap();
            tx.send(s).unwrap();
        });
    });
    (addr_rx.recv_timeout(T5).unwrap(), rx)
}

fn peer(addr: SocketAddr) -> std::net::TcpStream {
    let p = std::net::TcpStream::connect(addr).unwrap();
    p.set_read_timeout(Some(T5)).unwrap();
    p
}

fn read_exact_std(p: &mut std::net::TcpStream, n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    p.read_exact(&mut v).unwrap();
    v
}

async fn read_n(s: &mut TcpStream, n: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < n {
        let (r, b) = timeout(T5, s.read(vec![0u8; n - got.len()])).await.unwrap();
        let k = r.unwrap();
        assert!(k > 0, "unexpected EOF");
        got.extend_from_slice(&b[..k]);
    }
    got
}

#[test]
fn tcp_stream_moves_between_runtimes() {
    let (addr, rx) = accept_on_runtime_a();
    let mut p = peer(addr);
    let (tx_b, rx_b) = mpsc::channel::<TcpStream>();
    let (tx_a, rx_a) = mpsc::channel::<TcpStream>();
    let (done_tx, done_rx) = mpsc::channel();

    // Runtime A: serves the first request, then ships the stream to B.
    let a = thread::spawn(move || {
        build().block_on(async move {
            let mut s = rx.recv_timeout(T5).unwrap();
            assert_eq!(read_n(&mut s, 4).await, b"ping");
            s.write_all(b"pong".to_vec()).await.0.unwrap();
            tx_b.send(s).unwrap();
            drop(tx_a);
        });
    });
    let b = thread::spawn(move || {
        let s = rx_b.recv_timeout(T5).unwrap();
        build().block_on(async move {
            let mut s = s;
            assert_eq!(read_n(&mut s, 5).await, b"hello");
            s.write_all(b"world".to_vec()).await.0.unwrap();
            drop(s);
            done_tx.send(()).unwrap();
        });
    });
    p.write_all(b"ping").unwrap();
    assert_eq!(read_exact_std(&mut p, 4), b"pong");
    p.write_all(b"hello").unwrap();
    assert_eq!(read_exact_std(&mut p, 5), b"world");
    done_rx.recv_timeout(T5).unwrap();
    let mut rest = Vec::new();
    assert_eq!(p.read_to_end(&mut rest).unwrap(), 0, "peer must see EOF");
    a.join().unwrap();
    b.join().unwrap();
    assert!(rx_a.try_recv().is_err());
}

/// Wait until readable then drain with `try_recv_uninit`; `clear_readiness` on `WouldBlock`.
async fn ready_read(s: &TcpStream, want: usize) -> Vec<u8> {
    let mut got = Vec::new();
    while got.len() < want {
        let ready = timeout(T5, poll_fn(|cx| s.poll_read_ready(cx)))
            .await
            .unwrap()
            .unwrap();
        assert!(ready.is_readable() || ready.is_read_closed(), "{ready:?}");
        let mut buf = [MaybeUninit::<u8>::uninit(); 64];
        match s.try_recv_uninit(&mut buf) {
            Ok(0) => panic!("EOF"),
            Ok(n) => got.extend(buf[..n].iter().map(|b| unsafe { b.assume_init() })),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => s.clear_readiness(ready),
            Err(e) => panic!("{e}"),
        }
    }
    got
}

/// Poll read readiness once with no data there: arms the poll on the current ring.
async fn arm_read_poll(s: &TcpStream) {
    // Readiness starts optimistic: the first syscall says WouldBlock and clears it.
    let mut buf = [MaybeUninit::<u8>::uninit(); 8];
    let e = s.try_recv_uninit(&mut buf).unwrap_err();
    assert_eq!(e.kind(), std::io::ErrorKind::WouldBlock);
    s.clear_readiness(Ready::READABLE);
    let r = timeout(
        Duration::from_millis(50),
        poll_fn(|cx| s.poll_read_ready(cx)),
    )
    .await;
    assert!(r.is_err(), "no data yet, must time out");
}

#[test]
fn readiness_moves_between_runtimes() {
    let (addr, rx) = accept_on_runtime_a();
    let mut p = peer(addr);
    let (to_b, from_a) = mpsc::channel::<TcpStream>();
    let (to_a, from_b) = mpsc::channel::<TcpStream>();
    let (armed_tx, armed_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();

    let a = thread::spawn(move || {
        build().block_on(async move {
            let s = rx.recv_timeout(T5).unwrap();
            arm_read_poll(&s).await;
            to_b.send(s).unwrap();
            // Wait for the stream to come back.
            let s = loop {
                match from_b.try_recv() {
                    Ok(s) => break s,
                    Err(_) => sleep(Duration::from_millis(5)).await,
                }
            };
            armed_tx.send(()).unwrap();
            assert_eq!(ready_read(&s, 3).await, b"two");
            drop(s);
            armed_tx.send(()).unwrap();
        });
    });
    let b = thread::spawn(move || {
        let s = from_a.recv_timeout(T5).unwrap();
        build().block_on(async move {
            let readn = async { assert_eq!(ready_read(&s, 3).await, b"one") };
            let sig = async {
                sleep(Duration::from_millis(50)).await;
                go_tx.send(()).unwrap();
            };
            monoio::join!(readn, sig);
            // After the data was drained the next wait must block again, then move back.
            arm_read_poll(&s).await;
            to_a.send(s).unwrap();
        });
    });
    // Nothing is sent until the stream has been armed on A and moved to B.
    thread::sleep(Duration::from_millis(300));
    p.write_all(b"one").unwrap();
    go_rx.recv_timeout(T5).unwrap();
    armed_rx.recv_timeout(T5).unwrap();
    p.write_all(b"two").unwrap();
    armed_rx.recv_timeout(T5).unwrap();
    a.join().unwrap();
    b.join().unwrap();
    let mut rest = Vec::new();
    assert_eq!(p.read_to_end(&mut rest).unwrap(), 0);
}

/// `readable()` armed on runtime A (pending, then dropped by a timeout), the stream moved to
/// runtime B: B's `readable()` arms its own `POLL_ADD` on B's ring (A's is released on A),
/// and the peer's write wakes B.
#[cfg(feature = "metrics")]
#[test]
fn ready_rearms_on_polling_ring() {
    use monoio::io_uring::opcode;

    let (addr, rx) = accept_on_runtime_a();
    let mut p = peer(addr);
    let (to_b, from_a) = mpsc::channel::<TcpStream>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<()>();

    let a = thread::spawn(move || {
        build().block_on(async move {
            let s = rx.recv_timeout(T5).unwrap();
            monoio::reset_driver_stats();
            let r = timeout(Duration::from_millis(50), s.readable()).await;
            assert!(r.is_err(), "no data yet, must time out");
            assert_eq!(
                monoio::driver_stats().ops_by_opcode[opcode::PollAdd::CODE as usize],
                1,
                "armed on A"
            );
            to_b.send(s).unwrap();
            // Stay alive to run the release of A's poll, posted by B.
            while matches!(done_rx.try_recv(), Err(mpsc::TryRecvError::Empty)) {
                sleep(Duration::from_millis(5)).await;
            }
        });
    });
    let b = thread::spawn(move || {
        let s = from_a.recv_timeout(T5).unwrap();
        build().block_on(async move {
            monoio::reset_driver_stats();
            let wait = async { timeout(T5, s.readable()).await.unwrap().unwrap() };
            let sig = async {
                sleep(Duration::from_millis(30)).await;
                assert_eq!(
                    monoio::driver_stats().ops_by_opcode[opcode::PollAdd::CODE as usize],
                    1,
                    "re-armed on B"
                );
                go_tx.send(()).unwrap();
            };
            monoio::join!(wait, sig);
            let mut buf = [0u8; 8];
            assert_eq!(s.try_recv(&mut buf).unwrap(), 2);
            assert_eq!(&buf[..2], b"hi");
            drop(s);
        });
        done_tx.send(()).unwrap();
    });
    go_rx.recv_timeout(T5).unwrap();
    p.write_all(b"hi").unwrap();
    b.join().unwrap();
    a.join().unwrap();
    let mut rest = Vec::new();
    assert_eq!(p.read_to_end(&mut rest).unwrap(), 0, "peer must see EOF");
}

fn fd_valid(fd: i32) -> bool {
    unsafe { libc::fcntl(fd, libc::F_GETFD) != -1 }
}

#[test]
fn drop_on_foreign_thread_closes_once() {
    let (addr, rx) = accept_on_runtime_a();
    let mut p = peer(addr);
    let (s_tx, s_rx) = mpsc::channel::<TcpStream>();
    let (dropped_tx, dropped_rx) = mpsc::channel::<()>();
    let (files_tx, files_rx) = mpsc::channel::<()>();

    let a = thread::spawn(move || {
        build().block_on(async move {
            let mut s = rx.recv_timeout(T5).unwrap();
            {
                let mut fut = pin!(s.read(vec![0u8; 16]));
                poll_fn(|cx| {
                    assert!(fut.as_mut().poll(cx).is_pending());
                    Poll::Ready(())
                })
                .await;
                // `fut` is dropped here with the op in flight.
            }
            s_tx.send(s).unwrap();
            sleep(Duration::from_millis(100)).await;
            while dropped_rx.try_recv().is_err() {
                sleep(Duration::from_millis(10)).await;
            }
            sleep(Duration::from_millis(100)).await;
            files_tx.send(()).unwrap();
            sleep(Duration::from_millis(100)).await;
        });
    });
    let s = s_rx.recv_timeout(T5).unwrap();
    thread::spawn(move || drop(s)).join().unwrap();
    let mut buf = [0u8; 8];
    assert_eq!(p.read(&mut buf).unwrap(), 0, "peer must see EOF");
    let files: Vec<_> = (0..4)
        .map(|_| std::fs::File::open("/dev/null").unwrap())
        .collect();
    dropped_tx.send(()).unwrap();
    files_rx.recv_timeout(T5).unwrap();
    for f in &files {
        assert!(
            fd_valid(f.as_raw_fd()),
            "fd {} was closed by a double close",
            f.as_raw_fd()
        );
    }
    a.join().unwrap();
    for f in &files {
        assert!(
            fd_valid(f.as_raw_fd()),
            "fd {} closed after A ended",
            f.as_raw_fd()
        );
    }
}

#[test]
fn close_with_another_handle_returns() {
    // A pipe read end as a `File`: a read_at on it stays in flight (handle 2) while `close`
    // is called on the file (handle 1).
    let mut fds = [0i32; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    let rd = unsafe { std::fs::File::from_raw_fd(fds[0]) };
    let mut wr = unsafe { std::fs::File::from_raw_fd(fds[1]) };
    let rd_fd = rd.as_raw_fd();
    build().block_on(async move {
        let file = File::from_std(rd).unwrap();
        let fut = file.read_at_op(vec![0u8; 8], 0);
        let mut fut = Box::pin(fut);
        poll_fn(|cx| {
            assert!(fut.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        // `close` gives up its handle and waits for the last one (the in-flight op); it
        // returns once the close is pushed. Run it next to the code that finishes the op.
        let closer = timeout(T5, file.close());
        let finisher = async {
            sleep(Duration::from_millis(50)).await;
            assert!(fd_valid(rd_fd), "fd closed while an op was in flight");
            wr.write_all(b"x").unwrap();
            let (r, b) = timeout(T5, &mut fut).await.unwrap();
            assert_eq!(r.unwrap(), 1);
            assert_eq!(b[0], b'x');
            drop(fut);
        };
        let (r, ()) = monoio::join!(closer, finisher);
        assert!(r.expect("close never returned").is_ok());
        // Let the queued close run; then the write end sees EPIPE.
        sleep(Duration::from_millis(100)).await;
        let mut closed = false;
        for _ in 0..20 {
            if wr.write_all(b"y").is_err() {
                closed = true;
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
        assert!(closed, "read end was never closed");
    });
}

#[test]
fn fixed_slot_stream_on_foreign_ring() {
    let (addr_tx, addr_rx) = mpsc::channel();
    let (to_b, from_a) = mpsc::channel::<TcpStream>();
    let (back_tx, back_rx) = mpsc::channel::<()>();
    let (stats_tx, stats_rx) = mpsc::channel::<(u32, u32)>();
    let a = thread::spawn(move || {
        let mut rt = match RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .with_fixed_files(16)
            .build()
        {
            Ok(rt) => rt,
            Err(e) => {
                eprintln!("skipped: {e}");
                addr_tx.send(None).unwrap();
                return;
            }
        };
        rt.block_on(async move {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            addr_tx.send(Some(l.local_addr().unwrap())).unwrap();
            let (s, _) = timeout(T5, l.accept()).await.unwrap().unwrap();
            let base = fixed_file_stats().unwrap().in_use;
            s.register_fixed().unwrap();
            assert!(s.is_fixed());
            let used = fixed_file_stats().unwrap().in_use;
            assert_eq!(used, base + 1);
            to_b.send(s).unwrap();
            while back_rx.try_recv().is_err() {
                sleep(Duration::from_millis(10)).await;
            }
            sleep(Duration::from_millis(100)).await;
            stats_tx
                .send((base, fixed_file_stats().unwrap().in_use))
                .unwrap();
        });
    });
    let Some(addr) = addr_rx.recv_timeout(T5).unwrap() else {
        return;
    };
    let mut p = peer(addr);
    let b = thread::spawn(move || {
        let s = from_a.recv_timeout(T5).unwrap();
        build().block_on(async move {
            let mut s = s;
            assert_eq!(read_n(&mut s, 3).await, b"abc");
            s.write_all(b"xyz".to_vec()).await.0.unwrap();
            drop(s);
            sleep(Duration::from_millis(50)).await;
            back_tx.send(()).unwrap();
        });
    });
    p.write_all(b"abc").unwrap();
    assert_eq!(read_exact_std(&mut p, 3), b"xyz");
    let mut rest = Vec::new();
    assert_eq!(p.read_to_end(&mut rest).unwrap(), 0);
    let (base, after) = stats_rx.recv_timeout(T5).unwrap();
    assert_eq!(after, base, "fixed slot not released on its own ring");
    a.join().unwrap();
    b.join().unwrap();
}

type BoxFut = Box<dyn Future<Output = ()> + Send>;

#[test]
fn timer_and_stream_in_spawned_send_future() {
    let (addr, rx) = accept_on_runtime_a();
    let mut p = peer(addr);
    let (ftx, frx) = mpsc::channel::<BoxFut>();
    let a = thread::spawn(move || {
        build().block_on(async move {
            let s = rx.recv_timeout(T5).unwrap();
            let fut: BoxFut = Box::new(async move {
                let s = s;
                let sl = sleep(Duration::from_millis(20));
                let mut sl = pin!(sl);
                // Hold the stream and the timer across an await.
                poll_fn(|cx| sl.as_mut().poll(cx)).await;
                // Ring ops (`write_all`, `read`) are tied to their ring and not `Send`, so a
                // movable future uses readiness and non-blocking calls.
                loop {
                    let r = poll_fn(|cx| s.poll_write_ready(cx)).await.unwrap();
                    match s.try_send(b"late") {
                        Ok(4) => break,
                        Ok(n) => panic!("short send {n}"),
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            s.clear_readiness(r)
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
                sleep(Duration::from_millis(10)).await;
                assert_eq!(ready_read(&s, 2).await, b"ok");
            });
            ftx.send(fut).unwrap();
        });
    });
    let b = thread::spawn(move || {
        let fut = frx.recv_timeout(T5).unwrap();
        build().block_on(Box::into_pin(fut));
    });
    assert_eq!(read_exact_std(&mut p, 4), b"late");
    p.write_all(b"ok").unwrap();
    a.join().unwrap();
    b.join().unwrap();
}
