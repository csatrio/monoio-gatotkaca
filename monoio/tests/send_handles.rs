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

/// Issue #54: two runtimes wait on `readable()` of ONE socket at the same time, round after
/// round, the datagram's consumer alternating between them. The read poll must not ping-pong
/// between the two rings (each move costs a `POLL_ADD` on the new ring and an `AsyncCancel`
/// on the old one): over all the rounds the totals stay bounded by a constant.
#[cfg(feature = "metrics")]
#[test]
fn two_runtimes_wait_same_direction_bounded_poll_adds() {
    use std::sync::Arc;

    use monoio::{io::Interest, io_uring::opcode, net::udp::UdpSocket};

    const ROUNDS: usize = 50;

    enum Up {
        Parked,
        Woke,
        Cleared,
        Stats { poll_add: u64, cancel: u64 },
        Dropped,
    }
    enum Ctl {
        Consume,
        Next,
        Exit,
    }

    fn recv_now(s: &UdpSocket, buf: &mut [u8]) -> std::io::Result<usize> {
        // SAFETY: `buf` is valid for writes of `buf.len()` bytes for the whole call; `s`
        // keeps the fd open.
        let n = unsafe {
            libc::recv(
                s.as_raw_fd(),
                buf.as_mut_ptr().cast(),
                buf.len(),
                libc::MSG_DONTWAIT,
            )
        };
        if n < 0 {
            Err(std::io::Error::last_os_error())
        } else {
            Ok(n as usize)
        }
    }

    fn would_block<T>(r: &std::io::Result<T>) -> bool {
        matches!(r, Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
    }

    let (sock_tx, sock_rx) = mpsc::channel::<Arc<UdpSocket>>();
    let (addr_tx, addr_rx) = mpsc::channel::<SocketAddr>();
    let mut handles = Vec::new();
    let mut ctls = Vec::new();
    let mut ups = Vec::new();
    let mut sock_rx = Some(sock_rx);
    for id in 0..2usize {
        let (ctl_tx, ctl_rx) = mpsc::channel::<Ctl>();
        let (up_tx, up_rx) = mpsc::channel::<Up>();
        ctls.push(ctl_tx);
        ups.push(up_rx);
        let sock_tx = sock_tx.clone();
        let addr_tx = addr_tx.clone();
        let sock_rx = if id == 1 { sock_rx.take() } else { None };
        handles.push(thread::spawn(move || {
            build().block_on(async move {
                // Runtime 0 creates the socket and shares it with runtime 1.
                let s = if id == 0 {
                    let s = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
                    addr_tx.send(s.local_addr().unwrap()).unwrap();
                    sock_tx.send(s.clone()).unwrap();
                    s
                } else {
                    sock_rx.unwrap().recv_timeout(T5).unwrap()
                };
                monoio::reset_driver_stats();
                let mut buf = [0u8; 64];
                for round in 0..ROUNDS {
                    // Park: `readable()` must go to the kernel (Pending) before the datagram is
                    // sent. A stale event folded late may show as a spurious READABLE: it is
                    // cleared by the `WouldBlock` (nothing was sent yet) and the wait retried.
                    let mut tries = 0;
                    let fut = loop {
                        let mut fut = Box::pin(s.readable());
                        let first = poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await;
                        match first {
                            Poll::Pending => break fut,
                            Poll::Ready(r) => {
                                r.unwrap();
                                assert!(
                                    would_block(
                                        &s.try_io(Interest::READABLE, || recv_now(&s, &mut buf))
                                    ),
                                    "rt {id} round {round}: no datagram was sent yet"
                                );
                                tries += 1;
                                assert!(tries < 100, "rt {id} round {round}: never pending");
                            }
                        }
                    };
                    up_tx.send(Up::Parked).unwrap();
                    timeout(T5, fut)
                        .await
                        .unwrap_or_else(|_| panic!("rt {id} round {round}: not woken"))
                        .unwrap();
                    up_tx.send(Up::Woke).unwrap();
                    // Both woke; the consumer reads the datagram and clears on WouldBlock.
                    if round % 2 == id {
                        assert!(matches!(ctl_rx.recv_timeout(T5).unwrap(), Ctl::Consume));
                        let n = s
                            .try_io(Interest::READABLE, || recv_now(&s, &mut buf))
                            .unwrap();
                        assert_eq!(&buf[..n], &[round as u8]);
                        assert!(would_block(
                            &s.try_io(Interest::READABLE, || recv_now(&s, &mut buf))
                        ));
                        up_tx.send(Up::Cleared).unwrap();
                    }
                    assert!(matches!(ctl_rx.recv_timeout(T5).unwrap(), Ctl::Next));
                }
                // Let releases posted by the other runtime run on this ring before counting.
                sleep(Duration::from_millis(100)).await;
                let st = monoio::driver_stats();
                up_tx
                    .send(Up::Stats {
                        poll_add: st.ops_by_opcode[opcode::PollAdd::CODE as usize],
                        // The driver's own cancels (a released poll) are pushed straight to
                        // the SQ and counted in `cancels_pushed`, not per opcode.
                        cancel: st.ops_by_opcode[opcode::AsyncCancel::CODE as usize]
                            + st.cancels_pushed,
                    })
                    .unwrap();
                drop(s);
                up_tx.send(Up::Dropped).unwrap();
                // Stay alive to run a release the other runtime's last drop posts here.
                loop {
                    match ctl_rx.try_recv() {
                        Ok(Ctl::Exit) | Err(mpsc::TryRecvError::Disconnected) => break,
                        _ => sleep(Duration::from_millis(5)).await,
                    }
                }
            });
        }));
    }
    drop((sock_tx, addr_tx));

    let addr = addr_rx.recv_timeout(T5).unwrap();
    let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let up = |id: usize| ups[id].recv_timeout(T5).unwrap();
    for round in 0..ROUNDS {
        for id in 0..2 {
            assert!(matches!(up(id), Up::Parked), "round {round}");
        }
        assert_eq!(sender.send_to(&[round as u8], addr).unwrap(), 1);
        for id in 0..2 {
            assert!(matches!(up(id), Up::Woke), "round {round}");
        }
        let consumer = round % 2;
        ctls[consumer].send(Ctl::Consume).unwrap();
        assert!(matches!(up(consumer), Up::Cleared), "round {round}");
        for ctl in &ctls {
            ctl.send(Ctl::Next).unwrap();
        }
    }
    let mut stats = Vec::new();
    for id in 0..2 {
        match up(id) {
            Up::Stats { poll_add, cancel } => stats.push((poll_add, cancel)),
            _ => panic!("rt {id}: expected stats"),
        }
    }
    for id in 0..2 {
        assert!(matches!(up(id), Up::Dropped));
    }
    thread::sleep(Duration::from_millis(50));
    for ctl in &ctls {
        ctl.send(Ctl::Exit).unwrap();
    }
    for h in handles {
        h.join().unwrap();
    }
    let poll_adds: u64 = stats.iter().map(|s| s.0).sum();
    let cancels: u64 = stats.iter().map(|s| s.1).sum();
    eprintln!("per runtime (POLL_ADD, AsyncCancel): {stats:?}");
    assert!(
        poll_adds <= 4,
        "{poll_adds} POLL_ADDs over {ROUNDS} rounds: the poll ping-pongs between the rings \
         {stats:?}"
    );
    assert!(
        cancels <= 2,
        "{cancels} AsyncCancels over {ROUNDS} rounds: the poll ping-pongs between the rings \
         {stats:?}"
    );
}

/// Issue #1338: two runtimes loop `try_send`/`try_recv` on ONE shared socket (an
/// `Arc<AsyncFd>`) and never await readiness. Each `WouldBlock` folds and arms a poll on the
/// caller's ring with no waiter (#1317); that arm must not let the other ring's poll go, or the
/// two rings take turns arming (a `POLL_ADD` and a cancel per call). Each ring keeps its own
/// poll: the datagrams still flow both ways after `WouldBlock`s, and the totals stay bounded.
#[cfg(feature = "metrics")]
#[test]
fn two_runtimes_try_io_same_socket_bounded_poll_adds() {
    use std::{
        os::unix::net::UnixDatagram,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc, Barrier,
        },
    };

    use monoio::{
        io::{AsyncFd, Interest},
        io_uring::opcode,
    };

    const CALLS: usize = 2000;

    #[derive(Debug, Default)]
    struct Counts {
        poll_add: u64,
        cancel: u64,
        would_block: usize,
        sent_after_would_block: usize,
        recvd_after_would_block: usize,
    }

    let (a, peer) = UnixDatagram::pair().unwrap();
    a.set_nonblocking(true).unwrap();
    // A small send buffer: a few datagrams in the peer's queue make `send` block, so both
    // runtimes see `WouldBlock` on the write direction again and again.
    let small: libc::c_int = 4096;
    // SAFETY: `a` is an open socket for the whole call; the option value is a valid `c_int`
    // of the given length.
    let rc = unsafe {
        libc::setsockopt(
            a.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&small as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());

    // Every 5 ms the peer drains what the runtimes sent and sends one datagram back: in
    // between, the runtimes fill the send buffer and see `WouldBlock`.
    let stop = Arc::new(AtomicBool::new(false));
    let peer_thread = {
        let stop = stop.clone();
        thread::spawn(move || {
            peer.set_nonblocking(true).unwrap();
            let mut buf = [0u8; 1024];
            let mut drained = 0usize;
            while !stop.load(Ordering::Relaxed) {
                thread::sleep(Duration::from_millis(5));
                while peer.recv(&mut buf).is_ok() {
                    drained += 1;
                }
                let _ = peer.send(b"back");
            }
            drained
        })
    };

    let (fd_tx, fd_rx) = mpsc::channel::<Arc<AsyncFd<UnixDatagram>>>();
    let start = Arc::new(Barrier::new(2));
    let done = Arc::new(Barrier::new(2));
    let mut fd_rx = Some(fd_rx);
    let mut a = Some(a);
    let handles: Vec<_> = (0..2usize)
        .map(|id| {
            let fd_tx = fd_tx.clone();
            let (a, fd_rx) = if id == 0 {
                (a.take(), None)
            } else {
                (None, fd_rx.take())
            };
            let (start, done) = (start.clone(), done.clone());
            thread::spawn(move || {
                build().block_on(async move {
                    // Runtime 0 wraps the socket and shares it with runtime 1.
                    let s = match a {
                        Some(a) => {
                            let s = Arc::new(AsyncFd::new(a).unwrap());
                            fd_tx.send(s.clone()).unwrap();
                            s
                        }
                        None => fd_rx.unwrap().recv_timeout(T5).unwrap(),
                    };
                    drop(fd_tx);
                    start.wait();
                    monoio::reset_driver_stats();
                    let mut c = Counts::default();
                    let mut buf = [0u8; 64];
                    let mut blocked = (false, false);
                    for _ in 0..CALLS {
                        match s.try_io(Interest::WRITABLE, |s| s.send(&[id as u8; 512])) {
                            Ok(_) => c.sent_after_would_block += usize::from(blocked.0),
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                c.would_block += 1;
                                blocked.0 = true;
                            }
                            Err(e) => panic!("rt {id}: send: {e}"),
                        }
                        match s.try_io(Interest::READABLE, |s| s.recv(&mut buf)) {
                            Ok(_) => c.recvd_after_would_block += usize::from(blocked.1),
                            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                                c.would_block += 1;
                                blocked.1 = true;
                            }
                            Err(e) => panic!("rt {id}: recv: {e}"),
                        }
                        // Lets this ring run (reap the polls' CQEs, run posted releases).
                        sleep(Duration::from_micros(100)).await;
                    }
                    // Let releases posted by the other runtime run on this ring before counting.
                    sleep(Duration::from_millis(50)).await;
                    let st = monoio::driver_stats();
                    c.poll_add = st.ops_by_opcode[opcode::PollAdd::CODE as usize];
                    // The driver's own cancels (a released poll) are pushed straight to the SQ
                    // and counted in `cancels_pushed`, not per opcode.
                    c.cancel =
                        st.ops_by_opcode[opcode::AsyncCancel::CODE as usize] + st.cancels_pushed;
                    // Both counted before either drops its handle (the last drop releases all).
                    done.wait();
                    drop(s);
                    c
                })
            })
        })
        .collect();
    drop(fd_tx);
    let counts: Vec<Counts> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    stop.store(true, Ordering::Relaxed);
    let drained = peer_thread.join().unwrap();
    eprintln!("per runtime: {counts:?}; the peer received {drained}");

    for (id, c) in counts.iter().enumerate() {
        assert!(
            c.sent_after_would_block > 0 && c.recvd_after_would_block > 0,
            "rt {id}: try_io must see the kernel's events after a WouldBlock without a waiter: \
             {c:?}"
        );
    }
    let poll_adds: u64 = counts.iter().map(|c| c.poll_add).sum();
    let cancels: u64 = counts.iter().map(|c| c.cancel).sum();
    let would_blocks: usize = counts.iter().map(|c| c.would_block).sum();
    // One poll per direction per ring; a margin for a multishot poll the kernel ended.
    assert!(
        poll_adds <= 8,
        "{poll_adds} POLL_ADDs over {would_blocks} WouldBlocks: the polls ping-pong between \
         the rings {counts:?}"
    );
    assert!(
        cancels <= 4,
        "{cancels} cancels over {would_blocks} WouldBlocks: the polls ping-pong between the \
         rings {counts:?}"
    );
}
