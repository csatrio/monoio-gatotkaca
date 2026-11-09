//! Driver shutdown (E19): dropping the runtime drains the ring before its op table goes.
//!
//! Invariants exercised (each test names its own):
//! - I1 op data the kernel may still use is never freed early;
//! - I2 nothing is woken during the drain (a task woken without its runtime panics, so a test
//!   that ends without a panic is evidence);
//! - I3 after the runtime is dropped no fd it owned is left open (sockets, listeners, the
//!   io_uring fd itself);
//! - I4 the cycles slot -> waker -> task -> op -> `Rc<UringInner>` (and op data -> `BufRing` ->
//!   driver) are broken;
//! - I5 the drop ends quickly.
//!
//! Every test runs its runtime on a fresh thread and compares the process fd table (and the
//! number of `anon_inode:[io_uring]` entries in it) with a baseline taken before the runtime was
//! built. The fd table is shared by the whole process, so all tests hold `SERIAL`: they run one
//! at a time even with the default parallel test threads.
//!
//! `E19_N` sets the connection count of `inflight_recvs_are_drained` (default 1000), e.g. 100
//! under valgrind.

use std::{
    future::{poll_fn, Future},
    io::Read,
    mem::MaybeUninit,
    pin::Pin,
    sync::{Mutex, MutexGuard},
    task::Poll,
    time::{Duration, Instant},
};

use monoio::{
    io::{AsyncReadRent, AsyncWriteRentExt},
    net::{AcceptFlags, TcpListener, TcpStream},
    time::TimeDriver,
    IoUringDriver, Runtime, RuntimeBuilder,
};

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL.lock().unwrap_or_else(|e| e.into_inner())
}

/// Open fds of the process, and how many of them are io_uring rings.
fn fd_counts() -> (usize, usize) {
    let (mut fds, mut rings) = (0, 0);
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        fds += 1;
        if let Ok(target) = std::fs::read_link(entry.path()) {
            if target.to_str() == Some("anon_inode:[io_uring]") {
                rings += 1;
            }
        }
    }
    // `read_dir` holds one fd of its own while iterating: not ours, don't count it.
    (fds - 1, rings)
}

fn build() -> Runtime<TimeDriver<IoUringDriver>> {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .build()
        .unwrap()
}

/// Run `f` on a fresh thread (clean thread-locals), re-raising its panic.
fn on_thread<R: Send + 'static>(f: impl FnOnce() -> R + Send + 'static) -> R {
    match std::thread::spawn(f).join() {
        Ok(r) => r,
        Err(e) => std::panic::resume_unwind(e),
    }
}

/// Drop `rt` and return how long it took.
fn timed_drop<D>(rt: Runtime<D>) -> Duration {
    let start = Instant::now();
    drop(rt);
    start.elapsed()
}

/// Poll `f` once, without waiting.
async fn poll_once<F: Future + Unpin>(f: &mut F) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(Pin::new(&mut *f).poll(cx))).await
}

/// `n` accepted server streams, and the std client ends (owned by the test, not the runtime).
async fn connections(n: usize) -> (Vec<TcpStream>, Vec<std::net::TcpStream>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let (mut servers, mut clients) = (Vec::with_capacity(n), Vec::with_capacity(n));
    for _ in 0..n {
        clients.push(std::net::TcpStream::connect(addr).unwrap());
        servers.push(listener.accept().await.unwrap().0);
    }
    (servers, clients)
}

fn env_n(default: usize) -> usize {
    std::env::var("E19_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// 1. I3, I4, I5 (and I2): `E19_N` (1000) tasks parked on a rent `read` (io_uring recv) that
///    never completes, their `JoinHandle`s dropped. The runtime drop frees the tasks, closes
///    every server socket and the ring, and is fast.
#[test]
fn inflight_recvs_are_drained() {
    let _serial = serial();
    let n = env_n(1000);
    let (base, after, took) = on_thread(move || {
        let base = fd_counts();
        let mut rt = build();
        let clients = rt.block_on(async move {
            let (servers, clients) = connections(n).await;
            for mut s in servers {
                drop(monoio::spawn(async move {
                    let (r, _buf) = s.read(vec![0u8; 4096]).await;
                    r
                }));
            }
            monoio::time::sleep(Duration::from_millis(50)).await;
            clients
        });
        let took = timed_drop(rt);
        drop(clients);
        (base, fd_counts(), took)
    });
    eprintln!(
        "inflight_recvs_are_drained: n={n} drop took {took:?}, base {base:?}, after {after:?}"
    );
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
    assert!(took < Duration::from_secs(1), "runtime drop took {took:?}");
}

/// One runtime with `n` tasks parked in the readiness API (`poll_ready`: `poll_read_ready`
/// and `try_recv_uninit`, else `readable()`), handles dropped; returns (baseline, after, drop
/// time).
fn readiness_case(n: usize, poll_ready: bool) -> ((usize, usize), (usize, usize), Duration) {
    on_thread(move || {
        let base = fd_counts();
        let mut rt = build();
        let clients = rt.block_on(async move {
            let (servers, clients) = connections(n).await;
            for s in servers {
                if poll_ready {
                    drop(monoio::spawn(async move {
                        loop {
                            poll_fn(|cx| s.poll_read_ready(cx)).await?;
                            let mut b = [MaybeUninit::<u8>::uninit(); 64];
                            match s.try_recv_uninit(&mut b) {
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                                r => return r.map(|_| ()),
                            }
                        }
                    }));
                } else {
                    drop(monoio::spawn(async move { s.readable().await }));
                }
            }
            monoio::time::sleep(Duration::from_millis(50)).await;
            clients
        });
        let took = timed_drop(rt);
        drop(clients);
        (base, fd_counts(), took)
    })
}

/// 2. I3, I4 (and I2): 100 tasks parked in the readiness API, whose multishot `POLL_ADD`s stay
///    armed: 50 in `readable()` (waiter list), then 50 in `poll_read_ready` (dedicated slot),
///    each on its own runtime. The drop closes every socket.
#[test]
fn readiness_waiters_are_drained() {
    let _serial = serial();
    let readable = readiness_case(50, false);
    eprintln!("readiness_waiters_are_drained: readable(): {readable:?}");
    let poll_ready = readiness_case(50, true);
    eprintln!("readiness_waiters_are_drained: poll_read_ready: {poll_ready:?}");
    assert_eq!(
        readable.1, readable.0,
        "readable(): (fds, io_uring fds) after drop != baseline"
    );
    assert_eq!(
        poll_ready.1, poll_ready.0,
        "poll_read_ready: (fds, io_uring fds) after drop != baseline"
    );
}

/// 3. I3, I4: a task parked in a multishot accept stream, owning the listener: after the
///    runtime drop the listener fd is closed (a connect is refused) and the ring is gone.
#[test]
fn multishot_accept_listener_is_closed() {
    let _serial = serial();
    let (base, after, addr, took) = on_thread(|| {
        let base = fd_counts();
        let mut rt = build();
        let addr = rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            drop(monoio::spawn(async move {
                let mut incoming = listener.accept_multi(AcceptFlags::CLOEXEC).unwrap();
                let first = incoming.next().await;
                drop(listener);
                first.map(|r| r.map(|_| ()))
            }));
            monoio::time::sleep(Duration::from_millis(20)).await;
            addr
        });
        let took = timed_drop(rt);
        (base, fd_counts(), addr, took)
    });
    eprintln!(
        "multishot_accept_listener_is_closed: drop took {took:?}, base {base:?}, after {after:?}"
    );
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
    let err = std::net::TcpStream::connect(addr).expect_err("listener still accepts");
    assert_eq!(err.kind(), std::io::ErrorKind::ConnectionRefused);
}

/// Provided buffer rings need Linux 5.19.
fn buf_ring(bgid: u16) -> Option<monoio::uring::BufRing> {
    match monoio::uring::BufRing::new(bgid, 8, 4096) {
        Ok(r) => Some(r),
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOSYS)) => {
            eprintln!("skipped: provided buffer rings unsupported: {e}");
            None
        }
        Err(e) => panic!("{e}"),
    }
}

/// 4a. I4, I1, I3: a buffer-select recv (no data) whose op data holds a `BufRing` clone is
///     dropped in flight; the slot keeps the data (and with it the driver). After the runtime
///     drop the io_uring fd is gone.
#[test]
fn dropped_op_holding_buf_ring_frees_the_ring() {
    use monoio::io_uring::{opcode, squeue, types};
    use std::os::fd::AsRawFd;
    let _serial = serial();
    let (base, after, took) = on_thread(|| {
        let base = fd_counts();
        let (a, b) = std::os::unix::net::UnixStream::pair().unwrap();
        let mut rt = build();
        rt.block_on(async {
            let Some(ring) = buf_ring(7) else { return };
            let entry = opcode::Recv::new(types::Fd(a.as_raw_fd()), std::ptr::null_mut(), 0)
                .buf_group(ring.group())
                .build()
                .flags(squeue::Flags::BUFFER_SELECT);
            // SAFETY: the fd outlives the runtime; the op points at no caller memory.
            let mut op = unsafe { monoio::uring::submit(entry, ring.clone()) }.unwrap();
            assert!(poll_once(&mut op).await.is_pending());
            monoio::time::sleep(Duration::from_millis(10)).await;
            drop(op);
            drop(ring);
        });
        let took = timed_drop(rt);
        drop((a, b));
        (base, fd_counts(), took)
    });
    eprintln!("dropped_op_holding_buf_ring: drop took {took:?}, base {base:?}, after {after:?}");
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
}

/// 4b. I4, I3: a task parked in a multishot recv (`recv_multi`) on a `BufRing`, owning the
///     stream; its handle and our ring handle dropped. After the runtime drop all is closed.
#[test]
fn parked_recv_multi_on_buf_ring_is_freed() {
    let _serial = serial();
    let (base, after, took) = on_thread(|| {
        let base = fd_counts();
        let mut rt = build();
        let clients = rt.block_on(async {
            let Some(ring) = buf_ring(8) else {
                return Vec::new();
            };
            let (servers, clients) = connections(4).await;
            for s in servers {
                let ring = ring.clone();
                drop(monoio::spawn(async move {
                    let mut items = s.recv_multi(&ring).unwrap();
                    drop(ring);
                    items.next().await.map(|r| r.map(|b| b.len()))
                }));
            }
            drop(ring);
            monoio::time::sleep(Duration::from_millis(20)).await;
            clients
        });
        let took = timed_drop(rt);
        drop(clients);
        (base, fd_counts(), took)
    });
    eprintln!("parked_recv_multi_on_buf_ring: drop took {took:?}, base {base:?}, after {after:?}");
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
}

/// 5. I1 (issue #49): a staged `File` write (borrowed mode, no `poll_flush`) still in flight
///    when `block_on` returns lands in full once the runtime is dropped. 20 rounds.
#[test]
fn staged_write_lands_at_runtime_drop() {
    const LEN: usize = 4 << 20;
    let _serial = serial();
    for round in 0..20 {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_owned();
        let data: Vec<u8> = (0..LEN).map(|i| (i * 31 + i / 4093) as u8).collect();
        let expect = data.clone();
        let (base, after, took) = on_thread(move || {
            let base = fd_counts();
            let mut rt = build();
            rt.block_on(async move {
                let mut file = monoio::fs::File::create(&path).await.unwrap();
                file.set_max_buf_size(LEN);
                let mut off = 0;
                while off < LEN {
                    off += poll_fn(|cx| file.poll_write(cx, &data[off..]))
                        .await
                        .unwrap();
                }
                // No flush: the write is in flight when the file and `block_on` go.
            });
            let took = timed_drop(rt);
            (base, fd_counts(), took)
        });
        let mut got = Vec::new();
        std::fs::File::open(tmp.path())
            .unwrap()
            .read_to_end(&mut got)
            .unwrap();
        assert_eq!(
            got.len(),
            LEN,
            "round {round}: file length (drop took {took:?})"
        );
        assert!(got == expect, "round {round}: file content differs");
        assert_eq!(
            after, base,
            "round {round}: (fds, io_uring fds) != baseline"
        );
    }
}

/// 6. I1, I2, I3: an op future polled once (SQE pushed) is moved out of `block_on` and dropped
///    after its runtime: no panic, and then the fds and the ring are gone.
#[test]
fn op_future_outliving_its_runtime() {
    let _serial = serial();
    let (base, after) = on_thread(|| {
        let base = fd_counts();
        let mut rt = build();
        let (fut, clients) = rt.block_on(async {
            let (mut servers, clients) = connections(1).await;
            let mut s = servers.pop().unwrap();
            let mut fut: Pin<Box<dyn Future<Output = std::io::Result<usize>>>> =
                Box::pin(async move { s.read(vec![0u8; 4096]).await.0 });
            assert!(poll_once(&mut fut).await.is_pending());
            (fut, clients)
        });
        let took = timed_drop(rt);
        eprintln!("op_future_outliving_its_runtime: runtime drop took {took:?}");
        let start = Instant::now();
        drop(fut);
        eprintln!(
            "op_future_outliving_its_runtime: future drop took {:?}",
            start.elapsed()
        );
        drop(clients);
        (base, fd_counts())
    });
    eprintln!("op_future_outliving_its_runtime: base {base:?}, after {after:?}");
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after runtime and future drop != baseline"
    );
}

/// 7. Informational, I3/I4 through the timer wheel: a task parked on a one hour `sleep`
///    holding a `TcpStream`. A leak here would come from the timer, not from the ring drain.
///    Ignored: it fails (the stream's fd stays open): the timer entry keeps the task's waker,
///    the task keeps the `Sleep` and the entry, and dropping the wheel does not take the
///    wakers out, so the cycle is never broken.
#[test]
#[ignore = "known leak through the timer wheel (not the ring drain), see the doc comment"]
fn task_parked_on_sleep_holding_stream() {
    let _serial = serial();
    let (base, after, took) = on_thread(|| {
        let base = fd_counts();
        let mut rt = build();
        let clients = rt.block_on(async {
            let (mut servers, clients) = connections(1).await;
            let s = servers.pop().unwrap();
            drop(monoio::spawn(async move {
                monoio::time::sleep(Duration::from_secs(3600)).await;
                drop(s);
            }));
            monoio::time::sleep(Duration::from_millis(20)).await;
            clients
        });
        let took = timed_drop(rt);
        drop(clients);
        (base, fd_counts(), took)
    });
    eprintln!(
        "task_parked_on_sleep_holding_stream: drop took {took:?}, base {base:?}, after {after:?}"
    );
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
}

/// 8. I2, and the thread-keyed tables (ring registry, remote waker senders): two runtimes on
///    one thread; the first (with a parked recv task) is dropped, the second still echoes and
///    (with `sync`) still takes a wake from another thread.
#[test]
fn two_runtimes_on_one_thread() {
    let _serial = serial();
    on_thread(|| {
        let mut rt1 = build();
        let clients1 = rt1.block_on(async {
            let (mut servers, clients) = connections(1).await;
            let mut s = servers.pop().unwrap();
            drop(monoio::spawn(async move { s.read(vec![0u8; 64]).await.0 }));
            monoio::time::sleep(Duration::from_millis(10)).await;
            clients
        });
        let mut rt2 = build();
        rt2.block_on(async { monoio::time::sleep(Duration::from_millis(1)).await });
        drop(rt1);
        drop(clients1);
        rt2.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let server = monoio::spawn(async move {
                let (mut s, _) = listener.accept().await.unwrap();
                let (r, buf) = s.read(vec![0u8; 64]).await;
                let n = r.unwrap();
                let (r, _) = s.write_all(buf[..n].to_vec()).await;
                r.unwrap();
            });
            let mut c = TcpStream::connect(addr).await.unwrap();
            let (r, _) = c.write_all(b"ping".to_vec()).await;
            r.unwrap();
            let (r, buf) = monoio::time::timeout(Duration::from_secs(5), c.read(vec![0u8; 64]))
                .await
                .expect("echo timed out on the second runtime");
            assert_eq!(&buf[..r.unwrap()], b"ping");
            server.await.unwrap();
            #[cfg(feature = "sync")]
            {
                let (tx, rx) = futures::channel::oneshot::channel::<u32>();
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(20));
                    tx.send(7).unwrap();
                });
                let v = monoio::time::timeout(Duration::from_secs(5), rx)
                    .await
                    .expect("remote wake lost on the second runtime")
                    .unwrap();
                assert_eq!(v, 7);
            }
        });
        drop(rt2);
    });
}
