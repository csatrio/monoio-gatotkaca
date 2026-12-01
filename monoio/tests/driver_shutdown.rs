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

/// The open fds of the process as (fd, what it names). Unlike the counts, a set tells fds the
/// test opened (new in `after`) from fds that merely closed meanwhile (gone from `after`): only
/// the former are leaks. Sockets and rings name unique inodes, so a reused fd number still differs.
fn fd_set() -> std::collections::BTreeSet<(String, String)> {
    let mut set = std::collections::BTreeSet::new();
    for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
        // The fd of the `read_dir` itself fails to resolve once closed, or names /proc/self/fd.
        if let Ok(target) = std::fs::read_link(entry.path()) {
            let target = target.to_string_lossy().into_owned();
            if target.starts_with("/proc/") && target.ends_with("/fd") {
                continue;
            }
            set.insert((entry.file_name().to_string_lossy().into_owned(), target));
        }
    }
    set
}

type FdSet = std::collections::BTreeSet<(String, String)>;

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

/// 5b. I1, I3: an owned-mode write (`write_all_at_owned`) whose future was dropped (an orphan)
///     while its op is in flight also reaches the file when the runtime is dropped.
#[cfg(feature = "bytes")]
#[test]
fn owned_write_lands_at_runtime_drop() {
    const LEN: usize = 4 << 20;
    let _serial = serial();
    for round in 0..20 {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path = tmp.path().to_owned();
        let data: Vec<u8> = (0..LEN).map(|i| (i * 17 + i / 4091) as u8).collect();
        let expect = data.clone();
        let (base, after, took) = on_thread(move || {
            let base = fd_counts();
            let mut rt = build();
            rt.block_on(async move {
                let file = monoio::fs::File::create(&path).await.unwrap();
                let mut fut = Box::pin(file.write_all_at_owned(bytes::Bytes::from(data), 0));
                // Started (its task spawned), then the task pushes the SQE; the future is
                // dropped before the result, so the write is an orphan when `block_on` ends.
                assert!(poll_once(&mut fut).await.is_pending());
                monoio::task::yield_now().await;
                drop(fut);
                drop(file);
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

/// 7. I3/I4 through the timer wheel: a task parked on a one hour `sleep` holding a
///    `TcpStream`. Only the timer entry keeps the task's waker (and the task keeps the `Sleep`
///    and its entry): the time driver's drop takes the wakers out of its wheel and wakes them
///    with the runtime's wakes dropped, so the task and its stream go (issue #63).
#[test]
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

/// Records the thread its drop runs on; `!Send` (an `Rc` inside), as a `spawn_local` future
/// may be.
struct DropProbe {
    dropped_on: std::sync::Arc<Mutex<Option<std::thread::ThreadId>>>,
    _not_send: std::rc::Rc<()>,
}

impl DropProbe {
    fn new() -> (Self, std::sync::Arc<Mutex<Option<std::thread::ThreadId>>>) {
        let dropped_on = std::sync::Arc::new(Mutex::new(None));
        (
            DropProbe {
                dropped_on: dropped_on.clone(),
                _not_send: std::rc::Rc::new(()),
            },
            dropped_on,
        )
    }
}

impl Drop for DropProbe {
    fn drop(&mut self) {
        *self.dropped_on.lock().unwrap() = Some(std::thread::current().id());
    }
}

/// A future that never completes and hands a clone of its waker to `slot` on each poll (so the
/// waker outlives the runtime there, as one kept by a channel of another runtime would).
#[cfg(feature = "sync")]
async fn park_waker_in(slot: std::sync::Arc<Mutex<Option<std::task::Waker>>>) {
    poll_fn(|cx| {
        *slot.lock().unwrap() = Some(cx.waker().clone());
        Poll::<()>::Pending
    })
    .await
}

/// Wait for `rx` (a test thread's result) at most `secs` seconds: a hang fails the test.
#[cfg(feature = "sync")]
fn recv_within<T>(rx: &std::sync::mpsc::Receiver<T>, secs: u64, what: &str) -> T {
    rx.recv_timeout(Duration::from_secs(secs))
        .unwrap_or_else(|e| panic!("{what}: no result within {secs} s ({e})"))
}

/// 7b. Issue #42: the `JoinHandle` of a task parked on a waker held by another thread,
///     awaited inside another runtime on another thread, resolves to a cancelled `JoinError`
///     when the task's runtime is dropped (as tokio's), instead of waiting forever.
#[cfg(feature = "sync")]
#[test]
fn join_handle_on_other_thread_resolves_cancelled() {
    let _serial = serial();
    let slot = std::sync::Arc::new(Mutex::new(None));
    let (handle_tx, handle_rx) = std::sync::mpsc::channel();
    let (drop_tx, drop_rx) = std::sync::mpsc::channel::<()>();
    let owner = {
        let slot = slot.clone();
        std::thread::spawn(move || {
            let mut rt = build();
            rt.block_on(async {
                let handle = monoio::spawn(park_waker_in(slot));
                monoio::time::sleep(Duration::from_millis(5)).await;
                handle_tx.send(handle).unwrap();
            });
            drop_rx.recv().unwrap();
            drop(rt);
        })
    };
    let handle = recv_within(&handle_rx, 10, "spawned task's handle");
    let (res_tx, res_rx) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let mut rt = build();
        let res = rt.block_on(handle);
        res_tx.send(res.map_err(|e| e.is_cancelled())).unwrap();
    });
    // The waiter parks on the handle before the owner goes.
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        res_rx.try_recv().is_err(),
        "resolved before the runtime drop"
    );
    drop_tx.send(()).unwrap();
    owner.join().unwrap();
    assert_eq!(
        recv_within(&res_rx, 10, "JoinHandle after the runtime drop"),
        Err(true),
        "the JoinHandle must resolve to a cancelled JoinError"
    );
    waiter.join().unwrap();
    // The waker the task left on this thread outlives everything: dropping it frees the task
    // here, which must not touch its (already dropped) future.
    assert!(slot.lock().unwrap().take().is_some());
}

/// 7c. Issue #42 for tasks still queued (notified) when the runtime goes: tasks that keep
///     yielding. Their handles resolve cancelled, their futures are dropped by the runtime drop
///     on its thread, and their queued notifications then do nothing.
#[test]
fn queued_tasks_resolve_cancelled() {
    let _serial = serial();
    on_thread(|| {
        let mut rt = build();
        let mut probes = Vec::new();
        let handles = rt.block_on(async {
            let handles = (0..8)
                .map(|_| {
                    let (probe, dropped_on) = DropProbe::new();
                    probes.push(dropped_on);
                    monoio::spawn(async move {
                        let _probe = probe;
                        loop {
                            monoio::task::yield_now().await;
                        }
                    })
                })
                .collect::<Vec<_>>();
            monoio::time::sleep(Duration::from_millis(5)).await;
            handles
        });
        assert!(probes.iter().all(|p| p.lock().unwrap().is_none()));
        assert!(handles.iter().all(|h| !h.is_finished()));
        drop(rt);
        let me = std::thread::current().id();
        for p in &probes {
            assert_eq!(
                *p.lock().unwrap(),
                Some(me),
                "future not dropped by the runtime drop"
            );
        }
        for h in handles {
            assert!(h.is_finished());
            let err = futures::executor::block_on(h).unwrap_err();
            assert!(err.is_cancelled(), "{err:?}");
        }
    });
}

/// 7d. Issue #47: a `!Send` future whose task is parked on a waker held by another thread is
///     dropped by the runtime drop, on the runtime's thread; the waker's later drop on the other
///     thread frees only the task's memory. Before, the last reference (that waker) dropped the
///     future on whichever thread let it go.
#[cfg(feature = "sync")]
#[test]
fn not_send_future_dropped_on_owner_thread() {
    let _serial = serial();
    let slot = std::sync::Arc::new(Mutex::new(None));
    let (probe_tx, probe_rx) = std::sync::mpsc::channel();
    let owner = {
        let slot = slot.clone();
        std::thread::spawn(move || {
            let mut rt = build();
            rt.block_on(async {
                let (probe, dropped_on) = DropProbe::new();
                drop(monoio::spawn(async move {
                    let _probe = probe;
                    park_waker_in(slot).await;
                }));
                monoio::time::sleep(Duration::from_millis(5)).await;
                probe_tx.send(dropped_on).unwrap();
            });
            drop(rt);
        })
    };
    let dropped_on = recv_within(&probe_rx, 10, "probe");
    let owner_id = owner.thread().id();
    owner.join().unwrap();
    assert_eq!(
        *dropped_on.lock().unwrap(),
        Some(owner_id),
        "the future must be dropped by the runtime drop, on the runtime's thread"
    );
    // The last reference goes here, on another thread: only memory is freed.
    let waker = slot
        .lock()
        .unwrap()
        .take()
        .expect("the task left its waker");
    waker.wake();
}

/// 7e. Issue #63 through a `JoinHandle`: a task parked only on a timer (a one hour `sleep`)
///     resolves cancelled when its runtime goes, and its future is dropped on that thread.
#[test]
// The handle is returned out of `block_on` on purpose: it is awaited after the runtime drop.
#[allow(clippy::async_yields_async)]
fn timer_parked_task_resolves_cancelled() {
    let _serial = serial();
    on_thread(|| {
        let mut rt = build();
        let (probe, dropped_on) = DropProbe::new();
        let handle = rt.block_on(async {
            let h = monoio::spawn(async move {
                let _probe = probe;
                monoio::time::sleep(Duration::from_secs(3600)).await;
            });
            monoio::time::sleep(Duration::from_millis(5)).await;
            h
        });
        let took = timed_drop(rt);
        assert!(took < Duration::from_secs(5), "drop took {took:?}");
        assert_eq!(
            *dropped_on.lock().unwrap(),
            Some(std::thread::current().id())
        );
        assert!(futures::executor::block_on(handle)
            .unwrap_err()
            .is_cancelled());
    });
}

/// 7f. A future whose drop spawns a task (and one whose drop panics) during the runtime drop:
///     the new task is cancelled at once (its future dropped there, its handle cancelled), the
///     panic becomes that task's `JoinError`, and the drop itself does not panic.
#[test]
fn spawn_and_panic_during_shutdown() {
    struct SpawnOnDrop(std::sync::Arc<Mutex<Option<monoio::task::JoinHandle<()>>>>);
    impl Drop for SpawnOnDrop {
        fn drop(&mut self) {
            *self.0.lock().unwrap() = Some(monoio::spawn(async {}));
        }
    }
    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("drop panics");
        }
    }
    let _serial = serial();
    on_thread(|| {
        let late = std::sync::Arc::new(Mutex::new(None));
        let mut rt = build();
        let (spawner, panicker) = rt.block_on(async {
            let guard = SpawnOnDrop(late.clone());
            let a = monoio::spawn(async move {
                let _guard = guard;
                std::future::pending::<()>().await;
            });
            let b = monoio::spawn(async move {
                let _p = PanicOnDrop;
                std::future::pending::<()>().await;
            });
            monoio::time::sleep(Duration::from_millis(5)).await;
            (a, b)
        });
        drop(rt);
        // Finished, so the waits below cannot hang if this regresses.
        assert!(spawner.is_finished() && panicker.is_finished());
        assert!(futures::executor::block_on(spawner)
            .unwrap_err()
            .is_cancelled());
        assert!(futures::executor::block_on(panicker)
            .unwrap_err()
            .is_panic());
        let late = late
            .lock()
            .unwrap()
            .take()
            .expect("spawned during the drop");
        assert!(late.is_finished());
        assert!(futures::executor::block_on(late)
            .unwrap_err()
            .is_cancelled());
    });
}

/// 7g. A runtime dropped inside a task of another runtime on the same thread: its tasks are
///     shut down inside it (not the outer one), and the outer runtime goes on.
#[test]
// The handle is returned out of `block_on` on purpose: it is awaited after the runtime drop.
#[allow(clippy::async_yields_async)]
fn runtime_dropped_inside_another_runtime() {
    let _serial = serial();
    on_thread(|| {
        /// Spawns from its drop: the task lands on whichever runtime is current then.
        struct SpawnOnDrop(std::sync::Arc<Mutex<Option<monoio::task::JoinHandle<u8>>>>);
        impl Drop for SpawnOnDrop {
            fn drop(&mut self) {
                *self.0.lock().unwrap() = Some(monoio::spawn(async { 1 }));
            }
        }
        let late = std::sync::Arc::new(Mutex::new(None));
        let mut inner = build();
        let (probe, dropped_on) = DropProbe::new();
        let spawner = SpawnOnDrop(late.clone());
        let handle = inner.block_on(async {
            let h = monoio::spawn(async move {
                let _probe = probe;
                let _spawner = spawner;
                std::future::pending::<()>().await;
            });
            monoio::time::sleep(Duration::from_millis(5)).await;
            h
        });
        let mut outer = build();
        let n = outer.block_on(async move {
            let other = monoio::spawn(async { 7 });
            drop(inner);
            assert!(dropped_on.lock().unwrap().is_some());
            assert!(handle.await.unwrap_err().is_cancelled());
            // Spawned during the inner runtime's shutdown, with the inner runtime current: it
            // is cancelled, not run by the outer one.
            let late = late
                .lock()
                .unwrap()
                .take()
                .expect("spawned during the drop");
            assert!(late.await.unwrap_err().is_cancelled());
            other.await.unwrap()
        });
        assert_eq!(n, 7);
    });
}

/// 7h. A panic leaving `block_on` (here from an `on_thread_park` hook) drops the main future
///     during the unwind, while the caller's locals it borrows are alive: never later, in the
///     runtime's drop (the main future is not `'static`).
#[cfg(feature = "sync")]
#[test]
fn block_on_unwind_drops_main_future_in_place() {
    struct Local(std::sync::Arc<Mutex<Vec<&'static str>>>);
    impl Drop for Local {
        fn drop(&mut self) {
            self.0.lock().unwrap().push("caller's local dropped");
        }
    }
    struct Borrowing<'a>(&'a Local);
    impl Drop for Borrowing<'_> {
        fn drop(&mut self) {
            // Reads the borrow: after the local's drop this would be a use after scope.
            self.0 .0.lock().unwrap().push("main future dropped");
        }
    }
    let _serial = serial();
    on_thread(|| {
        let log = std::sync::Arc::new(Mutex::new(Vec::new()));
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .on_thread_park(|| panic!("park hook panics"))
            .build()
            .unwrap();
        // The main future's waker is kept elsewhere: its handle's drop alone would not free it.
        let slot = std::sync::Arc::new(Mutex::new(None));
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let local = Local(log.clone());
            rt.block_on(async {
                let _b = Borrowing(&local);
                park_waker_in(slot.clone()).await;
            });
        }));
        assert!(res.is_err(), "the park hook panics");
        log.lock().unwrap().push("block_on unwound");
        drop(rt);
        drop(slot.lock().unwrap().take());
        assert_eq!(
            *log.lock().unwrap(),
            [
                "main future dropped",
                "caller's local dropped",
                "block_on unwound"
            ]
        );
    });
}

/// 7i. A runtime kept in a thread local, dropped when its thread exits: its parked task's
///     `JoinHandle` (on another thread) still resolves cancelled, the future is dropped on the
///     runtime's thread, and the thread exits without a panic or abort.
#[cfg(feature = "sync")]
#[test]
// The handle is returned out of `block_on` on purpose: it is awaited after the runtime drop.
#[allow(clippy::async_yields_async)]
fn runtime_in_thread_local_dropped_at_thread_exit() {
    thread_local! {
        static RT: std::cell::RefCell<Option<Runtime<TimeDriver<IoUringDriver>>>> =
            const { std::cell::RefCell::new(None) };
    }
    let _serial = serial();
    let slot = std::sync::Arc::new(Mutex::new(None));
    let (tx, rx) = std::sync::mpsc::channel();
    let owner = {
        let slot = slot.clone();
        std::thread::spawn(move || {
            let mut rt = build();
            let (probe, dropped_on) = DropProbe::new();
            let handle = rt.block_on(async {
                let h = monoio::spawn(async move {
                    let _probe = probe;
                    park_waker_in(slot).await;
                });
                monoio::time::sleep(Duration::from_millis(5)).await;
                h
            });
            tx.send((handle, dropped_on)).unwrap();
            RT.with(|r| *r.borrow_mut() = Some(rt));
            std::thread::current().id()
        })
    };
    let (handle, dropped_on) = recv_within(&rx, 10, "handle");
    let owner_id = owner.join().expect("the thread exits cleanly");
    assert_eq!(*dropped_on.lock().unwrap(), Some(owner_id));
    assert!(handle.is_finished());
    assert!(futures::executor::block_on(handle)
        .unwrap_err()
        .is_cancelled());
    drop(slot.lock().unwrap().take());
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

/// 9. H1, I2, I3: a task parked in `File::close()` whose fd has a second handle in the data of
///    a read dropped in flight (a pipe read that never completes). `TcpStream` has no public
///    `close()` (its split halves share one `TcpStream`, and `try_clone`-style `dup`s are new
///    fds), so the waiter is a `File` over a pipe. The drain cancels the read; dropping its
///    data drops the last handle, which wakes the `close()` waiter of a runtime that is going
///    away: no panic (without `sync` such a wake used to panic), and every fd is closed.
///    `select!` is not used for the dropped read: it needs the `macros` feature.
#[test]
fn close_waiter_woken_by_drained_read() {
    use std::os::fd::FromRawFd;
    let _serial = serial();
    let (base, after, took) = on_thread(|| {
        let base = fd_counts();
        let mut fds = [0; 2];
        // SAFETY: `fds` has room for the two fds.
        assert_eq!(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
        // SAFETY: both fds were just created and are owned by nobody else.
        let (rx, tx) = unsafe {
            (
                std::fs::File::from_raw_fd(fds[0]),
                std::fs::File::from_raw_fd(fds[1]),
            )
        };
        let mut rt = build();
        rt.block_on(async move {
            let file = monoio::fs::File::from_std(rx).unwrap();
            let mut read = file.read_at_op(vec![0u8; 64], 0);
            assert!(poll_once(&mut read).await.is_pending());
            drop(monoio::spawn(async move { file.close().await }));
            monoio::time::sleep(Duration::from_millis(10)).await;
            assert!(poll_once(&mut read).await.is_pending());
            // Dropped in flight, and `block_on` returns before the next tick: the read (and
            // its cancel, with `async-cancel`) is still with the kernel at the runtime drop.
            drop(read);
        });
        let took = timed_drop(rt);
        drop(tx);
        (base, fd_counts(), took)
    });
    eprintln!(
        "close_waiter_woken_by_drained_read: drop took {took:?}, base {base:?}, after {after:?}"
    );
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
    assert!(took < Duration::from_secs(1), "runtime drop took {took:?}");
}

/// One runtime with two tasks waiting for a free buffer of an exhausted `BufRing` (one in
/// `wait_free`, one in `RecvStream::next_rearm` after `ENOBUFS`), and a holder task owning a
/// multishot recv on the ring (in flight) and the eight buffers it took. The holder is parked
/// on its recv (`queued == false`) or sits in the run queue (`queued`, woken right before
/// `block_on` returns, so `Context` drops it). Returns (baseline, after, drop time).
fn buf_ring_waiters_case(queued: bool) -> (FdSet, FdSet, Duration) {
    use std::io::Write;
    on_thread(move || {
        let base = fd_set();
        let mut rt = build();
        let clients = rt.block_on(async move {
            let Some(ring) = buf_ring(9) else {
                return Vec::new();
            };
            let (mut servers, mut clients) = connections(2).await;
            let s2 = servers.pop().unwrap();
            let s1 = servers.pop().unwrap();
            let mut recv = s1.recv_multi(&ring).unwrap();
            let mut held = Vec::new();
            for _ in 0..ring.entries() {
                clients[0].write_all(b"x").unwrap();
                let buf = monoio::time::timeout(Duration::from_secs(5), recv.next())
                    .await
                    .expect("recv timed out")
                    .unwrap()
                    .unwrap();
                held.push(buf);
            }
            let wait = ring.wait_free();
            drop(monoio::spawn(async move {
                wait.await;
            }));
            let rearm_ring = ring.clone();
            drop(monoio::spawn(async move {
                let mut items = s2.recv_multi(&rearm_ring).unwrap();
                drop(rearm_ring);
                items.next_rearm().await.map(|r| r.map(|b| b.len()))
            }));
            clients[1].write_all(b"y").unwrap();
            let (tx, rx) = futures::channel::oneshot::channel::<()>();
            drop(monoio::spawn(async move {
                if queued {
                    let _ = rx.await;
                }
                let next = recv.next().await;
                drop(held);
                next.map(|r| r.map(|b| b.len()))
            }));
            drop(ring);
            monoio::time::sleep(Duration::from_millis(20)).await;
            // Wakes the holder (if it waits on `rx`); it is not polled again.
            let _ = tx.send(());
            clients
        });
        let took = timed_drop(rt);
        drop(clients);
        (base, fd_set(), took)
    })
}

/// 10. H1, I2, I3, I4: tasks parked on an exhausted `BufRing` (`wait_free`, `next_rearm`) are
///     woken by the buffers a dropped holder task gives back (with its in-flight multishot
///     recv) during the runtime drop: no panic, and every fd and the ring are closed. Once
///     with the holder parked on IO (dropped by the driver's drain), once with it in the run
///     queue (dropped by `Context`; without `sync` that wake used to panic).
#[test]
fn buf_ring_waiters_woken_during_drop() {
    let _serial = serial();
    for queued in [false, true] {
        let (base, after, took) = buf_ring_waiters_case(queued);
        eprintln!(
            "buf_ring_waiters_woken_during_drop: queued={queued} drop took {took:?}, fds \
             base {} after {}",
            base.len(),
            after.len()
        );
        // Only fds opened by this case count: one that was open at the baseline and closed
        // meanwhile (another thread's) is not ours.
        let leaked: Vec<_> = after.difference(&base).collect();
        assert!(
            leaked.is_empty(),
            "queued={queued}: fds opened by the case are still open after the runtime drop: \
             {leaked:?}"
        );
        assert!(
            took < Duration::from_secs(1),
            "queued={queued}: drop took {took:?}"
        );
    }
}

/// 11. M1, I5, I3: a `send_then_recv` pair whose send cannot go out (the peer never reads and
///     the socket is full), held by a task that outlives the runtime (its `JoinHandle` is kept).
///     The shutdown cancels both members of the chain, so the drop ends at once instead of
///     waiting out the cancel deadline (2 s) for a send nobody cancelled.
#[test]
fn blocked_send_then_recv_pair_is_cancelled() {
    use std::{cell::Cell, rc::Rc};
    let _serial = serial();
    let (base, after, took, filled) = on_thread(|| {
        let base = fd_counts();
        let mut rt = build();
        let (handle, done, clients, filled) = rt.block_on(async {
            let (mut servers, clients) = connections(1).await;
            let s = servers.pop().unwrap();
            let chunk = vec![0u8; 64 << 10];
            let mut filled = 0;
            loop {
                match s.try_send(&chunk) {
                    Ok(n) => filled += n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => panic!("try_send: {e}"),
                }
            }
            let done = Rc::new(Cell::new(false));
            let flag = done.clone();
            let handle = monoio::spawn(async move {
                let pair =
                    s.send_then_recv(vec![1u8; 4096], vec![0u8; 64], monoio::net::MsgFlags::EMPTY);
                let out = pair.await;
                flag.set(true);
                drop(s);
                out.0.map(|_| ())
            });
            monoio::time::sleep(Duration::from_millis(20)).await;
            (handle, done, clients, filled)
        });
        assert!(!done.get(), "the pair completed: the socket was not full");
        let took = timed_drop(rt);
        drop(handle);
        drop(clients);
        (base, fd_counts(), took, filled)
    });
    eprintln!(
        "blocked_send_then_recv_pair_is_cancelled: filled {filled} B, drop took {took:?}, base \
         {base:?}, after {after:?}"
    );
    assert!(took < Duration::from_secs(1), "runtime drop took {took:?}");
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime and handle drop != baseline"
    );
}

/// 12. I5, I2 with `sync`: another thread keeps waking a task of the runtime (through a waker
///     the task stores on every poll) before, during and after the runtime drop. The drop ends
///     quickly and nothing panics.
#[cfg(feature = "sync")]
#[test]
fn cross_thread_wake_spam_during_drop() {
    use std::{
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        task::Waker,
    };
    let _serial = serial();
    let (base, after, took, wakes) = on_thread(|| {
        let base = fd_counts();
        let slot: Arc<Mutex<Option<Waker>>> = Arc::default();
        let stop = Arc::new(AtomicBool::new(false));
        let mut rt = build();
        let task_slot = slot.clone();
        rt.block_on(async move {
            drop(monoio::spawn(poll_fn(move |cx| {
                *task_slot.lock().unwrap() = Some(cx.waker().clone());
                Poll::<()>::Pending
            })));
            monoio::time::sleep(Duration::from_millis(5)).await;
        });
        let spammer = {
            let (slot, stop) = (slot.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut wakes = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    let waker = slot.lock().unwrap().clone();
                    if let Some(w) = waker {
                        w.wake();
                        wakes += 1;
                    }
                }
                wakes
            })
        };
        // The runtime runs (and polls the task) while the wakes come in, then is dropped.
        rt.block_on(async { monoio::time::sleep(Duration::from_millis(50)).await });
        let took = timed_drop(rt);
        std::thread::sleep(Duration::from_millis(20));
        stop.store(true, Ordering::Relaxed);
        let wakes = spammer.join().unwrap();
        drop(slot.lock().unwrap().take());
        (base, fd_counts(), took, wakes)
    });
    eprintln!(
        "cross_thread_wake_spam_during_drop: {wakes} wakes, drop took {took:?}, base {base:?}, \
         after {after:?}"
    );
    assert!(took < Duration::from_secs(2), "runtime drop took {took:?}");
    assert_eq!(
        after, base,
        "(fds, io_uring fds) after the runtime drop != baseline"
    );
}

// ------------------------------------------------------------------------------------------------
// #64: orphaned fs ops waited on from another thread
// ------------------------------------------------------------------------------------------------

/// 13. I1, I3 (issue #64): a `File` write in flight on runtime A, its result never taken (a
///     staged `poll_write` without flush, or a dropped `write_all_at_owned`: an orphan), the
///     `File` moved to thread B, which waits for that write (`poll_flush` with no runtime, or
///     `sync_all` + `close` on runtime B). Three timings: B polls while A still runs (B's
///     dead-ring probe reaches A, finds the ring alive and is disarmed, then A is dropped),
///     B polls after A's `block_on` returned but before A's drop (the probe sits in A's queue),
///     and B polls only after A was dropped. B's wait must end in every case (never hang),
///     the write must land in full (E19 lets it finish during A's drain) and no fd is left.
///
///     The write goes into a full pipe, so it stays in flight until the test drains the pipe,
///     which it does only once A's `block_on` has returned (the CQE then arrives during A's
///     drop at the earliest).
#[cfg(all(feature = "sync", feature = "bytes"))]
mod orphan_waited_on_from_another_thread {
    use std::{
        io::Write,
        os::fd::{AsRawFd, FromRawFd},
        sync::mpsc,
        thread,
    };

    use monoio::fs::File;

    use super::*;

    /// The pipe's size, and the length of the write: once the test empties the pipe, the whole
    /// write fits, so its one retry (task work run by A's drain, the ring uses
    /// `DEFER_TASKRUN`) writes it all.
    const LEN: usize = 64 << 10;
    const T5: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy, Debug)]
    enum Orphan {
        /// Borrowed mode: a staged `poll_write` (the op is the file's `State::Busy`).
        Staged,
        /// Owned mode: a `write_all_at_owned` future dropped mid-write (`Inner::orphans`).
        Owned,
    }

    #[derive(Clone, Copy, Debug)]
    enum When {
        /// B polls (and probes) while A runs; A is dropped after the probe was disarmed.
        WhileARuns,
        /// B polls after A's `block_on` returned, before A is dropped (probe still queued).
        BeforeADrop,
        /// B polls only after A was dropped.
        AfterADrop,
    }

    #[derive(Clone, Copy, Debug)]
    enum Waiter {
        /// Runtime B: `sync_all` (waits for the write; the fsync of a pipe then fails), `close`.
        Runtime,
        /// No runtime on B: `poll_flush` under `futures::executor::block_on`, then drop.
        Executor,
    }

    /// A pipe (read end, write end) of `LEN` bytes whose buffer is full, and how many bytes
    /// filled it.
    fn full_pipe() -> (std::fs::File, std::fs::File, usize) {
        let mut fds = [0; 2];
        // SAFETY: `fds` has room for the two fds.
        assert_eq!(unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) }, 0);
        // SAFETY: both fds were just created and are owned by nobody else.
        let (rx, mut tx) = unsafe {
            (
                std::fs::File::from_raw_fd(fds[0]),
                std::fs::File::from_raw_fd(fds[1]),
            )
        };
        let fd = tx.as_raw_fd();
        // SAFETY: `fd` is the open write end owned by `tx`; these fcntls take/return ints only.
        unsafe {
            assert_eq!(
                libc::fcntl(fd, libc::F_SETPIPE_SZ, LEN as libc::c_int),
                LEN as _
            );
            assert_eq!(libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK), 0);
        }
        let mut filled = 0;
        loop {
            match tx.write(&[0xEE; 4096]) {
                Ok(n) => filled += n,
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("filling the pipe: {e}"),
            }
        }
        // Blocking again, so the ring write waits for room instead of failing with EAGAIN.
        // SAFETY: as above.
        assert_eq!(unsafe { libc::fcntl(fd, libc::F_SETFL, 0) }, 0);
        (rx, tx, filled)
    }

    /// Calls `on_first` right after the first poll of `fut`.
    async fn after_first_poll<F: Future>(fut: F, on_first: impl FnOnce()) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let mut on_first = Some(on_first);
        poll_fn(|cx| {
            let r = fut.as_mut().poll(cx);
            if let Some(f) = on_first.take() {
                f();
            }
            r
        })
        .await
    }

    /// What B's wait returned: (the first wait, `close` with runtime B).
    type Waited = (std::io::Result<()>, Option<std::io::Result<()>>);

    fn case(orphan: Orphan, when: When, waiter: Waiter) {
        let name = format!("{orphan:?}/{when:?}/{waiter:?}");
        let base = fd_counts();
        let (rx, tx, filled) = full_pipe();
        let data: Vec<u8> = (0..LEN).map(|i| (i * 13 + i / 4093) as u8).collect();
        let expect = data.clone();

        let (file_tx, file_rx) = mpsc::channel::<File>();
        let (polled_tx, polled_rx) = mpsc::channel::<()>();
        let (idle_tx, idle_rx) = mpsc::channel::<()>();
        let (go_drop_tx, go_drop_rx) = mpsc::channel::<()>();
        let a = thread::spawn(move || {
            let mut rt = build();
            rt.block_on(async move {
                let mut file = File::from_std(tx).unwrap();
                match orphan {
                    Orphan::Staged => {
                        file.set_max_buf_size(LEN);
                        let n = poll_fn(|cx| file.poll_write(cx, &data)).await.unwrap();
                        assert_eq!(n, LEN);
                    }
                    Orphan::Owned => {
                        let mut fut =
                            Box::pin(file.write_all_at_owned(bytes::Bytes::from(data), 0));
                        assert!(poll_once(&mut fut).await.is_pending());
                        // The write's task runs and its SQE goes out; then the orphan.
                        monoio::task::yield_now().await;
                        drop(fut);
                    }
                }
                // The write cannot finish: the pipe is full.
                monoio::time::sleep(Duration::from_millis(5)).await;
                file_tx.send(file).unwrap();
                if let When::WhileARuns = when {
                    // Run until B polled (its probe is posted to this runtime), then long
                    // enough for the probe to run here and be disarmed.
                    while polled_rx.try_recv().is_err() {
                        monoio::time::sleep(Duration::from_millis(1)).await;
                    }
                    monoio::time::sleep(Duration::from_millis(50)).await;
                }
            });
            // A is alive but no longer runs: nothing on its ring completes before its drop.
            idle_tx.send(()).unwrap();
            go_drop_rx.recv().unwrap();
            timed_drop(rt)
        });

        let file = file_rx
            .recv_timeout(T5)
            .expect("runtime A did not start the write");
        let (start_tx, start_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel::<Waited>();
        let b = thread::spawn(move || {
            start_rx.recv().unwrap();
            let signal = move || {
                let _ = polled_tx.send(());
            };
            let res: Waited = match waiter {
                Waiter::Runtime => build().block_on(async move {
                    let waited = after_first_poll(file.sync_all(), signal).await;
                    // The fsync of a pipe fails (EINVAL); what matters is that it got there.
                    let waited = match waited {
                        Err(e) if e.raw_os_error() == Some(libc::EINVAL) => Ok(()),
                        other => other,
                    };
                    (waited, Some(file.close().await))
                }),
                Waiter::Executor => {
                    let mut file = file;
                    let waited = futures::executor::block_on(after_first_poll(
                        poll_fn(|cx| file.poll_flush(cx)),
                        signal,
                    ));
                    drop(file);
                    (waited, None)
                }
            };
            let _ = done_tx.send(res);
        });
        // Empties the pipe (the write is then free to go, in one piece, at A's next ring
        // enter: its drop), then reads the rest up to EOF (the last handle of the write end
        // closed).
        let reader = |mut rx: std::fs::File| {
            let (emptied_tx, emptied_rx) = mpsc::channel::<()>();
            let reader = thread::spawn(move || {
                let mut got = vec![0; filled];
                rx.read_exact(&mut got).unwrap();
                emptied_tx.send(()).unwrap();
                rx.read_to_end(&mut got).unwrap();
                got
            });
            emptied_rx.recv_timeout(T5).unwrap();
            reader
        };

        let (reader, took) = match when {
            When::WhileARuns => {
                start_tx.send(()).unwrap();
                idle_rx
                    .recv_timeout(T5)
                    .expect("runtime A did not see B poll");
                let reader = reader(rx);
                go_drop_tx.send(()).unwrap();
                (reader, a.join().unwrap())
            }
            When::BeforeADrop => {
                idle_rx.recv_timeout(T5).unwrap();
                start_tx.send(()).unwrap();
                // B has polled (and posted its probe to A, which does not run).
                thread::sleep(Duration::from_millis(20));
                let reader = reader(rx);
                go_drop_tx.send(()).unwrap();
                (reader, a.join().unwrap())
            }
            When::AfterADrop => {
                idle_rx.recv_timeout(T5).unwrap();
                let reader = reader(rx);
                go_drop_tx.send(()).unwrap();
                let took = a.join().unwrap();
                start_tx.send(()).unwrap();
                (reader, took)
            }
        };
        let (waited, closed) = done_rx
            .recv_timeout(T5)
            .unwrap_or_else(|_| panic!("{name}: B's wait hung after runtime A was dropped"));
        b.join().unwrap();
        let got = reader.join().unwrap();
        eprintln!("{name}: A's drop took {took:?}, B waited {waited:?}, close {closed:?}");

        match orphan {
            // The waiter of a staged write whose runtime went gets the dead-runtime error
            // (even though the write landed): from `poll_flush`, or kept by `sync_all` for
            // `close`.
            Orphan::Staged => match waiter {
                Waiter::Executor => {
                    let e = waited.unwrap_err();
                    assert!(
                        e.to_string().contains("dropped before it completed"),
                        "{name}: {e}"
                    );
                }
                // `sync_all` keeps the error's kind for `close`.
                Waiter::Runtime => {
                    waited.unwrap();
                    let e = closed.unwrap().unwrap_err();
                    assert_eq!(e.kind(), std::io::ErrorKind::Other, "{name}: {e}");
                }
            },
            // An orphan's result is dropped: the waits succeed.
            Orphan::Owned => {
                waited.unwrap();
                if let Some(c) = closed {
                    c.unwrap();
                }
            }
        }
        assert_eq!(got.len(), filled + LEN, "{name}: bytes through the pipe");
        assert!(got[..filled].iter().all(|&b| b == 0xEE), "{name}: fill");
        assert!(
            got[filled..] == expect[..],
            "{name}: the write's bytes differ"
        );
        assert!(
            took < Duration::from_secs(2),
            "{name}: A's drop took {took:?}"
        );
        assert_eq!(fd_counts(), base, "{name}: (fds, io_uring fds) != baseline");
    }

    fn all_timings(orphan: Orphan, waiter: Waiter) {
        let _serial = serial();
        for round in 0..3 {
            for when in [When::WhileARuns, When::BeforeADrop, When::AfterADrop] {
                eprintln!("round {round}");
                case(orphan, when, waiter);
            }
        }
    }

    #[test]
    fn staged_write_waited_on_runtime_b() {
        all_timings(Orphan::Staged, Waiter::Runtime);
    }

    #[test]
    fn staged_write_waited_on_without_runtime() {
        all_timings(Orphan::Staged, Waiter::Executor);
    }

    #[test]
    fn owned_orphan_waited_on_runtime_b() {
        all_timings(Orphan::Owned, Waiter::Runtime);
    }

    #[test]
    fn owned_orphan_waited_on_without_runtime() {
        all_timings(Orphan::Owned, Waiter::Executor);
    }
}

// ------------------------------------------------------------------------------------------------
// R8: zero-copy sends to a peer that does not read
// ------------------------------------------------------------------------------------------------

/// 14. I1, I3, I5 (R8): the runtime is dropped with `SEND_ZC`s in flight whose notifications
///     cannot come: `N` = 8 senders (`SO_SNDBUF` 64 KiB) on loopback, each to a peer with a
///     4 KiB receive buffer that the test keeps and never reads. Each sender gets its own 1 MiB
///     tracked `Bytes`: a first `write_bytes_zc` resolves to `Ok(n)`, `0 < n < len` (bytes
///     queued, notification pending: the skbs pin the pages until acked), a second waits for
///     socket space and is left unresolved; the streams are dropped inside `block_on`. So 16
///     ops are in flight at the drop (8 with their result but no notification, 8 without a
///     result).
///
///     The drain cannot get the notifications (cancelling does not release the pages) and gives
///     up at its documented bound, `SHUTDOWN_FINISH_WAIT` (10 s, only for ops marked to finish)
///     plus `SHUTDOWN_CANCEL_WAIT` (2 s) for one ring, then leaks the op data (I5: the drop
///     ends within 12 s). I1: no owner is dropped, before or after the drop (the knowing leak: the
///     kernel still holds the pages); the unresolved futures return `Err`. I3: the leaked op
///     slots hold no fd: after the drop the fd table differs from the baseline only by the `N`
///     peer sockets the test still holds (no sender socket, no dup, no ring), and once the
///     peers are dropped too (after a fresh runtime did a connect/accept: the process and the
///     engine are still usable) it equals the baseline.
#[cfg(feature = "bytes")]
mod zc_send_without_reader {
    use std::{
        net::{SocketAddr, TcpStream as StdTcpStream},
        os::fd::AsRawFd,
        sync::{
            atomic::{AtomicBool, Ordering},
            mpsc, Arc,
        },
    };

    use bytes::Bytes;
    use futures::FutureExt;
    use monoio::net::tcp::WriteBytesZc;
    use socket2::{Domain, Socket, Type};

    use super::*;

    const N: usize = 8;
    const LEN: usize = 1 << 20;

    /// The owner of a `Bytes`'s memory; sets `dropped` when dropped.
    struct Owner {
        buf: Vec<u8>,
        dropped: Arc<AtomicBool>,
    }

    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.buf
        }
    }

    impl Drop for Owner {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    /// A 1 MiB `Bytes` and the flag its owner sets when dropped.
    fn tracked(seed: usize) -> (Bytes, Arc<AtomicBool>) {
        let dropped = Arc::new(AtomicBool::new(false));
        let buf = (0..LEN).map(|i| ((i + seed) % 251) as u8).collect();
        let bytes = Bytes::from_owner(Owner {
            buf,
            dropped: dropped.clone(),
        });
        (bytes, dropped)
    }

    /// A connected loopback pair: the sender (blocking std socket, `SO_SNDBUF` = 64 KiB) and
    /// the peer, accepted from a listener whose `SO_RCVBUF` (4 KiB) was set before `listen`, so
    /// the window is tiny from the handshake on.
    fn slow_pair() -> (StdTcpStream, StdTcpStream) {
        let listener = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        listener.set_recv_buffer_size(4096).unwrap();
        listener
            .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
            .unwrap();
        listener.listen(1).unwrap();
        let addr = listener.local_addr().unwrap().as_socket().unwrap();
        let listener: std::net::TcpListener = listener.into();

        let client = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        client.set_send_buffer_size(64 * 1024).unwrap();
        client.connect(&addr.into()).unwrap();
        let (peer, _) = listener.accept().unwrap();
        (client.into(), peer)
    }

    fn socket_inode(fd: i32) -> u64 {
        // SAFETY: `libc::stat` is a plain C struct of integers (and padding): all-zero bytes
        // are a valid value of it.
        let mut st: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: `fd` is an open descriptor the caller owns for the duration of the call, and
        // `&mut st` is a valid, exclusive pointer to a `libc::stat` that `fstat` may write.
        assert_eq!(unsafe { libc::fstat(fd, &mut st) }, 0);
        st.st_ino
    }

    struct Outcome {
        took: Duration,
        sent: Vec<usize>,
        results: Vec<String>,
        base: FdSet,
        base_counts: (usize, usize),
        after_drop: FdSet,
        after_drop_counts: (usize, usize),
        peer_links: FdSet,
        after_all: FdSet,
    }

    fn body() -> Outcome {
        let base = fd_set();
        let base_counts = fd_counts();

        let (clients, peers): (Vec<_>, Vec<_>) = (0..N).map(|_| slow_pair()).unzip();
        let peer_links: FdSet = peers
            .iter()
            .map(|p| {
                let fd = p.as_raw_fd();
                (fd.to_string(), format!("socket:[{}]", socket_inode(fd)))
            })
            .collect();
        let (bytes, dropped): (Vec<_>, Vec<_>) = (0..N).map(tracked).unzip();
        let any_dropped = || dropped.iter().any(|d| d.load(Ordering::SeqCst));

        let mut rt = build();
        let (pending, sent): (Vec<WriteBytesZc>, Vec<usize>) = rt.block_on(async {
            let notifs = monoio::zero_copy_usage().notifications;
            #[cfg(feature = "metrics")]
            let zc_notifs = monoio::driver_stats().zc_notifs;
            let mut streams = Vec::with_capacity(N);
            let mut sent = Vec::with_capacity(N);
            for (client, bytes) in clients.into_iter().zip(&bytes) {
                let stream = TcpStream::from_std(client).unwrap();
                let n = stream.write_bytes_zc(bytes.clone()).await.unwrap();
                assert!(n > 0 && n < LEN, "first send: n = {n}");
                sent.push(n);
                streams.push(stream);
            }
            let mut pending: Vec<WriteBytesZc> = streams
                .iter()
                .zip(bytes)
                .map(|(s, b)| s.write_bytes_zc(b))
                .collect();
            monoio::time::sleep(Duration::from_millis(50)).await;
            for (i, p) in pending.iter_mut().enumerate() {
                assert!(
                    poll_once(p).await.is_pending(),
                    "second send {i} resolved: the socket had room"
                );
            }
            assert!(
                !any_dropped(),
                "an owner was dropped before the runtime drop"
            );
            assert_eq!(
                monoio::zero_copy_usage().notifications,
                notifs,
                "a notification came: the peer took the bytes"
            );
            #[cfg(feature = "metrics")]
            assert_eq!(monoio::driver_stats().zc_notifs, zc_notifs);
            // The streams are dropped here, with both sends of each in flight.
            drop(streams);
            (pending, sent)
        });
        assert!(!any_dropped(), "an owner was dropped after block_on");

        let took = timed_drop(rt);
        eprintln!("zc_sends_to_non_reading_peers_leak_bounded: runtime drop took {took:?}");

        let results = pending
            .into_iter()
            .enumerate()
            .map(|(i, p)| {
                let res = p
                    .now_or_never()
                    .unwrap_or_else(|| panic!("second send {i} pending after the runtime drop"));
                assert!(res.is_err(), "second send {i}: expected Err, got {res:?}");
                format!("{res:?}")
            })
            .collect();
        // I1: the knowing leak. The kernel still holds the pages, so no owner may go.
        for (i, d) in dropped.iter().enumerate() {
            assert!(
                !d.load(Ordering::SeqCst),
                "owner {i} dropped although the kernel still holds its pages"
            );
        }
        let after_drop = fd_set();
        let after_drop_counts = fd_counts();

        // The process and the engine are still usable: a fresh runtime connects and accepts.
        let mut rt = build();
        rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let (client, accepted) = monoio::join!(TcpStream::connect(addr), listener.accept());
            let (_client, _accepted) = (client.unwrap(), accepted.unwrap());
            monoio::time::sleep(Duration::from_millis(1)).await;
        });
        let took2 = timed_drop(rt);
        assert!(
            took2 < Duration::from_secs(1),
            "fresh runtime drop took {took2:?}"
        );

        drop(peers);
        let after_all = fd_set();
        Outcome {
            took,
            sent,
            results,
            base,
            base_counts,
            after_drop,
            after_drop_counts,
            peer_links,
            after_all,
        }
    }

    #[test]
    fn zc_sends_to_non_reading_peers_leak_bounded() {
        let _serial = serial();
        let (tx, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let _ = tx.send(body());
        });
        let o = match rx.recv_timeout(Duration::from_secs(60)) {
            Ok(o) => {
                handle.join().unwrap();
                o
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                std::panic::resume_unwind(handle.join().unwrap_err())
            }
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("test body did not finish in 60 s"),
        };

        let new: FdSet = o.after_drop.difference(&o.base).cloned().collect();
        let gone: FdSet = o.base.difference(&o.after_drop).cloned().collect();
        eprintln!(
            "zc_sends_to_non_reading_peers_leak_bounded: drop took {:?}, first sends {:?}, \
             second sends (distinct) {:?}",
            o.took,
            o.sent,
            o.results.iter().collect::<std::collections::BTreeSet<_>>()
        );
        eprintln!(
            "  base counts {:?}, after drop {:?}; new fds after drop {new:?}; gone {gone:?}; \
             peers {:?}",
            o.base_counts, o.after_drop_counts, o.peer_links
        );
        assert!(
            o.took <= Duration::from_secs(12),
            "runtime drop took {:?} (bound: 10 s + 2 s for one ring)",
            o.took
        );
        assert_eq!(
            o.after_drop_counts.1, o.base_counts.1,
            "io_uring fds after the drop != baseline"
        );
        assert_eq!(
            new, o.peer_links,
            "fds new since the baseline (after the drop) are not exactly the held peers"
        );
        assert_eq!(
            o.after_all, o.base,
            "fd table after dropping the peers != baseline"
        );
    }
}
