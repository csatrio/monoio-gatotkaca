//! The multi-threaded runtime (`RuntimeBuilder::multi_thread`): workers, thread names, hooks,
//! per-worker `listen` sockets (SO_REUSEPORT, SO_INCOMING_CPU), shutdown with and without grace,
//! panics, `launch`, `shutdown_timeout`, `msg_ring` between workers and, with `sync`, the shared
//! blocking pool and remote spawn.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        mpsc, Arc, Barrier, Mutex,
    },
    thread,
    time::{Duration, Instant},
};

use monoio::{
    multi_thread::{self, worker_index, Handle, MultiThreadRuntime, WorkerError},
    net::ListenerOpts,
    time::TimeDriver,
    uring, IoUringDriver, RuntimeBuilder,
};

type Rt = MultiThreadRuntime<TimeDriver<IoUringDriver>>;

fn runtime(n: usize) -> Rt {
    RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(n)
        .build()
        .unwrap()
}

fn ok<T>(results: Vec<Result<T, WorkerError>>) -> Vec<T> {
    results
        .into_iter()
        .enumerate()
        .map(|(i, r)| r.unwrap_or_else(|e| panic!("worker {i}: {e:?}")))
        .collect()
}

fn panic_text(e: WorkerError) -> String {
    let p = e.try_into_panic().expect("a panic");
    p.downcast_ref::<&str>()
        .map(|s| s.to_string())
        .or_else(|| p.downcast_ref::<String>().cloned())
        .unwrap_or_default()
}

/// Calls `shutdown` when dropped, so a failing client thread cannot hang a test.
#[cfg(any(feature = "macros", feature = "sync"))]
struct ShutdownOnDrop(Handle);

#[cfg(any(feature = "macros", feature = "sync"))]
impl Drop for ShutdownOnDrop {
    fn drop(&mut self) {
        self.0.shutdown();
    }
}

#[cfg(feature = "macros")] // `monoio::select!`
mod echo {
    use std::{
        cell::Cell,
        io::{Read, Write},
        net::SocketAddr,
        pin::pin,
        rc::Rc,
        time::Duration,
    };

    use monoio::{
        io::{AsyncReadRent, AsyncWriteRentExt},
        multi_thread,
        net::TcpListener,
    };

    /// Accept on `l` until `stopping()`, echoing one byte per connection; returns the count.
    pub(super) async fn accept_until_stopped(l: TcpListener) -> usize {
        let count = Rc::new(Cell::new(0usize));
        let mut stop = pin!(multi_thread::stopping());
        loop {
            monoio::select! {
                _ = &mut stop => break,
                r = l.accept() => {
                    let (mut c, _) = r.unwrap();
                    count.set(count.get() + 1);
                    monoio::spawn(async move {
                        let (r, b) = c.read(vec![0u8; 1]).await;
                        if r.unwrap() == 1 {
                            let (r, _) = c.write_all(b).await;
                            r.unwrap();
                        }
                    });
                }
            }
        }
        count.get()
    }

    /// Connect to `addr`, send one byte and read it back.
    pub(super) fn once(addr: SocketAddr, byte: u8) {
        let mut s = std::net::TcpStream::connect(addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        s.write_all(&[byte]).unwrap();
        let mut b = [0u8; 1];
        s.read_exact(&mut b).unwrap();
        assert_eq!(b[0], byte);
    }
}

/// Run `f` on its own thread and fail (instead of hanging) if it takes longer than `limit`.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        let _ = tx.send(std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)));
    });
    match rx.recv_timeout(limit) {
        Ok(Ok(v)) => v,
        Ok(Err(panic)) => std::panic::resume_unwind(panic),
        Err(_) => panic!("hang: still running after {limit:?}"),
    }
}

// ===== workers, names, handles =====

#[test]
fn indices_names_and_handles() {
    let mut rt = runtime(4);
    assert_eq!(rt.handle().workers(), 4);
    assert_eq!(rt.handle().rings().len(), 4);
    assert!(!rt.handle().is_stopping());
    let me = thread::current().name().map(String::from);
    let r = ok(rt.block_on(|w| async move {
        let h = Handle::current();
        assert_eq!(h.workers(), w.workers);
        assert_eq!(w.rings.len(), w.workers);
        assert_eq!(w.cpu, None);
        (
            w.index,
            worker_index(),
            thread::current().name().map(String::from),
        )
    }));
    for (i, (index, wi, name)) in r.into_iter().enumerate() {
        assert_eq!(index, i);
        assert_eq!(wi, Some(i));
        if i == 0 {
            // Worker 0 is this (test) thread and keeps its name.
            assert_eq!(name, me);
        } else {
            assert_eq!(name.as_deref(), Some(format!("monoio-worker-{i}").as_str()));
        }
    }
    // Outside `block_on`, this thread is no worker.
    assert_eq!(worker_index(), None);
    assert!(Handle::try_current().is_none());

    // A second run on the same runtime.
    let r = ok(rt.block_on(|w| async move { w.index * 2 }));
    assert_eq!(r, vec![0, 2, 4, 6]);
}

#[test]
fn custom_thread_names() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(3)
        .thread_name_fn(|i| format!("ring#{i}"))
        .build()
        .unwrap();
    let r = ok(rt.block_on(|_| async { thread::current().name().map(String::from) }));
    assert_eq!(r[1].as_deref(), Some("ring#1"));
    assert_eq!(r[2].as_deref(), Some("ring#2"));

    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .thread_name("edge")
        .build()
        .unwrap();
    let r = ok(rt.block_on(|_| async { thread::current().name().map(String::from) }));
    assert_eq!(r[1].as_deref(), Some("edge-1"));
}

#[test]
fn single_worker() {
    for n in [0, 1] {
        // 0 is raised to 1.
        let mut rt = runtime(n);
        assert_eq!(rt.handle().workers(), 1);
        let r = ok(rt.block_on(|w| async move {
            monoio::time::sleep(Duration::from_millis(1)).await;
            (w.index, w.workers, worker_index())
        }));
        assert_eq!(r, vec![(0, 1, Some(0))]);
        let r = ok(rt.block_on(|w| async move { w.index + 10 }));
        assert_eq!(r, vec![10]);
    }
}

#[test]
fn worker_futures_run_their_spawned_tasks() {
    let mut rt = runtime(3);
    let r = ok(rt.block_on(|w| async move {
        let t = monoio::spawn(async move { worker_index().unwrap() * 100 });
        t.await.unwrap() + w.index
    }));
    assert_eq!(r, vec![0, 101, 202]);
}

// ===== hooks =====

#[test]
fn start_and_stop_hooks_run_in_the_runtime() {
    let started = Arc::new(Mutex::new(Vec::new()));
    let stopped = Arc::new(AtomicUsize::new(0));
    let (s, t) = (started.clone(), stopped.clone());
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(3)
        .on_thread_start(move || {
            // The runtime is current: ring APIs and the handle work here.
            uring::ring_handle().expect("ring of this worker");
            assert_eq!(Handle::current().workers(), 3);
            s.lock().unwrap().push(worker_index().unwrap());
        })
        .on_thread_stop(move || {
            uring::ring_handle().expect("ring of this worker");
            assert_eq!(Handle::current().workers(), 3);
            assert!(worker_index().is_some());
            t.fetch_add(1, SeqCst);
        })
        .build()
        .unwrap();
    ok(rt.block_on(|_| async {}));
    // Each background worker runs its start hook before its first run.
    let mut s = started.lock().unwrap().clone();
    s.sort_unstable();
    assert_eq!(s, vec![0, 1, 2]);
    assert_eq!(stopped.load(SeqCst), 0);
    drop(rt);
    assert_eq!(stopped.load(SeqCst), 3);
}

#[test]
fn park_hooks_run() {
    let parks = Arc::new(AtomicUsize::new(0));
    let unparks = Arc::new(AtomicUsize::new(0));
    let (p, u) = (parks.clone(), unparks.clone());
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(2)
        .on_thread_park(move || {
            p.fetch_add(1, SeqCst);
        })
        .on_thread_unpark(move || {
            u.fetch_add(1, SeqCst);
        })
        .build()
        .unwrap();
    ok(rt.block_on(|_| async {
        for _ in 0..3 {
            monoio::time::sleep(Duration::from_millis(5)).await;
        }
    }));
    let (p, u) = (parks.load(SeqCst), unparks.load(SeqCst));
    assert!(p >= 2, "parks {p}");
    assert!(u >= 2, "unparks {u}");
}

// ===== listen =====

#[cfg(feature = "macros")]
#[test]
fn listen_spreads_connections_over_workers() {
    const WORKERS: usize = 4;
    const CONNS: usize = 200;
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(WORKERS)
        .listen("127.0.0.1:0", ListenerOpts::new())
        .shutdown_grace(Duration::from_secs(5))
        .build()
        .unwrap();
    let (addr_tx, addr_rx) = mpsc::channel::<std::net::SocketAddr>();
    let guard = ShutdownOnDrop(rt.handle().clone());
    let client = thread::spawn(move || {
        let _guard = guard;
        let addr = addr_rx.recv().unwrap();
        for i in 0..CONNS {
            echo::once(addr, i as u8);
        }
    });
    let r = ok(rt.block_on(move |w| {
        let tx = addr_tx.clone();
        async move {
            assert_eq!(w.listeners(), 1);
            assert_eq!(
                w.listener(1).err().map(|e| e.kind()),
                Some(std::io::ErrorKind::NotFound)
            );
            let l = w.listener(0).unwrap();
            let addr = l.local_addr().unwrap();
            if w.index == 0 {
                tx.send(addr).unwrap();
            }
            (addr.port(), echo::accept_until_stopped(l).await)
        }
    }));
    client.join().unwrap();
    let per: Vec<usize> = r.iter().map(|x| x.1).collect();
    println!("connections per worker: {per:?}");
    assert_ne!(r[0].0, 0);
    assert!(r.iter().all(|x| x.0 == r[0].0), "ports differ: {r:?}");
    assert_eq!(per.iter().sum::<usize>(), CONNS);
    assert!(per.iter().all(|&c| c > 0), "a worker got nothing: {per:?}");
    assert!(rt.handle().is_stopping());
}

#[test]
fn listen_on_busy_port_fails_build() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap();
    let err = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .listen(addr, ListenerOpts::new())
        .build()
        .unwrap_err();
    println!("{err}");
    assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse, "{err}");
}

#[cfg(feature = "utils")]
fn two_cpus() -> Option<[usize; 2]> {
    if thread::available_parallelism().map_or(1, |n| n.get()) < 2 {
        eprintln!("skip: fewer than 2 CPUs");
        return None;
    }
    // SAFETY: plain syscall into a zeroed cpu_set_t we own.
    let mut set: uring::libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let ok =
        unsafe { uring::libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) == 0 };
    if !ok {
        return Some([0, 1]);
    }
    let cpus: Vec<usize> = (0..uring::libc::CPU_SETSIZE as usize)
        .filter(|&c| unsafe { uring::libc::CPU_ISSET(c, &set) })
        .take(2)
        .collect();
    if cpus.len() < 2 {
        eprintln!("skip: fewer than 2 CPUs in the affinity mask");
        return None;
    }
    Some([cpus[0], cpus[1]])
}

#[cfg(feature = "utils")]
#[test]
fn steer_by_cpu_needs_pinning() {
    let err = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .listen("127.0.0.1:0", ListenerOpts::new())
        .steer_by_cpu(true)
        .build()
        .unwrap_err();
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
}

/// Unpinned (the default), steering is off and says why.
#[test]
fn steering_is_off_without_pinning() {
    let rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .listen("127.0.0.1:0", ListenerOpts::new())
        .build()
        .unwrap();
    let s = rt.handle().steering().clone();
    assert!(!s.is_on(), "{s}");
    #[cfg(feature = "utils")]
    assert!(s.to_string().contains("not pinned"), "{s}");
}

/// Pinned, the automatic choice looks at the interfaces: loopback never qualifies (every
/// connection's packets are processed on the client's CPU), so these sockets are not steered.
#[cfg(feature = "utils")]
#[test]
fn automatic_steering_skips_loopback() {
    use std::os::fd::AsRawFd;
    let Some(cpus) = two_cpus() else { return };
    let launched = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .pin_threads(cpus)
        .listen("127.0.0.1:0", ListenerOpts::new())
        .launch(|w| async move {
            let l = w.listener(0).unwrap();
            let mut v: uring::libc::c_int = 0;
            let mut len = std::mem::size_of::<uring::libc::c_int>() as uring::libc::socklen_t;
            // SAFETY: getsockopt into an int we own.
            unsafe {
                uring::libc::getsockopt(
                    l.as_raw_fd(),
                    uring::libc::SOL_SOCKET,
                    uring::libc::SO_INCOMING_CPU,
                    &mut v as *mut _ as *mut uring::libc::c_void,
                    &mut len,
                )
            };
            v
        });
    let launched = match launched {
        Ok(l) => l,
        Err(e) => {
            eprintln!("skip: could not pin 2 workers: {e}");
            return;
        }
    };
    let s = launched.handle().steering().clone();
    assert!(s.to_string().contains("loopback"), "{s}");
    for r in launched.join() {
        assert_eq!(
            r.unwrap(),
            -1,
            "SO_INCOMING_CPU set although steering is off"
        );
    }
}

#[cfg(feature = "utils")]
#[test]
fn steer_by_cpu_sets_incoming_cpu() {
    use std::os::fd::AsRawFd;
    let Some(cpus) = two_cpus() else { return };
    // `launch`: worker 0 is pinned on its own thread, not on the test thread.
    let launched = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .pin_threads(cpus)
        .listen("127.0.0.1:0", ListenerOpts::new())
        .steer_by_cpu(true)
        .launch(|w| async move {
            let l = w.listener(0).unwrap();
            let mut v: uring::libc::c_int = -1;
            let mut len = std::mem::size_of::<uring::libc::c_int>() as uring::libc::socklen_t;
            // SAFETY: getsockopt into an int we own.
            let rc = unsafe {
                uring::libc::getsockopt(
                    l.as_raw_fd(),
                    uring::libc::SOL_SOCKET,
                    uring::libc::SO_INCOMING_CPU,
                    &mut v as *mut _ as *mut uring::libc::c_void,
                    &mut len,
                )
            };
            assert_eq!(rc, 0, "{}", std::io::Error::last_os_error());
            (w.index, w.cpu, v as usize)
        });
    let launched = match launched {
        Ok(l) => l,
        Err(e) => {
            eprintln!("skip: could not pin 2 workers: {e}");
            return;
        }
    };
    let r = ok(launched.join());
    assert_eq!(
        r,
        vec![(0, Some(cpus[0]), cpus[0]), (1, Some(cpus[1]), cpus[1])]
    );
}

// ===== shutdown =====

#[test]
fn shutdown_from_plain_thread_without_grace() {
    let mut rt = runtime(3);
    let h = rt.handle().clone();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        h.shutdown();
    });
    let r = rt.block_on(|_| std::future::pending::<()>());
    t.join().unwrap();
    assert!(
        r.iter().all(|r| matches!(r, Err(WorkerError::Stopped))),
        "{r:?}"
    );
    assert!(rt.handle().is_stopping());

    // Final: the next run stops at once, even futures that would return at once.
    let begin = Instant::now();
    let r = rt.block_on(|_| async { 1 });
    assert!(
        r.iter().all(|r| r.as_ref().unwrap_err().is_stopped()),
        "{r:?}"
    );
    assert!(begin.elapsed() < Duration::from_secs(2));
}

#[test]
fn shutdown_with_grace_lets_futures_finish() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(3)
        .shutdown_grace(Duration::from_secs(5))
        .build()
        .unwrap();
    let h = rt.handle().clone();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        let at = Instant::now();
        h.shutdown();
        at
    });
    let r = ok(rt.block_on(|w| async move {
        multi_thread::stopping().await;
        assert!(Handle::current().is_stopping());
        // Already stopping: resolves at once.
        multi_thread::stopping().await;
        w.index
    }));
    let elapsed = t.join().unwrap().elapsed();
    assert_eq!(r, vec![0, 1, 2]);
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
}

#[test]
fn shutdown_grace_expires() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .shutdown_grace(Duration::from_millis(100))
        .build()
        .unwrap();
    let h = rt.handle().clone();
    let t = thread::spawn(move || {
        thread::sleep(Duration::from_millis(20));
        let at = Instant::now();
        h.shutdown();
        at
    });
    let r = rt.block_on(|w| async move {
        if w.index == 0 {
            multi_thread::stopping().await;
            0
        } else {
            // Ignores the shutdown: dropped once the grace period is over.
            std::future::pending::<usize>().await
        }
    });
    let elapsed = t.join().unwrap().elapsed();
    assert_eq!(*r[0].as_ref().unwrap(), 0);
    assert!(r[1].as_ref().unwrap_err().is_stopped(), "{r:?}");
    assert!(elapsed >= Duration::from_millis(90), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");
}

#[test]
fn shutdown_from_a_worker() {
    let mut rt = runtime(3);
    let r = rt.block_on(|w| async move {
        if w.index == 2 {
            monoio::time::sleep(Duration::from_millis(10)).await;
            Handle::current().shutdown();
        }
        std::future::pending::<()>().await
    });
    assert!(
        r.iter().all(|r| r.as_ref().unwrap_err().is_stopped()),
        "{r:?}"
    );
}

#[test]
fn shutdown_timeout() {
    let mut rt = runtime(3);
    ok(rt.block_on(|_| async {}));
    assert!(rt.shutdown_timeout(Duration::from_secs(10)));

    // A stop hook that blocks worker 1's thread: the wait gives up.
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .on_thread_stop(|| {
            if worker_index() == Some(1) {
                thread::sleep(Duration::from_millis(1500));
            }
        })
        .build()
        .unwrap();
    ok(rt.block_on(|_| async {}));
    let begin = Instant::now();
    assert!(!rt.shutdown_timeout(Duration::from_millis(100)));
    assert!(begin.elapsed() < Duration::from_millis(1000));
}

// ===== panics =====

#[test]
fn panic_stops_the_other_workers() {
    let mut rt = runtime(3);
    let mut r = rt.block_on(|w| async move {
        if w.index == 1 {
            panic!("boom")
        }
        std::future::pending::<()>().await
    });
    assert!(r[0].as_ref().unwrap_err().is_stopped(), "{r:?}");
    assert!(r[2].as_ref().unwrap_err().is_stopped(), "{r:?}");
    assert_eq!(panic_text(r.remove(1).unwrap_err()), "boom");
    // The future's panic was caught: every worker runs again.
    assert_eq!(ok(rt.block_on(|w| async move { w.index })), vec![0, 1, 2]);
}

#[test]
fn panic_without_stop_on_panic() {
    let mut rt = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(3)
        .stop_on_panic(false)
        .build()
        .unwrap();
    let mut r = rt.block_on(|w| async move {
        if w.index == 1 {
            panic!("alone")
        }
        monoio::time::sleep(Duration::from_millis(50)).await;
        w.index
    });
    assert_eq!(*r[0].as_ref().unwrap(), 0);
    assert_eq!(*r[2].as_ref().unwrap(), 2);
    assert_eq!(panic_text(r.remove(1).unwrap_err()), "alone");
}

#[test]
fn panic_in_the_factory() {
    let mut rt = runtime(3);
    let mut r = rt.block_on(|w| {
        if w.index == 2 {
            panic!("factory")
        }
        std::future::pending::<()>()
    });
    assert!(r[0].as_ref().unwrap_err().is_stopped(), "{r:?}");
    assert!(r[1].as_ref().unwrap_err().is_stopped(), "{r:?}");
    assert_eq!(panic_text(r.remove(2).unwrap_err()), "factory");
    assert_eq!(ok(rt.block_on(|w| async move { w.index })), vec![0, 1, 2]);
}

/// With `sync`, `Runtime::block_on` runs the root future as a spawned task, so a panic of
/// another task that unwinds `block_on` does not drop it: the worker's share of the run must be
/// reported without the root future's `Drop`, or the other workers wait forever.
#[test]
fn panic_in_a_spawned_task_poisons_the_worker() {
    within(Duration::from_secs(20), || {
        let mut rt = runtime(3);
        let mut r = rt.block_on(|w| async move {
            if w.index == 1 {
                // Not caught by the worker's future: unwinds worker 1's `block_on`.
                monoio::spawn(async { panic!("task") });
            }
            std::future::pending::<()>().await
        });
        assert!(r[0].as_ref().unwrap_err().is_stopped(), "{r:?}");
        assert!(r[2].as_ref().unwrap_err().is_stopped(), "{r:?}");
        assert_eq!(panic_text(r.remove(1).unwrap_err()), "task");

        // Worker 1 is gone from now on; the others still run.
        for _ in 0..2 {
            let r = rt.block_on(|w| async move {
                monoio::time::sleep(Duration::from_millis(5)).await;
                w.index
            });
            assert_eq!(*r[0].as_ref().unwrap(), 0);
            assert!(matches!(r[1], Err(WorkerError::Gone)), "{r:?}");
            assert_eq!(*r[2].as_ref().unwrap(), 2);
        }
    });
}

// ===== rings keep going =====

#[test]
fn finished_worker_keeps_driving_its_ring() {
    let mut rt = runtime(2);
    let flag = Arc::new(AtomicBool::new(false));
    let f = flag.clone();
    let r = ok(rt.block_on(move |w| {
        let f = f.clone();
        async move {
            if w.index == 0 {
                monoio::spawn(async move {
                    monoio::time::sleep(Duration::from_millis(20)).await;
                    f.store(true, SeqCst);
                });
            } else {
                monoio::time::sleep(Duration::from_millis(100)).await;
            }
            w.index
        }
    }));
    assert_eq!(r, vec![0, 1]);
    assert!(flag.load(SeqCst), "worker 0 stopped driving its ring");
}

#[test]
fn msg_ring_between_workers() {
    let mut rt = runtime(2);
    // Worker 1 installs its mailbox before worker 0 sends (completions without a hook are
    // dropped).
    let barrier = Arc::new(Barrier::new(2));
    let r = ok(rt.block_on(move |w| {
        let barrier = barrier.clone();
        async move {
            assert_eq!(w.rings.len(), 2);
            if w.index == 0 {
                barrier.wait();
                uring::msg_ring(&w.rings[1], 7, 42).await.unwrap();
                None
            } else {
                let mailbox = uring::msg_receiver();
                barrier.wait();
                Some(mailbox.recv().await)
            }
        }
    }));
    assert_eq!(r, vec![None, Some((7, 42))]);
}

// ===== launch =====

#[test]
fn launch_and_join() {
    let launched = RuntimeBuilder::<IoUringDriver>::new()
        .enable_timer()
        .multi_thread()
        .worker_threads(3)
        .launch(|w| async move {
            monoio::time::sleep(Duration::from_millis(10)).await;
            (w.index, thread::current().name().map(String::from))
        })
        .unwrap();
    assert_eq!(launched.handle().workers(), 3);
    let r = ok(launched.join());
    for (i, (index, name)) in r.into_iter().enumerate() {
        assert_eq!(index, i);
        // With `launch`, worker 0 runs on a named thread too.
        assert_eq!(name.as_deref(), Some(format!("monoio-worker-{i}").as_str()));
    }
}

#[test]
fn launch_shutdown_from_handle() {
    let launched = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .launch(|_| std::future::pending::<()>())
        .unwrap();
    assert!(!launched.is_finished());
    launched.handle().shutdown();
    let r = launched.join();
    assert!(
        r.iter().all(|r| r.as_ref().unwrap_err().is_stopped()),
        "{r:?}"
    );
}

#[cfg(feature = "utils")]
#[test]
fn launch_with_bad_cpu_fails() {
    let ran = Arc::new(AtomicBool::new(false));
    let r = ran.clone();
    let err = RuntimeBuilder::<IoUringDriver>::new()
        .multi_thread()
        .worker_threads(2)
        .pin_threads([0, 100_000])
        .launch(move |_| {
            r.store(true, SeqCst);
            async {}
        })
        .expect_err("cpu 100000 must fail");
    println!("{err}");
    assert!(err.to_string().contains("worker 1"), "{err}");
    assert!(!ran.load(SeqCst));
}

// ===== sync: blocking pool, remote spawn =====

#[cfg(feature = "sync")]
mod sync {
    use std::{
        collections::{HashMap, HashSet},
        panic::{catch_unwind, AssertUnwindSafe},
    };

    use monoio::{
        blocking::{DefaultThreadPool, JoinError},
        io::{AsyncReadRent, AsyncReadRentExt, AsyncWriteRent, AsyncWriteRentExt},
        net::TcpListener,
    };

    use super::*;

    fn remote(n: usize) -> Rt {
        RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .multi_thread()
            .worker_threads(n)
            .remote_spawn(true)
            .build()
            .unwrap()
    }

    fn join_panic_text(e: JoinError) -> String {
        let p = e.try_into_panic().expect("a panic");
        p.downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_default()
    }

    #[test]
    fn shared_blocking_pool() {
        let pool = DefaultThreadPool::builder()
            .core_threads(2)
            .max_threads(2)
            .thread_name("shared-blocking")
            .build()
            .unwrap();
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .multi_thread()
            .worker_threads(3)
            .blocking_pool(pool)
            .build()
            .unwrap();
        let r = ok(rt.block_on(|_| async {
            let mut seen = Vec::new();
            let jobs: Vec<_> = (0..8)
                .map(|_| {
                    monoio::spawn_blocking(|| {
                        thread::sleep(Duration::from_millis(2));
                        let t = thread::current();
                        (t.id(), t.name().map(String::from))
                    })
                })
                .collect();
            for j in jobs {
                seen.push(j.await.unwrap());
            }
            seen
        }));
        let all: Vec<_> = r.into_iter().flatten().collect();
        assert_eq!(all.len(), 24);
        let ids: HashSet<_> = all.iter().map(|x| x.0).collect();
        assert!(ids.len() <= 2, "{} pool threads", ids.len());
        for (_, name) in &all {
            assert!(
                name.as_deref()
                    .unwrap_or("")
                    .starts_with("shared-blocking-"),
                "{name:?}"
            );
        }
        let pool = rt.handle().blocking_pool().expect("a shared pool");
        assert_eq!(pool.stats().threads, 2);
    }

    #[test]
    fn remote_spawn_is_off_by_default() {
        let rt = runtime(2);
        let err = catch_unwind(AssertUnwindSafe(|| {
            drop(rt.handle().spawn_on(1, || async {}));
        }))
        .expect_err("spawn_on without remote_spawn must panic");
        let msg = err
            .downcast_ref::<&str>()
            .map(|s| s.to_string())
            .or_else(|| err.downcast_ref::<String>().cloned())
            .unwrap_or_default();
        assert!(msg.contains("remote_spawn"), "{msg}");
    }

    #[test]
    fn spawn_on_all_returns_each_index() {
        let mut rt = remote(4);
        let r = ok(rt.block_on(|w| async move {
            if w.index != 0 {
                return vec![];
            }
            let h = Handle::current();
            let mut out = Vec::new();
            for j in h.spawn_on_all(|| async { worker_index().unwrap() }) {
                out.push(j.await.unwrap());
            }
            out
        }));
        assert_eq!(r[0], vec![0, 1, 2, 3]);
    }

    #[test]
    fn round_robin_spawn() {
        let mut rt = remote(4);
        let r = ok(rt.block_on(|w| async move {
            if w.index != 0 {
                return HashMap::new();
            }
            let h = Handle::current();
            let joins: Vec<_> = (0..40)
                .map(|_| h.spawn(|| async { worker_index().unwrap() }))
                .collect();
            let mut counts = HashMap::new();
            for j in joins {
                *counts.entry(j.await.unwrap()).or_insert(0usize) += 1;
            }
            counts
        }));
        let counts = &r[0];
        assert_eq!(counts.len(), 4, "{counts:?}");
        assert!(counts.values().all(|&c| c == 10), "{counts:?}");
    }

    #[test]
    fn burst_into_one_worker() {
        const N: usize = 10_000;
        let mut rt = remote(3);
        let ran = Arc::new(AtomicUsize::new(0));
        let ran2 = ran.clone();
        let r = ok(rt.block_on(move |w| {
            let ran = ran2.clone();
            async move {
                if w.index != 0 {
                    return 0;
                }
                let h = Handle::current();
                let joins: Vec<_> = (0..N)
                    .map(|k| {
                        let ran = ran.clone();
                        h.spawn_on(1, move || async move {
                            ran.fetch_add(1, SeqCst);
                            (worker_index().unwrap(), k)
                        })
                    })
                    .collect();
                let mut good = 0;
                for (k, j) in joins.into_iter().enumerate() {
                    let (i, kk) = j.await.unwrap();
                    assert_eq!((i, kk), (1, k));
                    good += 1;
                }
                good
            }
        }));
        assert_eq!(r[0], N);
        assert_eq!(ran.load(SeqCst), N);
    }

    #[test]
    fn spawn_on_self_runs_locally() {
        let mut rt = remote(2);
        let r = ok(rt.block_on(|w| async move {
            let h = Handle::current();
            let me = thread::current().id();
            let (i, id) = h
                .spawn_on(w.index, || async {
                    (worker_index(), thread::current().id())
                })
                .await
                .unwrap();
            assert_eq!(i, Some(w.index));
            id == me
        }));
        assert_eq!(r, vec![true, true]);
    }

    #[test]
    fn remote_panics_become_join_errors() {
        let mut rt = remote(2);
        let r = ok(rt.block_on(|w| async move {
            if w.index != 0 {
                return;
            }
            let h = Handle::current();
            let e = h
                .spawn_on(1, || async { panic!("remote task") })
                .await
                .unwrap_err();
            assert!(e.is_panic());
            assert_eq!(join_panic_text(e), "remote task");
            let e = h
                .spawn_on(1, || -> std::future::Ready<()> { panic!("remote closure") })
                .await
                .unwrap_err();
            assert_eq!(join_panic_text(e), "remote closure");
            // Worker 1 survived both.
            assert_eq!(
                h.spawn_on(1, || async { worker_index() }).await.unwrap(),
                Some(1)
            );
        }));
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn queued_remote_spawn_is_canceled_on_drop() {
        let rt = remote(2);
        // Queued while no `block_on` runs, then the runtime goes: never started.
        let queued = rt.handle().spawn_on(1, || async { 1 });
        drop(rt);
        assert!(matches!(
            futures::executor::block_on(queued),
            Err(e) if e.is_cancelled()
        ));
    }

    /// Wait up to 5 s for a handle to finish, then take its result.
    fn finished<T>(
        mut j: monoio::multi_thread::RemoteJoinHandle<T>,
    ) -> Option<Result<T, JoinError>> {
        let begin = Instant::now();
        while !j.is_finished() {
            if begin.elapsed() > Duration::from_secs(5) {
                return None;
            }
            thread::sleep(Duration::from_millis(5));
        }
        Some(futures::executor::block_on(&mut j))
    }

    /// Spawn `make()` on worker 1 from worker 0, wait until it started, return its handle.
    fn spawn_started<F, Fut>(rt: &mut Rt, make: F) -> monoio::multi_thread::RemoteJoinHandle<()>
    where
        F: Fn() -> Fut + Send + Sync + Clone + 'static,
        Fut: std::future::Future<Output = ()> + 'static,
    {
        let mut r = ok(rt.block_on(move |w| {
            let make = make.clone();
            async move {
                if w.index != 0 {
                    return None;
                }
                let (tx, rx) = futures::channel::oneshot::channel::<()>();
                let j = Handle::current().spawn_on(1, move || async move {
                    tx.send(()).unwrap();
                    make().await
                });
                rx.await.unwrap();
                Some(j)
            }
        }));
        r.remove(0).unwrap()
    }

    #[test]
    fn ready_remote_task_is_canceled_on_drop() {
        let mut rt = remote(2);
        // Always in worker 1's ready queue: dropped with its runtime.
        let j = spawn_started(&mut rt, || async {
            loop {
                monoio::task::yield_now().await;
            }
        });
        assert!(!j.is_finished());
        drop(rt);
        assert!(matches!(finished(j), Some(Err(e)) if e.is_cancelled()));
    }

    /// A remote task parked on its worker's timer when the runtime is dropped. Its handle must
    /// resolve to `Canceled` (`RemoteJoinHandle` docs). The runtime keeps no list of its
    /// tasks: a parked task is held only by its waker, here in worker 1's timer wheel, and
    /// dropping the runtime does not drop such tasks, so `Done` is never dropped and the
    /// handle never resolves (the same with a pending IO op or event_channel recv).
    #[test]
    fn pending_remote_task_is_canceled_on_drop() {
        let mut rt = remote(2);
        let j = spawn_started(&mut rt, || async {
            monoio::time::sleep(Duration::from_secs(3600)).await;
        });
        assert!(!j.is_finished());
        // Still pending across runs.
        ok(rt.block_on(|_| async {}));
        assert!(!j.is_finished());
        drop(rt);
        let r = finished(j);
        assert!(
            matches!(r, Some(Err(ref e)) if e.is_cancelled()),
            "handle of a parked remote task did not resolve after the runtime was dropped: {:?}",
            r.map(|r| r.map_err(|e| e.is_cancelled()))
        );
    }

    #[test]
    fn tcp_echo_between_workers() {
        let mut rt = remote(3);
        let r = ok(rt.block_on(|w| async move {
            if w.index != 0 {
                return 0;
            }
            let h = Handle::current();
            let (tx, rx) = futures::channel::oneshot::channel::<std::net::SocketAddr>();
            let server = h.spawn_on(1, move || async move {
                let l = TcpListener::bind("127.0.0.1:0").unwrap();
                tx.send(l.local_addr().unwrap()).unwrap();
                let (mut c, _) = l.accept().await.unwrap();
                let mut total = 0;
                loop {
                    let (res, buf) = c.read(vec![0u8; 4096]).await;
                    let n = res.unwrap();
                    if n == 0 {
                        break;
                    }
                    total += n;
                    let (res, _) = c.write_all(buf[..n].to_vec()).await;
                    res.unwrap();
                }
                (worker_index().unwrap(), total)
            });
            let addr = rx.await.unwrap();
            let client = h.spawn_on(2, move || async move {
                let mut c = monoio::net::TcpStream::connect(addr).await.unwrap();
                let payload: Vec<u8> = (0..10_000u32).map(|x| x as u8).collect();
                let (res, _) = c.write_all(payload.clone()).await;
                res.unwrap();
                let (res, back) = c.read_exact(vec![0u8; payload.len()]).await;
                res.unwrap();
                assert_eq!(back, payload);
                c.shutdown().await.unwrap();
                worker_index().unwrap()
            });
            assert_eq!(client.await.unwrap(), 2);
            let (i, total) = server.await.unwrap();
            assert_eq!(i, 1);
            total
        }));
        assert_eq!(r[0], 10_000);
    }

    #[test]
    fn spawn_on_from_plain_thread() {
        let mut rt = RuntimeBuilder::<IoUringDriver>::new()
            .multi_thread()
            .worker_threads(3)
            .remote_spawn(true)
            .shutdown_grace(Duration::from_secs(5))
            .build()
            .unwrap();
        let guard = ShutdownOnDrop(rt.handle().clone());
        let client = thread::spawn(move || {
            let h = guard.0.clone();
            let _guard = guard;
            let mut out = Vec::new();
            for i in [1, 2, 0] {
                out.push(
                    futures::executor::block_on(h.spawn_on(i, || async {
                        (worker_index(), thread::current().name().map(String::from))
                    }))
                    .unwrap(),
                );
            }
            out
        });
        let r = ok(rt.block_on(|w| async move {
            multi_thread::stopping().await;
            w.index
        }));
        assert_eq!(r, vec![0, 1, 2]);
        let out = client.join().unwrap();
        assert_eq!(out[0], (Some(1), Some("monoio-worker-1".into())));
        assert_eq!(out[1], (Some(2), Some("monoio-worker-2".into())));
        assert_eq!(out[2].0, Some(0));
    }
}
