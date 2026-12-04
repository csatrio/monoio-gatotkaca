//! Multi-threaded runtime: N io_uring rings ("workers"), one thread each, all running the same
//! server code. The kernel balances connections between them through `SO_REUSEPORT`.
//!
//! ```no_run
//! use monoio::{net::TcpListener, IoUringDriver, RuntimeBuilder};
//!
//! let mut rt = RuntimeBuilder::<IoUringDriver>::new()
//!     .enable_timer()
//!     .multi_thread()
//!     .worker_threads(4)
//!     .on_thread_start(|| println!("ring {:?} up", monoio::multi_thread::worker_index()))
//!     .build()
//!     .unwrap();
//! // The same factory runs on every ring; the calling thread is worker 0.
//! let results = rt.block_on(|_worker| async move {
//!     // `bind` sets SO_REUSEPORT: every ring joins the port's group and the kernel spreads
//!     // connections over them by a hash of the connection's addresses.
//!     let listener = TcpListener::bind("0.0.0.0:8080")?;
//!     loop {
//!         let (_conn, _) = listener.accept().await?;
//!         // serve it on this ring (monoio::spawn)
//!     }
//!     #[allow(unreachable_code)]
//!     Ok::<_, std::io::Error>(())
//! });
//! ```
//!
//! # Model
//!
//! - **Thread per ring.** Every worker is a full runtime with its own ring, built from the same
//!   [`RuntimeBuilder`] template. Tasks are `!Send` and stay on the ring that spawned them.
//! - **Same code everywhere.** [`MultiThreadRuntime::block_on`] runs one factory
//!   (`Fn(WorkerInfo) -> Future`) on every worker and returns each worker's result in worker
//!   order once all of them returned. A worker whose future returned keeps driving its ring
//!   (its spawned tasks, cross-ring messages) until the last one is done. Like a single runtime,
//!   tasks run only inside `block_on`.
//! - **Worker 0 is the calling thread** ([`build`](MultiThreadBuilder::build) builds its runtime
//!   there); workers `1..n` are background threads. [`launch`](MultiThreadBuilder::launch) runs
//!   worker 0 on a background thread too.
//! - **Listeners.** Bind inside the factory (`TcpListener::bind` sets `SO_REUSEPORT`), or let
//!   [`listen`](MultiThreadBuilder::listen) bind one socket per worker in `build`, in worker
//!   order, so a busy port fails `build` and no ring takes all early connections:
//!   [`WorkerInfo::listener`].
//! - **Steering** (automatic): with [`pin_threads`](MultiThreadBuilder::pin_threads), `build`
//!   sets `SO_INCOMING_CPU` on the `listen` sockets when the host spreads receive processing
//!   over the ring CPUs (RPS or RSS), so the kernel gives each connection to the ring on the CPU
//!   that processes its packets; otherwise the kernel hashes connections over the rings.
//!   [`Handle::steering`] says which, and why; [`steer_by_cpu`](MultiThreadBuilder::steer_by_cpu)
//!   forces it either way.
//! - **Thread hooks.** `on_thread_start` / `on_thread_stop` run on every ring thread with its
//!   runtime current (so they can use `uring::*`, [`monoio::spawn`](crate::spawn),
//!   [`Handle::current`]); `on_thread_park` / `on_thread_unpark` run around every park.
//! - **Shutdown.** [`Handle::shutdown`] (from any thread) stops the runtime: on every worker
//!   [`stopping()`] resolves, and after [`shutdown_grace`](MultiThreadBuilder::shutdown_grace)
//!   (default 0) the factory's future is dropped ([`WorkerError::Stopped`]). Each worker has a
//!   small control channel (an [`event_channel`](crate::uring::event_channel)) that carries
//!   these wakeups. Dropping the runtime ends the threads; tasks still spawned are dropped with
//!   their runtime.
//! - **Panics.** A panic in a worker's future, or in a task that unwinds its `block_on`, is
//!   returned as [`WorkerError::Panicked`] and, by default
//!   ([`stop_on_panic`](MultiThreadBuilder::stop_on_panic)), stops every other worker: a server
//!   that lost a ring has also lost the connections queued on that ring's listener.
//! - **Blocking work** (`sync` feature): every worker gets a clone of one `DefaultThreadPool`
//!   (`MultiThreadBuilder::blocking_pool`).
//! - **Remote spawn** (`sync` feature, opt in with `MultiThreadBuilder::remote_spawn`):
//!   `Handle::spawn_on(i, || async { .. })`
//!   sends a `Send` closure to worker `i`, which builds and spawns the `!Send` future there.

use std::{
    cell::{Cell, RefCell},
    fmt,
    future::{poll_fn, Future},
    io,
    net::{SocketAddr, ToSocketAddrs},
    os::fd::{AsRawFd, RawFd},
    panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
    pin::Pin,
    rc::Rc,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc, Condvar, Mutex,
    },
    task::{Context, Poll, Waker},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

#[cfg(feature = "sync")]
pub mod compat;
#[cfg(feature = "sync")]
mod remote;
#[cfg(feature = "utils")]
mod steer;
#[cfg(feature = "sync")]
pub use remote::RemoteJoinHandle;

#[cfg(feature = "sync")]
use crate::blocking::DefaultThreadPool;
use crate::{
    builder::Buildable,
    driver::{
        raw::{opcode, types, RawOp, RingHandle},
        Driver,
    },
    net::{ListenerOpts, TcpListener},
    runtime::{Hook, ParkHooks},
    uring::{EventChannelBuilder, EventReceiver, EventSender},
    Runtime, RuntimeBuilder,
};

/// Control messages a worker handles before it lets its other tasks run (tokio's
/// `event_interval`).
pub const INBOX_BATCH: usize = 61;

/// Queued control messages per worker without remote spawn (wakeups only).
const CONTROL_CAPACITY: u32 = 1024;
/// Queued messages per worker with remote spawn; a spawn beyond it waits for room.
#[cfg(feature = "sync")]
const REMOTE_CAPACITY: u32 = 1 << 24;

pub(crate) enum Msg {
    /// Look at the shared state again (shutdown, a stop after a panic, all workers done).
    Wake,
    /// Run a closure on the worker (remote spawn).
    #[cfg(feature = "sync")]
    Run(Box<dyn FnOnce() + Send>),
    /// Start a task placed on this worker by [`compat::spawn`].
    #[cfg(feature = "sync")]
    Task(compat::Placed),
}

// ===== builder =====

type BuilderFn<D> = dyn Fn(&WorkerInfo) -> RuntimeBuilder<D> + Send + Sync;
type NameFn = dyn Fn(usize) -> String + Send + Sync;

#[allow(clippy::large_enum_variant)] // built once per runtime
enum Source<D> {
    /// `RuntimeBuilder::multi_thread`: every worker gets a copy.
    Template(RuntimeBuilder<D>),
    /// Called on each worker's thread (after pinning), e.g. `ThreadPerCore::builder`.
    #[cfg_attr(not(feature = "utils"), allow(dead_code))]
    PerWorker(Arc<BuilderFn<D>>),
}

#[cfg(feature = "sync")]
enum Blocking {
    /// One pool for every worker (the given one, or a default pool).
    Shared(Option<DefaultThreadPool>),
    /// Leave each worker's blocking setting as its builder has it.
    #[cfg_attr(not(feature = "utils"), allow(dead_code))]
    Keep,
}

/// How errors name the runtime and its threads.
#[derive(Clone, Copy)]
#[cfg_attr(not(feature = "utils"), allow(dead_code))]
pub(crate) struct Label {
    pub(crate) owner: &'static str,
    pub(crate) unit: &'static str,
}

const LABEL: Label = Label {
    owner: "multi_thread",
    unit: "worker",
};

impl<D> RuntimeBuilder<D> {
    /// Build a multi-threaded runtime: [`worker_threads`](MultiThreadBuilder::worker_threads)
    /// rings, one thread each, each with a runtime built from these settings. See
    /// [`crate::multi_thread`].
    #[must_use]
    pub fn multi_thread(self) -> MultiThreadBuilder<D> {
        MultiThreadBuilder::new(Source::Template(self))
    }
}

/// Settings of a [`MultiThreadRuntime`], from [`RuntimeBuilder::multi_thread`].
pub struct MultiThreadBuilder<D> {
    source: Source<D>,
    worker_threads: Option<usize>,
    thread_name: Arc<NameFn>,
    stack_size: Option<usize>,
    on_thread_start: Option<Hook>,
    on_thread_stop: Option<Hook>,
    park_hooks: ParkHooks,
    #[cfg(feature = "utils")]
    cpus: Option<Vec<usize>>,
    /// `None`: automatic (see `steer_by_cpu`).
    #[cfg(feature = "utils")]
    steer_by_cpu: Option<bool>,
    share_io_wq: bool,
    shutdown_grace: Duration,
    stop_on_panic: bool,
    listen: Vec<io::Result<(SocketAddr, ListenerOpts)>>,
    #[cfg(feature = "sync")]
    blocking: Blocking,
    #[cfg(feature = "sync")]
    remote_spawn: bool,
    label: Label,
}

impl<D> fmt::Debug for MultiThreadBuilder<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiThreadBuilder")
            .field("worker_threads", &self.worker_threads)
            .field("stack_size", &self.stack_size)
            .field("share_io_wq", &self.share_io_wq)
            .field("shutdown_grace", &self.shutdown_grace)
            .field("stop_on_panic", &self.stop_on_panic)
            .field("listen", &self.listen.len())
            .finish_non_exhaustive()
    }
}

impl<D> MultiThreadBuilder<D> {
    fn new(source: Source<D>) -> Self {
        Self {
            source,
            worker_threads: None,
            thread_name: Arc::new(|i| format!("monoio-worker-{i}")),
            stack_size: None,
            on_thread_start: None,
            on_thread_stop: None,
            park_hooks: ParkHooks::default(),
            #[cfg(feature = "utils")]
            cpus: None,
            #[cfg(feature = "utils")]
            steer_by_cpu: None,
            share_io_wq: false,
            shutdown_grace: Duration::ZERO,
            stop_on_panic: true,
            listen: Vec::new(),
            #[cfg(feature = "sync")]
            blocking: Blocking::Shared(None),
            #[cfg(feature = "sync")]
            remote_spawn: false,
            label: LABEL,
        }
    }

    /// A builder whose workers build their runtime with `f`, called on each worker's thread
    /// after pinning (`WorkerInfo::rings` is still empty then). Blocking settings stay as `f`
    /// sets them.
    #[cfg_attr(not(feature = "utils"), allow(dead_code))]
    pub(crate) fn per_worker<F>(f: F, label: Label) -> Self
    where
        F: Fn(&WorkerInfo) -> RuntimeBuilder<D> + Send + Sync + 'static,
    {
        let mut b = Self::new(Source::PerWorker(Arc::new(f)));
        b.label = label;
        #[cfg(feature = "sync")]
        {
            b.blocking = Blocking::Keep;
        }
        b
    }

    /// Number of rings (threads), the calling thread (worker 0) included. Default: the CPUs
    /// this process may run on (`std::thread::available_parallelism`). At least 1.
    #[must_use]
    pub fn worker_threads(mut self, n: usize) -> Self {
        self.worker_threads = Some(n.max(1));
        self
    }

    /// Name the background ring threads `{prefix}-{i}` (default `monoio-worker-{i}`). Worker 0
    /// is the calling thread and keeps its name (with [`launch`](Self::launch) it is named too).
    #[must_use]
    pub fn thread_name(mut self, prefix: impl Into<String>) -> Self {
        let prefix = prefix.into();
        self.thread_name = Arc::new(move |i| format!("{prefix}-{i}"));
        self
    }

    /// Name ring thread `i` with `f(i)`.
    #[must_use]
    pub fn thread_name_fn<F>(mut self, f: F) -> Self
    where
        F: Fn(usize) -> String + Send + Sync + 'static,
    {
        self.thread_name = Arc::new(f);
        self
    }

    /// Stack size of the background ring threads (default: the std default).
    #[must_use]
    pub fn thread_stack_size(mut self, size: usize) -> Self {
        self.stack_size = Some(size);
        self
    }

    /// Run `f` on every ring thread once every worker is built, with that worker's runtime
    /// current: it may use `uring::*` (`ring_handle`, `set_cqe_hook`, ...),
    /// [`monoio::spawn`](crate::spawn) (the task runs from the first `block_on` on),
    /// [`Handle::current`] and [`worker_index`]. Like tokio's `on_thread_start`, for the ring
    /// threads only (the blocking pool has its own hooks).
    #[must_use]
    pub fn on_thread_start<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_start = Some(Arc::new(f));
        self
    }

    /// Run `f` on every ring thread when the runtime is dropped, with its runtime current,
    /// before the tasks still on it are dropped. Not run on a worker that panicked.
    #[must_use]
    pub fn on_thread_stop<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_stop = Some(Arc::new(f));
        self
    }

    /// See [`RuntimeBuilder::on_thread_park`].
    #[must_use]
    pub fn on_thread_park<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.park_hooks.on_park = Some(Arc::new(f));
        self
    }

    /// See [`RuntimeBuilder::on_thread_unpark`].
    #[must_use]
    pub fn on_thread_unpark<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.park_hooks.on_unpark = Some(Arc::new(f));
        self
    }

    /// Pin ring thread `i` to `cpus[i % cpus.len()]` (worker 0, the calling thread, is pinned
    /// by [`build`](Self::build)). Default: no pinning.
    #[cfg(feature = "utils")]
    #[must_use]
    pub fn pin_threads(mut self, cpus: impl IntoIterator<Item = usize>) -> Self {
        let cpus: Vec<usize> = cpus.into_iter().collect();
        self.cpus = (!cpus.is_empty()).then_some(cpus);
        self
    }

    /// Force `SO_INCOMING_CPU` steering on (`true`) or off (`false`) instead of the automatic
    /// choice.
    ///
    /// Steering sets `SO_INCOMING_CPU` on each worker's [`listen`](Self::listen) socket to the
    /// CPU the worker is pinned to, so for a new connection the kernel prefers the ring on the
    /// CPU that processed its packets (Linux 6.1+ inside a reuseport group). It needs
    /// [`pin_threads`](Self::pin_threads) (`true` without it fails `build` with
    /// `InvalidInput`).
    ///
    /// **Default: automatic.** With pinned rings, `build` steers if every interface the
    /// `listen` addresses receive on spreads receive processing over the ring CPUs: RPS (each
    /// receive queue's `rps_cpus` covers them) or RSS (the NIC's queue interrupts land on all
    /// of them). A wildcard address checks every physical interface that is up; loopback and
    /// virtual interfaces never qualify. Otherwise it hashes. [`Handle::steering`] tells which,
    /// and why.
    ///
    /// Why not always: without that spread (a single-queue NIC with RPS off) every packet is
    /// processed on the NIC's interrupt CPU, and steering puts every connection on the ring
    /// pinned there (measured: all 64 connections on one of 4 rings, -57% throughput). Over
    /// loopback every connection arrives on the client's CPU. With RPS over the ring CPUs it
    /// measured 4% less server CPU than hashing at equal throughput.
    #[cfg(feature = "utils")]
    #[must_use]
    pub fn steer_by_cpu(mut self, steer: bool) -> Self {
        self.steer_by_cpu = Some(steer);
        self
    }

    /// Share worker 0's io-wq (the kernel's async workers, `IORING_SETUP_ATTACH_WQ`) with every
    /// ring instead of one per ring. Worker 0's runtime is dropped last. Default off.
    #[must_use]
    pub fn share_io_wq(mut self, share: bool) -> Self {
        self.share_io_wq = share;
        self
    }

    /// After [`Handle::shutdown`], how long a worker's future may keep running (to drain its
    /// connections; [`stopping()`] tells it to) before it is dropped. Default 0: dropped at
    /// once.
    #[must_use]
    pub fn shutdown_grace(mut self, grace: Duration) -> Self {
        self.shutdown_grace = grace;
        self
    }

    /// Whether a panic on one worker stops the others (their futures are dropped as in a
    /// shutdown without grace). Default `true`: a lost ring has taken the connections queued on
    /// its listener with it, so restart the process. With `false` the others keep running.
    #[must_use]
    pub fn stop_on_panic(mut self, stop: bool) -> Self {
        self.stop_on_panic = stop;
        self
    }

    /// Bind one listening socket per worker on `addr` in [`build`](Self::build) (worker order,
    /// `SO_REUSEPORT` forced on). Port 0 picks one port for all of them. Each worker gets its
    /// socket with [`WorkerInfo::listener`] (index = order of the `listen` calls). The sockets
    /// stay bound for the runtime's life, across `block_on` calls.
    #[must_use]
    pub fn listen<A: ToSocketAddrs>(mut self, addr: A, opts: ListenerOpts) -> Self {
        let addr = addr.to_socket_addrs().and_then(|mut a| {
            a.next()
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "empty address"))
        });
        self.listen.push(addr.map(|a| (a, opts)));
        self
    }

    /// The blocking pool every ring shares. Default: `DefaultThreadPool::builder().build()`.
    /// A pool or strategy set on the template `RuntimeBuilder` is replaced.
    #[cfg(feature = "sync")]
    #[must_use]
    pub fn blocking_pool(mut self, pool: DefaultThreadPool) -> Self {
        self.blocking = Blocking::Shared(Some(pool));
        self
    }

    /// Enable [`Handle::spawn_on`] and friends (each worker's control channel then also carries
    /// closures, up to 2^24 queued). Default off: the kernel balances connections, and work
    /// stays on the ring that accepted it.
    #[cfg(feature = "sync")]
    #[must_use]
    pub fn remote_spawn(mut self, enable: bool) -> Self {
        self.remote_spawn = enable;
        self
    }

    fn workers(&self) -> usize {
        self.worker_threads.unwrap_or_else(|| {
            thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
    }

    fn cpu_of(&self, i: usize) -> Option<usize> {
        #[cfg(feature = "utils")]
        {
            self.cpus.as_ref().map(|c| c[i % c.len()])
        }
        #[cfg(not(feature = "utils"))]
        {
            let _ = i;
            None
        }
    }

    fn remote(&self) -> bool {
        #[cfg(feature = "sync")]
        {
            self.remote_spawn
        }
        #[cfg(not(feature = "sync"))]
        {
            false
        }
    }

    fn start_error(&self, i: usize, e: io::Error) -> io::Error {
        let Label { owner, unit } = self.label;
        let cpu = self
            .cpu_of(i)
            .map(|c| format!(" (cpu {c})"))
            .unwrap_or_default();
        io::Error::new(
            e.kind(),
            format!("{owner}: {unit} {i}{cpu} failed to start: {e}"),
        )
    }

    /// Whether to steer, and why (see `steer_by_cpu`).
    fn decide_steering(&self) -> io::Result<Steering> {
        #[cfg(feature = "utils")]
        {
            let cpus = self.cpus.as_deref();
            match (self.steer_by_cpu, cpus) {
                (Some(true), None) => Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "multi_thread: steer_by_cpu needs pin_threads",
                )),
                (Some(true), Some(_)) => Ok(Steering::On),
                (Some(false), _) => Ok(Steering::Off("turned off with steer_by_cpu(false)".into())),
                (None, None) => Ok(Steering::Off("rings are not pinned (pin_threads)".into())),
                (None, Some(cpus)) => {
                    let n = self.workers();
                    let ring_cpus: Vec<usize> = (0..n).map(|i| cpus[i % cpus.len()]).collect();
                    let addrs: Vec<SocketAddr> = self
                        .listen
                        .iter()
                        .filter_map(|r| r.as_ref().ok().map(|(a, _)| *a))
                        .collect();
                    Ok(match steer::host_spreads_rx(&addrs, &ring_cpus) {
                        Ok(()) => Steering::On,
                        Err(why) => Steering::Off(why),
                    })
                }
            }
        }
        #[cfg(not(feature = "utils"))]
        {
            Ok(Steering::Off(
                "needs the `utils` feature (pin_threads)".into(),
            ))
        }
    }

    /// One socket per worker for each `listen` address.
    fn bind_listeners(&self, n: usize, steer: bool) -> io::Result<Vec<Vec<std::net::TcpListener>>> {
        let mut per: Vec<Vec<std::net::TcpListener>> = (0..n).map(|_| Vec::new()).collect();
        for spec in &self.listen {
            let (mut addr, mut opts) = match spec {
                Ok(s) => *s,
                Err(e) => return Err(io::Error::new(e.kind(), e.to_string())),
            };
            opts.reuse_port = true;
            for (i, sockets) in per.iter_mut().enumerate() {
                if steer {
                    opts.incoming_cpu = self.cpu_of(i);
                }
                let l = crate::net::tcp::bind_std(addr, &opts).map_err(|e| {
                    let Label { owner, unit } = self.label;
                    io::Error::new(
                        e.kind(),
                        format!("{owner}: binding {addr} for {unit} {i}: {e}"),
                    )
                })?;
                if i == 0 {
                    // Port 0: the others join the port the first one got.
                    addr = l.local_addr()?;
                }
                sockets.push(l);
            }
        }
        Ok(per)
    }
}

impl<D> MultiThreadBuilder<D>
where
    D: Buildable + Driver + AsRawFd + 'static,
{
    /// Start the runtime: build worker 0 on this thread (pinning it if
    /// [`pin_threads`](Self::pin_threads) is set) and start the others. Returns once every
    /// worker is built and worker 0's `on_thread_start` has run (the others run theirs as they
    /// start). If anything fails (a listener, a worker's runtime or pinning), the started
    /// workers are stopped and the first error is returned.
    pub fn build(self) -> io::Result<MultiThreadRuntime<D>> {
        let n = self.workers();
        let steering = self.decide_steering()?;
        let mut listeners = self
            .bind_listeners(n, steering == Steering::On)?
            .into_iter();
        #[cfg(feature = "sync")]
        let pool = match &self.blocking {
            Blocking::Shared(Some(pool)) => Some(pool.clone()),
            Blocking::Shared(None) => Some(DefaultThreadPool::builder().build()?),
            Blocking::Keep => None,
        };
        let remote = self.remote();
        let exited = Arc::new(Exited::default());

        // Worker 0, on this thread.
        let info0 = WorkerInfo::starting(0, self.cpu_of(0), n);
        let listeners0: Arc<[std::net::TcpListener]> = listeners.next().unwrap_or_default().into();
        let built0 = (|| {
            pin(self.cpu_of(0))?;
            let source = match &self.source {
                Source::Template(t) => WorkerSource::Ready(t.clone_template()),
                Source::PerWorker(f) => WorkerSource::Fn(f.clone()),
            };
            let rt = make_runtime(
                source,
                &info0,
                &self.park_hooks,
                #[cfg(feature = "sync")]
                pool.clone(),
                None,
            )?;
            let ring = RingHandle::new(rt.driver())?;
            let (tx, rx) = control_channel(remote)?;
            Ok((rt, ring, tx, rx))
        })();
        let (rt0, ring0, ctl0, ctl_rx0) = built0.map_err(|e| self.start_error(0, e))?;
        let wq_fd = self.share_io_wq.then(|| rt0.driver().as_raw_fd());

        // Workers 1..n.
        let mut started: Vec<Starting<D>> = Vec::with_capacity(n - 1);
        let mut error = None;
        for i in 1..n {
            let spec = WorkerSpec {
                index: i,
                workers: n,
                source: match &self.source {
                    Source::Template(t) => WorkerSource::Ready(t.clone_template()),
                    Source::PerWorker(f) => WorkerSource::Fn(f.clone()),
                },
                park_hooks: self.park_hooks.clone(),
                #[cfg(feature = "sync")]
                pool: pool.clone(),
                wq_fd,
                cpu: self.cpu_of(i),
                listeners: listeners.next().unwrap_or_default().into(),
                remote,
                on_start: self.on_thread_start.clone(),
                on_stop: self.on_thread_stop.clone(),
                exited: exited.clone(),
            };
            match spawn_worker::<D>(spec, &*self.thread_name, self.stack_size) {
                Ok(s) => started.push(s),
                Err(e) => {
                    error = Some(self.start_error(i, e));
                    break;
                }
            }
        }
        let mut rings = vec![ring0];
        let mut workers = vec![Worker::new(ctl0)];
        if error.is_none() {
            for (k, s) in started.iter().enumerate() {
                match s.ready.recv() {
                    Ok(Ok((ring, ctl))) => {
                        rings.push(ring);
                        workers.push(Worker::new(ctl));
                    }
                    Ok(Err(e)) => {
                        error = Some(self.start_error(k + 1, e));
                        break;
                    }
                    Err(_) => {
                        let Label { owner, unit } = self.label;
                        error = Some(io::Error::other(format!(
                            "{owner}: {unit} {} panicked while starting",
                            k + 1
                        )));
                        break;
                    }
                }
            }
        }
        if let Some(e) = error {
            for s in started {
                drop(s.cmd);
                let _ = s.thread.join();
            }
            return Err(e);
        }

        let rings: Arc<[RingHandle]> = rings.into();
        let handle = Handle {
            shared: Arc::new(Shared {
                workers: workers.into_boxed_slice(),
                rings: rings.clone(),
                shutdown: AtomicBool::new(false),
                stop_on_panic: self.stop_on_panic,
                grace: self.shutdown_grace,
                steering,
                #[cfg(feature = "sync")]
                remote,
                #[cfg(feature = "sync")]
                next: AtomicUsize::new(0),
                #[cfg(feature = "sync")]
                pool: pool.map(Mutex::new),
            }),
        };
        let mut cmds = Vec::with_capacity(n - 1);
        let mut threads = Vec::with_capacity(n - 1);
        for s in started {
            // The worker waits on this, so the send only fails if it panicked (join tells).
            let _ = s.cmd.send(Cmd::Go(handle.clone()));
            cmds.push(s.cmd);
            threads.push(s.thread);
        }

        let rt = MultiThreadRuntime {
            worker0: WorkerThread {
                rt: rt0,
                index: 0,
                cpu: self.cpu_of(0),
                ctl: ctl_rx0,
                listeners: listeners0,
                handle: handle.clone(),
                poisoned: false,
            },
            handle,
            cmds,
            threads,
            exited,
            on_thread_stop: self.on_thread_stop.clone(),
            stopped: false,
        };
        if let Some(f) = &self.on_thread_start {
            rt.with_worker0(|| f());
        }
        Ok(rt)
    }

    /// Start the runtime with worker 0 on a background thread too, and run `f` on every
    /// worker (as [`MultiThreadRuntime::block_on`]). Returns once every worker is built (or
    /// with the first error); [`Launched::join`] waits for the results and shuts the runtime
    /// down. Dropping the [`Launched`] detaches the threads.
    pub fn launch<F, Fut, T>(self, f: F) -> io::Result<Launched<T>>
    where
        F: Fn(WorkerInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        let label = self.label;
        let mut tb = thread::Builder::new().name((self.thread_name)(0));
        if let Some(size) = self.stack_size {
            tb = tb.stack_size(size);
        }
        let (tx, rx) = mpsc::channel::<io::Result<Handle>>();
        let done = Arc::new(Done::default());
        let done2 = done.clone();
        let thread = tb.spawn(move || {
            // Set when this thread ends, after the runtime (and so every worker) is gone.
            let _done = DoneGuard(done2);
            let mut rt = match self.build() {
                Ok(rt) => {
                    let _ = tx.send(Ok(rt.handle().clone()));
                    rt
                }
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return Vec::new();
                }
            };
            rt.block_on(f)
        })?;
        match rx.recv() {
            Ok(Ok(handle)) => Ok(Launched {
                thread,
                handle,
                done,
            }),
            Ok(Err(e)) => {
                let _ = thread.join();
                Err(e)
            }
            Err(_) => {
                let _ = thread.join();
                Err(io::Error::other(format!(
                    "{}: {} 0 panicked while starting",
                    label.owner, label.unit
                )))
            }
        }
    }
}

fn pin(cpu: Option<usize>) -> io::Result<()> {
    #[cfg(feature = "utils")]
    if let Some(cpu) = cpu {
        crate::utils::bind_to_cpu_set(Some(cpu))
            .map_err(|e| io::Error::from_raw_os_error(e as i32))?;
    }
    #[cfg(not(feature = "utils"))]
    let _ = cpu;
    Ok(())
}

fn control_channel(remote: bool) -> io::Result<(EventSender<Msg>, EventReceiver<Msg>)> {
    let b = EventChannelBuilder::new();
    #[cfg(feature = "sync")]
    if remote {
        return b.max_capacity(REMOTE_CAPACITY).build();
    }
    let _ = remote;
    b.initial_capacity(64)
        .max_capacity(CONTROL_CAPACITY)
        .build()
}

#[allow(clippy::large_enum_variant)] // built once per worker
enum WorkerSource<D> {
    Ready(RuntimeBuilder<D>),
    Fn(Arc<BuilderFn<D>>),
}

fn make_runtime<D>(
    source: WorkerSource<D>,
    info: &WorkerInfo,
    park_hooks: &ParkHooks,
    #[cfg(feature = "sync")] pool: Option<DefaultThreadPool>,
    wq_fd: Option<RawFd>,
) -> io::Result<Runtime<D>>
where
    D: Buildable + Driver,
{
    let mut b = match source {
        WorkerSource::Ready(b) => b,
        WorkerSource::Fn(f) => f(info),
    };
    // Time cannot be paused on a multi-threaded runtime (as tokio's multi-thread flavor).
    b = b.with_park_hooks(park_hooks).disable_pausing();
    #[cfg(feature = "sync")]
    if let Some(pool) = pool {
        b = b.attach_thread_pool(pool);
    }
    if let Some(fd) = wq_fd {
        b = b.attach_wq(fd);
    }
    D::build(b)
}

struct WorkerSpec<D> {
    index: usize,
    workers: usize,
    source: WorkerSource<D>,
    park_hooks: ParkHooks,
    #[cfg(feature = "sync")]
    pool: Option<DefaultThreadPool>,
    wq_fd: Option<RawFd>,
    cpu: Option<usize>,
    listeners: Arc<[std::net::TcpListener]>,
    remote: bool,
    on_start: Option<Hook>,
    on_stop: Option<Hook>,
    exited: Arc<Exited>,
}

type Job<D> = Box<dyn FnOnce(&mut WorkerThread<D>) + Send>;

enum Cmd<D: Driver> {
    Go(Handle),
    Run(Job<D>),
    Exit,
}

struct Starting<D: Driver> {
    thread: JoinHandle<()>,
    ready: mpsc::Receiver<io::Result<(RingHandle, EventSender<Msg>)>>,
    cmd: mpsc::Sender<Cmd<D>>,
}

fn spawn_worker<D>(
    spec: WorkerSpec<D>,
    name: &NameFn,
    stack_size: Option<usize>,
) -> io::Result<Starting<D>>
where
    D: Buildable + Driver + AsRawFd + 'static,
{
    let (ready_tx, ready) = mpsc::channel();
    let (cmd, cmd_rx) = mpsc::channel::<Cmd<D>>();
    let mut builder = thread::Builder::new().name(name(spec.index));
    if let Some(size) = stack_size {
        builder = builder.stack_size(size);
    }
    let thread = builder.spawn(move || {
        // Counted on every way out, so `shutdown_timeout` can wait.
        let _exited = ExitGuard(spec.exited.clone());
        let info = WorkerInfo::starting(spec.index, spec.cpu, spec.workers);
        let built = (|| {
            pin(spec.cpu)?;
            let rt = make_runtime(
                spec.source,
                &info,
                &spec.park_hooks,
                #[cfg(feature = "sync")]
                spec.pool,
                spec.wq_fd,
            )?;
            let ring = RingHandle::new(rt.driver())?;
            let (tx, rx) = control_channel(spec.remote)?;
            Ok((rt, ring, tx, rx))
        })();
        let (rt, ctl) = match built {
            Ok((rt, ring, tx, rx)) => {
                let _ = ready_tx.send(Ok((ring, tx)));
                (rt, rx)
            }
            Err(e) => {
                let _ = ready_tx.send(Err(e));
                return;
            }
        };
        drop(ready_tx);
        let Ok(Cmd::Go(handle)) = cmd_rx.recv() else {
            return;
        };
        WORKER.with(|w| *w.borrow_mut() = Some((handle.clone(), spec.index)));
        let mut w = WorkerThread {
            rt,
            index: spec.index,
            cpu: spec.cpu,
            ctl,
            listeners: spec.listeners,
            handle,
            poisoned: false,
        };
        if let Some(f) = &spec.on_start {
            w.rt.enter(|| f());
        }
        // `Exit`, or the runtime is gone.
        while let Ok(Cmd::Run(job)) = cmd_rx.recv() {
            job(&mut w);
        }
        if !w.poisoned {
            if let Some(f) = &spec.on_stop {
                w.rt.enter(|| f());
            }
        }
        // The runtime (and the tasks still on it) goes before the handle.
        let (handle, index) = (w.handle.clone(), w.index);
        drop(w);
        handle.worker_gone(index);
        WORKER.with(|w| w.borrow_mut().take());
    })?;
    Ok(Starting { thread, ready, cmd })
}

// ===== a worker and one run on it =====

/// What a worker knows about itself, passed to the factory of
/// [`MultiThreadRuntime::block_on`].
#[derive(Clone)]
pub struct WorkerInfo {
    /// This worker's index, `0..workers`.
    pub index: usize,
    /// The CPU this worker's thread is pinned to, if any.
    pub cpu: Option<usize>,
    /// Number of workers.
    pub workers: usize,
    /// Every worker's ring, in worker order (`rings[index]` is this one's), for
    /// [`uring::msg_ring`](crate::uring::msg_ring). Empty while the runtimes are being built.
    pub rings: Arc<[RingHandle]>,
    listeners: Arc<[std::net::TcpListener]>,
}

impl fmt::Debug for WorkerInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerInfo")
            .field("index", &self.index)
            .field("cpu", &self.cpu)
            .field("workers", &self.workers)
            .field("rings", &self.rings.len())
            .field("listeners", &self.listeners.len())
            .finish()
    }
}

impl WorkerInfo {
    fn starting(index: usize, cpu: Option<usize>, workers: usize) -> Self {
        Self {
            index,
            cpu,
            workers,
            rings: Arc::from(Vec::new()),
            listeners: Arc::from(Vec::new()),
        }
    }

    /// This worker's socket of the `k`-th [`listen`](MultiThreadBuilder::listen) call, as a
    /// [`TcpListener`] on this ring (a new descriptor of the same socket on every call, so the
    /// socket stays in the port's group when it is dropped). Call it on the worker.
    pub fn listener(&self, k: usize) -> io::Result<TcpListener> {
        let l = self.listeners.get(k).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("no listener {k}: {} listen() calls", self.listeners.len()),
            )
        })?;
        TcpListener::from_std(l.try_clone()?)
    }

    /// Number of [`listen`](MultiThreadBuilder::listen) sockets.
    pub fn listeners(&self) -> usize {
        self.listeners.len()
    }
}

struct WorkerThread<D: Driver> {
    rt: Runtime<D>,
    index: usize,
    cpu: Option<usize>,
    ctl: EventReceiver<Msg>,
    listeners: Arc<[std::net::TcpListener]>,
    handle: Handle,
    /// A panic unwound its `block_on`: the runtime is not used again.
    poisoned: bool,
}

/// One `block_on` across the workers.
struct RunState {
    /// Workers whose future has not finished yet.
    remaining: AtomicUsize,
    /// Drop every worker's future (a panic with `stop_on_panic`).
    force: AtomicBool,
}

impl RunState {
    fn new(n: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(n),
            force: AtomicBool::new(false),
        }
    }

    fn finish(&self, shared: &Shared, panicked: bool) {
        if panicked {
            self.panicked(shared);
        }
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            shared.wake_all();
        }
    }

    fn panicked(&self, shared: &Shared) {
        if shared.stop_on_panic && !self.force.swap(true, Ordering::AcqRel) {
            shared.wake_all();
        }
    }
}

/// A worker's share of a run; reports it finished exactly once. `reported` is shared with
/// [`WorkerThread::run`]: with `sync`, `Runtime::block_on` runs its future as a task, which a
/// panic unwinding `block_on` leaves in the runtime (dropped only with it), so `run` reports
/// for it then.
struct Participant {
    run: Arc<RunState>,
    shared: Arc<Shared>,
    reported: Rc<Cell<bool>>,
}

impl Participant {
    fn report(&mut self, panicked: bool) {
        if !self.reported.replace(true) {
            self.run.finish(&self.shared, panicked);
        }
    }
}

impl Drop for Participant {
    fn drop(&mut self) {
        let panicking = thread::panicking();
        if !self.reported.get() {
            self.report(panicking);
        } else if panicking {
            self.run.panicked(&self.shared);
        }
    }
}

type Panic = crate::task::PanicPayload;

/// Worker 0's result and the others'.
type RunResults<T, R> = (Result<T, WorkerError>, Vec<Result<R, WorkerError>>);

impl<D: Driver> WorkerThread<D> {
    fn info(&self) -> WorkerInfo {
        WorkerInfo {
            index: self.index,
            cpu: self.cpu,
            workers: self.handle.workers(),
            rings: self.handle.shared.rings.clone(),
            listeners: self.listeners.clone(),
        }
    }

    fn run<Fut: Future>(
        &mut self,
        run: &Arc<RunState>,
        make: impl FnOnce(WorkerInfo) -> Fut,
    ) -> Result<Fut::Output, WorkerError> {
        let shared = self.handle.shared.clone();
        if self.poisoned {
            run.finish(&shared, false);
            return Err(WorkerError::Gone);
        }
        let info = self.info();
        let reported = Rc::new(Cell::new(false));
        let p = Participant {
            run: run.clone(),
            shared: shared.clone(),
            reported: reported.clone(),
        };
        let ctl = &mut self.ctl;
        let rt = &mut self.rt;
        let out = catch_unwind(AssertUnwindSafe(|| {
            rt.block_on(async move {
                let mut p = p;
                let (root, result) = match catch_unwind(AssertUnwindSafe(|| make(info))) {
                    Ok(fut) => (Some(Box::pin(CatchUnwind { inner: fut })), None),
                    Err(panic) => {
                        p.report(true);
                        (None, Some(Err(WorkerError::Panicked(panic))))
                    }
                };
                drive(ctl, &mut p, root, result).await
            })
        }));
        // The wakeups sent while finishing (`MSG_RING` from this ring) sit in its submission
        // queue: push them to the kernel before this thread stops driving the ring (with the
        // runtime current: the submit also reaps, and a reaped wakeup wakes a task of it).
        let rt = &self.rt;
        rt.enter(|| {
            let _ = rt.driver().submit();
        });
        out.unwrap_or_else(|panic| {
            self.poisoned = true;
            // The unwind may have left the participant inside the runtime, unreported. Report
            // with the runtime current: the wakeups include this worker's own, whose completion
            // the submit reaps and wakes a task of this runtime with.
            rt.enter(|| {
                if reported.replace(true) {
                    run.panicked(&shared);
                } else {
                    run.finish(&shared, true);
                }
                let _ = rt.driver().submit();
            });
            Err(WorkerError::Panicked(panic))
        })
    }
}

/// A worker's top-level future: handles its control channel, runs `root` until it returns, a
/// shutdown or a stop drops it, then keeps the ring going until every worker is done.
async fn drive<Fut: Future>(
    ctl: &mut EventReceiver<Msg>,
    p: &mut Participant,
    mut root: Option<Pin<Box<CatchUnwind<Fut>>>>,
    mut result: Option<Result<Fut::Output, WorkerError>>,
) -> Result<Fut::Output, WorkerError> {
    let shared = p.shared.clone();
    let mut stopping = false;
    let mut forced = false;
    let mut grace: Option<RawOp<Box<types::Timespec>>> = None;
    let mut control = std::pin::pin!(control_loop(ctl));
    poll_fn(|cx| {
        // Never finishes; handles the control channel (it wakes this future).
        let _ = control.as_mut().poll(cx);

        if !stopping && shared.shutdown.load(Ordering::Acquire) {
            stopping = true;
            wake_stop_waiters();
            if shared.grace.is_zero() {
                forced = true;
            } else {
                match arm_grace(shared.grace) {
                    Ok(op) => grace = Some(op),
                    Err(_) => forced = true,
                }
            }
        }
        if let Some(op) = &mut grace {
            if Pin::new(op).poll(cx).is_ready() {
                grace = None;
                forced = true;
            }
        }
        if p.run.force.load(Ordering::Acquire) {
            forced = true;
        }

        if result.is_none() {
            if forced {
                root = None;
                result = Some(Err(WorkerError::Stopped));
                p.report(false);
            } else if let Some(r) = &mut root {
                if let Poll::Ready(out) = r.as_mut().poll(cx) {
                    root = None;
                    let panicked = out.is_err();
                    result = Some(out.map_err(WorkerError::Panicked));
                    p.report(panicked);
                }
            }
        }
        if result.is_some() && p.run.remaining.load(Ordering::Acquire) == 0 {
            grace = None;
            return Poll::Ready(result.take().expect("checked"));
        }
        Poll::Pending
    })
    .await
}

/// Handles a worker's control channel: wakeups (the caller looks at the shared state after
/// each poll) and remote-spawn closures, yielding after [`INBOX_BATCH`] messages.
async fn control_loop(ctl: &mut EventReceiver<Msg>) {
    let mut handled = 0;
    loop {
        match ctl.recv().await {
            Some(Msg::Wake) => {}
            #[cfg(feature = "sync")]
            Some(Msg::Run(job)) => job(),
            #[cfg(feature = "sync")]
            Some(Msg::Task(task)) => task.adopt_remote(),
            // Not while the receiver keeps its own sender.
            None => std::future::pending::<()>().await,
        }
        handled += 1;
        if handled == INBOX_BATCH {
            handled = 0;
            crate::task::yield_now().await;
        }
    }
}

/// A kernel timeout (no timer driver needed) that completes after `d`.
fn arm_grace(d: Duration) -> io::Result<RawOp<Box<types::Timespec>>> {
    let ts = Box::new(
        types::Timespec::new()
            .sec(d.as_secs())
            .nsec(d.subsec_nanos()),
    );
    let entry = opcode::Timeout::new(&*ts as *const types::Timespec).build();
    // Safety: the timespec is heap memory owned by the op's data until the CQE.
    unsafe { crate::uring::submit(entry, ts) }
}

pin_project_lite::pin_project! {
    /// Catches a panic of the inner future.
    pub(crate) struct CatchUnwind<F> {
        #[pin]
        pub(crate) inner: F,
    }
}

impl<F: Future> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Panic>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = self.project().inner;
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Ready(v)) => Poll::Ready(Ok(v)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}

// ===== steering =====

/// Whether connections are steered to the ring on their packets' CPU (`SO_INCOMING_CPU`), from
/// [`Handle::steering`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Steering {
    /// `SO_INCOMING_CPU` is set on the `listen` sockets.
    On,
    /// The kernel hashes connections over the rings; the reason.
    Off(String),
}

impl Steering {
    /// Whether this is [`On`](Self::On).
    pub fn is_on(&self) -> bool {
        matches!(self, Self::On)
    }
}

impl fmt::Display for Steering {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::On => f.write_str("on (SO_INCOMING_CPU)"),
            Self::Off(why) => write!(f, "off: {why}"),
        }
    }
}

// ===== errors =====

/// Why a worker returned no result from [`MultiThreadRuntime::block_on`].
#[non_exhaustive]
pub enum WorkerError {
    /// The worker's future (or the factory, or a task that unwound the worker's `block_on`)
    /// panicked; the payload. A worker whose `block_on` unwound is not used again
    /// ([`Gone`](Self::Gone) from then on).
    Panicked(Panic),
    /// The future was dropped: [`Handle::shutdown`] (after the grace period), or another
    /// worker panicked ([`MultiThreadBuilder::stop_on_panic`]).
    Stopped,
    /// The worker panicked in an earlier `block_on` and runs no more.
    Gone,
}

impl WorkerError {
    /// Whether this is [`Panicked`](Self::Panicked).
    pub fn is_panic(&self) -> bool {
        matches!(self, Self::Panicked(_))
    }

    /// Whether this is [`Stopped`](Self::Stopped).
    pub fn is_stopped(&self) -> bool {
        matches!(self, Self::Stopped)
    }

    /// The panic payload, or `self` back.
    pub fn try_into_panic(self) -> Result<Panic, Self> {
        match self {
            Self::Panicked(p) => Ok(p),
            e => Err(e),
        }
    }
}

/// The message of a `panic!` payload (`&str` or `String`), if it is one. `p` is the box itself:
/// the downcasts look at the boxed value (never at the `Box`, which is `Any` too).
fn panic_message(p: &Panic) -> Option<&str> {
    let value = &**p;
    value
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| value.downcast_ref::<String>().map(String::as_str))
}

impl fmt::Debug for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(p) => match panic_message(p) {
                Some(m) => f.debug_tuple("Panicked").field(&m).finish(),
                None => f.write_str("Panicked(..)"),
            },
            Self::Stopped => f.write_str("Stopped"),
            Self::Gone => f.write_str("Gone"),
        }
    }
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Panicked(p) => match panic_message(p) {
                Some(m) => write!(f, "worker panicked: {m}"),
                None => f.write_str("worker panicked"),
            },
            Self::Stopped => f.write_str("worker stopped by a shutdown"),
            Self::Gone => f.write_str("worker gone after an earlier panic"),
        }
    }
}

impl std::error::Error for WorkerError {}

// ===== runtime =====

/// A running multi-threaded runtime, from [`MultiThreadBuilder::build`]. See
/// [`crate::multi_thread`]. Dropping it stops every worker and waits for their threads.
pub struct MultiThreadRuntime<D: Driver> {
    worker0: WorkerThread<D>,
    handle: Handle,
    cmds: Vec<mpsc::Sender<Cmd<D>>>,
    threads: Vec<JoinHandle<()>>,
    exited: Arc<Exited>,
    on_thread_stop: Option<Hook>,
    stopped: bool,
}

impl<D: Driver> fmt::Debug for MultiThreadRuntime<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiThreadRuntime")
            .field("workers", &self.handle.workers())
            .finish_non_exhaustive()
    }
}

impl<D: Driver + 'static> MultiThreadRuntime<D> {
    /// Run `f(info)` on every worker (worker 0 on this thread) and drive every ring until all
    /// of the futures returned. Results in worker order.
    pub fn block_on<F, Fut, T>(&mut self, f: F) -> Vec<Result<T, WorkerError>>
    where
        F: Fn(WorkerInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        let (first, rest) = self.run_all(Arc::new(f), |t| t);
        let mut all = Vec::with_capacity(rest.len() + 1);
        all.push(first);
        all.extend(rest);
        all
    }

    /// Run `f` on every worker; worker 0's output as is, the others' through `keep` (which
    /// runs on their own thread).
    fn run_all<F, Fut, R>(
        &mut self,
        f: Arc<F>,
        keep: fn(Fut::Output) -> R,
    ) -> RunResults<Fut::Output, R>
    where
        F: Fn(WorkerInfo) -> Fut + Send + Sync + 'static,
        Fut: Future + 'static,
        R: Send + 'static,
    {
        let n = self.handle.workers();
        let run = Arc::new(RunState::new(n));
        let (tx, rx) = mpsc::channel::<(usize, Result<R, WorkerError>)>();
        let mut rest: Vec<Option<Result<R, WorkerError>>> = (1..n).map(|_| None).collect();
        for (k, cmd) in self.cmds.iter().enumerate() {
            let (f, tx, run2) = (f.clone(), tx.clone(), run.clone());
            let job: Job<D> = Box::new(move |w| {
                let r = w.run(&run2, |info| f(info)).map(keep);
                let _ = tx.send((k + 1, r));
            });
            if cmd.send(Cmd::Run(job)).is_err() {
                run.finish(&self.handle.shared, false);
                rest[k] = Some(Err(WorkerError::Gone));
            }
        }
        drop(tx);
        let first = {
            let _scope = WorkerScope::enter(self.handle.clone(), 0);
            self.worker0.run(&run, |info| f(info))
        };
        while let Ok((i, r)) = rx.recv() {
            rest[i - 1] = Some(r);
        }
        let rest = rest
            .into_iter()
            .map(|r| r.unwrap_or(Err(WorkerError::Gone)))
            .collect();
        (first, rest)
    }
}

impl<D: Driver> MultiThreadRuntime<D> {
    /// A handle to the workers, usable from any thread.
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// Worker 0's runtime (its driver, its stats).
    pub fn worker0(&self) -> &Runtime<D> {
        &self.worker0.rt
    }

    /// Shut down like `drop`, but wait at most `timeout` for the background workers (a task
    /// that blocks its ring thread delays its worker's exit). Returns whether all of them
    /// exited in time; threads still running are detached. With the `sync` feature, the shared
    /// blocking pool is shut down within the time left.
    pub fn shutdown_timeout(mut self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        self.stop_workers();
        let all = self.exited.wait(self.threads.len(), deadline);
        let threads = std::mem::take(&mut self.threads);
        if all {
            for t in threads {
                let _ = t.join();
            }
        }
        #[cfg(feature = "sync")]
        let pool = self.handle.blocking_pool();
        drop(self);
        #[cfg(feature = "sync")]
        if let Some(pool) = pool {
            return all
                && pool.shutdown_timeout(deadline.saturating_duration_since(Instant::now()));
        }
        all
    }

    fn with_worker0<R>(&self, f: impl FnOnce() -> R) -> R {
        let _worker = WorkerScope::enter(self.handle.clone(), 0);
        self.worker0.rt.enter(f)
    }

    /// Tell the background workers to exit and run worker 0's stop hook (once).
    fn stop_workers(&mut self) {
        if std::mem::replace(&mut self.stopped, true) {
            return;
        }
        for cmd in &self.cmds {
            let _ = cmd.send(Cmd::Exit);
        }
        if let Some(f) = self.on_thread_stop.take() {
            // Not while unwinding (a second panic aborts), nor on a poisoned runtime.
            if !thread::panicking() && !self.worker0.poisoned {
                self.with_worker0(|| f());
            }
        }
    }
}

impl<D: Driver> Drop for MultiThreadRuntime<D> {
    fn drop(&mut self) {
        self.stop_workers();
        for t in std::mem::take(&mut self.threads) {
            let _ = t.join();
        }
        // Worker 0 runs no more: its tasks still waiting on a wakeup are never polled or
        // dropped by the runtime.
        self.handle.worker_gone(0);
        // Then worker 0's runtime with its tasks (a field, dropped after this), last, so it
        // outlives the rings attached to its io-wq.
    }
}

/// A runtime started with [`MultiThreadBuilder::launch`].
pub struct Launched<T> {
    thread: JoinHandle<Vec<Result<T, WorkerError>>>,
    handle: Handle,
    #[cfg_attr(not(feature = "sync"), allow(dead_code))]
    done: Arc<Done>,
}

/// Set when a [`Launched`] runtime's thread ends.
#[derive(Default)]
struct Done {
    done: Mutex<bool>,
    cond: Condvar,
}

struct DoneGuard(Arc<Done>);

impl Drop for DoneGuard {
    fn drop(&mut self) {
        *self.0.done.lock().unwrap_or_else(|e| e.into_inner()) = true;
        self.0.cond.notify_all();
    }
}

impl<T> fmt::Debug for Launched<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Launched")
            .field("workers", &self.handle.workers())
            .finish_non_exhaustive()
    }
}

impl<T> Launched<T> {
    /// A handle to the workers.
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// Whether every worker returned and the runtime is gone.
    pub fn is_finished(&self) -> bool {
        self.thread.is_finished()
    }

    /// Wait at most until `deadline` for the runtime's thread to end; whether it did.
    #[cfg(feature = "sync")]
    pub(crate) fn wait_until(&self, deadline: Instant) -> bool {
        let mut d = self.done.done.lock().unwrap_or_else(|e| e.into_inner());
        while !*d {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            d = self
                .done
                .cond
                .wait_timeout(d, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        true
    }

    /// Wait until every worker returned and the runtime is dropped; results in worker order.
    pub fn join(self) -> Vec<Result<T, WorkerError>> {
        let n = self.handle.workers();
        drop(self.handle);
        match self.thread.join() {
            Ok(v) => v,
            Err(panic) => {
                let mut v = vec![Err(WorkerError::Panicked(panic))];
                v.extend((1..n).map(|_| Err(WorkerError::Gone)));
                v
            }
        }
    }
}

/// `#[monoio::main(worker_threads = n)]`: run `f()` on `threads` workers, return worker 0's
/// output, and re-raise the first panic (worker 0's first).
#[doc(hidden)]
pub fn __run_main<D, F, Fut>(builder: RuntimeBuilder<D>, threads: usize, f: F) -> Fut::Output
where
    D: Buildable + Driver + AsRawFd + 'static,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future + 'static,
{
    #[allow(clippy::expect_used)]
    let mut rt = builder
        .multi_thread()
        .worker_threads(threads)
        .build()
        .expect("Failed building the Runtime");
    let (first, rest) = rt.run_all(Arc::new(move |_: WorkerInfo| f()), drop);
    drop(rt);
    let first = match first {
        Ok(v) => Some(v),
        Err(WorkerError::Panicked(p)) => resume_unwind(p),
        Err(_) => None,
    };
    for r in rest {
        if let Err(WorkerError::Panicked(p)) = r {
            resume_unwind(p);
        }
    }
    first.expect("monoio main: worker 0 stopped without a result")
}

// ===== handle =====

/// A handle to the workers of a [`MultiThreadRuntime`], usable from any thread. Cheap to
/// clone, `Send + Sync`.
#[derive(Clone)]
pub struct Handle {
    shared: Arc<Shared>,
}

struct Shared {
    workers: Box<[Worker]>,
    rings: Arc<[RingHandle]>,
    shutdown: AtomicBool,
    stop_on_panic: bool,
    grace: Duration,
    steering: Steering,
    #[cfg(feature = "sync")]
    remote: bool,
    /// Round-robin cursor of [`Handle::spawn`].
    #[cfg(feature = "sync")]
    next: AtomicUsize,
    /// A `DefaultThreadPool` is one producer's handle (`!Sync`): cloned out under the lock.
    #[cfg(feature = "sync")]
    pool: Option<Mutex<DefaultThreadPool>>,
}

struct Worker {
    ctl: EventSender<Msg>,
    /// Join slots of remote tasks spawned on this worker, canceled when it shuts down.
    #[cfg(feature = "sync")]
    remote: remote::Pending,
}

impl Worker {
    fn new(ctl: EventSender<Msg>) -> Self {
        Self {
            ctl,
            #[cfg(feature = "sync")]
            remote: Default::default(),
        }
    }
}

impl Shared {
    /// Make every worker look at the shared state again. A full channel already has a wakeup
    /// queued; a gone worker needs none.
    fn wake_all(&self) {
        for w in self.workers.iter() {
            let _ = w.ctl.send(Msg::Wake);
        }
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("workers", &self.workers())
            .field("stopping", &self.is_stopping())
            .finish()
    }
}

thread_local! {
    /// The handle and index of the worker running on this thread.
    static WORKER: RefCell<Option<(Handle, usize)>> = const { RefCell::new(None) };
    /// Tasks of this worker waiting in [`stopping()`].
    static STOP_WAITERS: RefCell<Vec<Waker>> = const { RefCell::new(Vec::new()) };
}

/// The index of the worker running on this thread (`0..workers`), or `None` outside a
/// multi-threaded runtime (and on worker 0 outside its `block_on`).
pub fn worker_index() -> Option<usize> {
    WORKER.with(|w| w.borrow().as_ref().map(|(_, i)| *i))
}

/// Sets this thread's worker for a scope (worker 0's `block_on` and hooks).
struct WorkerScope(Option<(Handle, usize)>);

impl WorkerScope {
    fn enter(handle: Handle, index: usize) -> Self {
        Self(WORKER.with(|w| w.borrow_mut().replace((handle, index))))
    }
}

impl Drop for WorkerScope {
    fn drop(&mut self) {
        let prev = self.0.take();
        WORKER.with(|w| *w.borrow_mut() = prev);
    }
}

fn wake_stop_waiters() {
    let waiters = STOP_WAITERS.with(|w| std::mem::take(&mut *w.borrow_mut()));
    for w in waiters {
        w.wake();
    }
}

impl Handle {
    /// Worker `index` runs no more: resolve its remote tasks' handles with `Canceled`.
    fn worker_gone(&self, index: usize) {
        #[cfg(feature = "sync")]
        self.shared.workers[index].remote.cancel_all();
        #[cfg(not(feature = "sync"))]
        let _ = index;
    }

    /// The handle of the runtime whose worker runs on this thread.
    ///
    /// # Panics
    /// Outside a worker of a [`MultiThreadRuntime`]; see [`try_current`](Self::try_current).
    pub fn current() -> Handle {
        Self::try_current().expect("not on a worker of a monoio multi-threaded runtime")
    }

    /// The handle of the runtime whose worker runs on this thread, if any.
    pub fn try_current() -> Option<Handle> {
        WORKER.with(|w| w.borrow().as_ref().map(|(h, _)| h.clone()))
    }

    /// Number of workers.
    pub fn workers(&self) -> usize {
        self.shared.workers.len()
    }

    /// The ring of worker `i`, for [`uring::msg_ring`](crate::uring::msg_ring).
    ///
    /// # Panics
    /// If `i >= workers()`.
    pub fn ring(&self, i: usize) -> &RingHandle {
        &self.shared.rings[i]
    }

    /// Every worker's ring, in worker order.
    pub fn rings(&self) -> Arc<[RingHandle]> {
        self.shared.rings.clone()
    }

    /// Stop the runtime, from any thread (a signal handler thread, a task on a worker). On
    /// every worker [`stopping()`] resolves, and once the
    /// [grace period](MultiThreadBuilder::shutdown_grace) is over the future of the running
    /// [`block_on`](MultiThreadRuntime::block_on) is dropped ([`WorkerError::Stopped`]).
    /// Final: later `block_on` calls stop at once too.
    pub fn shutdown(&self) {
        if !self.shared.shutdown.swap(true, Ordering::AcqRel) {
            self.shared.wake_all();
        }
    }

    /// Whether `build` set `SO_INCOMING_CPU` on the [`listen`](MultiThreadBuilder::listen)
    /// sockets, and if not, why (see [`MultiThreadBuilder::steer_by_cpu`]). For sockets bound
    /// in the factory, use it to decide on `ListenerOpts::incoming_cpu(info.cpu)`.
    pub fn steering(&self) -> &Steering {
        &self.shared.steering
    }

    /// Whether [`shutdown`](Self::shutdown) was called.
    pub fn is_stopping(&self) -> bool {
        self.shared.shutdown.load(Ordering::Acquire)
    }

    /// A handle to the blocking pool every worker shares (for its stats, its shutdown, or to
    /// attach it to another runtime); `None` when the workers keep their own blocking setting
    /// (`ThreadPerCore`).
    #[cfg(feature = "sync")]
    pub fn blocking_pool(&self) -> Option<DefaultThreadPool> {
        self.shared
            .pool
            .as_ref()
            .map(|p| p.lock().unwrap_or_else(|e| e.into_inner()).clone())
    }
}

/// Resolves once [`Handle::shutdown`] was called: stop accepting, finish the connections, and
/// return from the worker's future within the [grace
/// period](MultiThreadBuilder::shutdown_grace).
///
/// # Panics
/// Outside a worker of a [`MultiThreadRuntime`].
pub fn stopping() -> Stopping {
    Stopping {
        handle: Handle::current(),
    }
}

/// The future of [`stopping()`].
#[derive(Debug)]
#[must_use = "futures do nothing unless polled"]
pub struct Stopping {
    handle: Handle,
}

impl Future for Stopping {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.handle.is_stopping() {
            return Poll::Ready(());
        }
        // The worker's control loop wakes these when it sees the shutdown (same thread, so no
        // wakeup is lost between the check above and this push).
        STOP_WAITERS.with(|w| {
            let mut w = w.borrow_mut();
            if !w.iter().any(|x| x.will_wake(cx.waker())) {
                w.push(cx.waker().clone());
            }
        });
        Poll::Pending
    }
}

// ===== exit tracking =====

/// Counts background workers whose thread finished.
#[derive(Default)]
struct Exited {
    count: Mutex<usize>,
    cond: Condvar,
}

impl Exited {
    /// Wait until `n` workers exited or `deadline` passed; whether they all did.
    fn wait(&self, n: usize, deadline: Instant) -> bool {
        let mut c = self.count.lock().unwrap_or_else(|e| e.into_inner());
        while *c < n {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            c = self
                .cond
                .wait_timeout(c, left)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        }
        true
    }
}

struct ExitGuard(Arc<Exited>);

impl Drop for ExitGuard {
    fn drop(&mut self) {
        *self.0.count.lock().unwrap_or_else(|e| e.into_inner()) += 1;
        self.0.cond.notify_all();
    }
}
