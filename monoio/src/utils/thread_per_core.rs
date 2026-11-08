//! Thread-per-core helper: N pinned runtimes, one per CPU, started and joined together.
//!
//! See [`ThreadPerCore`]. Built on [`multi_thread`](crate::multi_thread).

use std::{fmt, future::Future, io, os::fd::AsRawFd, sync::Arc, thread};

use crate::{
    driver::{raw::RingHandle, Driver, IoUringDriver},
    multi_thread::{Handle, Label, Launched, MultiThreadBuilder, WorkerError, WorkerInfo},
    time::TimeDriver,
    Buildable, RuntimeBuilder,
};

const LABEL: Label = Label {
    owner: "ThreadPerCore",
    unit: "core",
};

/// What a core knows about itself and its peers, passed to the closures of [`ThreadPerCore`].
#[derive(Clone)]
pub struct CoreInfo {
    /// Position of this core in the CPU list given to [`ThreadPerCore::new`] (0-based).
    pub index: usize,
    /// The CPU this core's thread is pinned to.
    pub cpu: usize,
    /// Number of cores (runtimes) started by this [`ThreadPerCore`].
    pub cores: usize,
    /// The ring of every core, in core order (`rings[index]` is this core's own ring), for
    /// [`uring::msg_ring`](crate::uring::msg_ring). Filled once *all* runtimes are built, so a
    /// core may message any peer from its first poll on. Empty in the
    /// [`builder`](ThreadPerCore::builder) closure, which runs before that.
    pub rings: Arc<[RingHandle]>,
}

impl CoreInfo {
    fn new(w: &WorkerInfo, cpus: &[usize]) -> Self {
        Self {
            index: w.index,
            cpu: w.cpu.unwrap_or(cpus[w.index]),
            cores: w.workers,
            rings: w.rings.clone(),
        }
    }
}

impl fmt::Debug for CoreInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CoreInfo")
            .field("index", &self.index)
            .field("cpu", &self.cpu)
            .field("cores", &self.cores)
            .field("rings", &self.rings.len())
            .finish()
    }
}

type BuilderFn<D> = dyn Fn(&CoreInfo) -> RuntimeBuilder<D> + Send + Sync;

/// Starts one pinned runtime per CPU and runs the same closure on each.
///
/// ```no_run
/// use monoio::{net::{ListenerOpts, TcpListener}, utils::ThreadPerCore};
///
/// let handle = ThreadPerCore::new([0, 1, 2, 3])
///     .run(|core| async move {
///         // Every core binds its own listener on the same port; the kernel spreads
///         // connections over the SO_REUSEPORT group by a hash of the 4-tuple.
///         let opts = ListenerOpts::new().reuse_port(true);
///         let listener = TcpListener::bind_with_config("0.0.0.0:8080", &opts).unwrap();
///         loop {
///             let (_conn, _) = listener.accept().await.unwrap();
///             // serve on this core (monoio::spawn)
///         }
///         #[allow(unreachable_code)]
///         core.index
///     })
///     .unwrap();
/// let _results = handle.join();
/// ```
///
/// A thin layer over [`multi_thread`](crate::multi_thread) (one worker per CPU, every worker
/// on its own thread, pinned, runtime built by the [`builder`](Self::builder) closure).
///
/// - **Driver.** By default each core runs `RuntimeBuilder::new().enable_timer()` (driver
///   `TimeDriver<IoUringDriver>`). [`builder`](Self::builder) replaces it with any
///   `RuntimeBuilder<D>`, with or without the timer (`D` is then `IoUringDriver`).
/// - **Startup.** Each thread pins itself ([`bind_to_cpu_set`](crate::utils::bind_to_cpu_set)),
///   calls the builder closure and builds its runtime. [`run`](Self::run) waits until every
///   core has done so. If any core fails (pinning, build, a panic in the builder closure,
///   thread spawn), no closure runs, the started cores are stopped and `run` returns the first
///   error (naming the core and CPU). Otherwise every core gets the full [`CoreInfo::rings`]
///   and runs `f(info)`.
/// - **End.** A core whose future returned keeps driving its ring (its spawned tasks keep
///   running, it still receives `msg_ring`s) until every core's future returned; then all
///   threads end and the tasks still spawned are dropped with their runtimes.
///   [`TpcHandle::join`] waits for that. [`TpcHandle::handle`] gives the runtime's
///   [`Handle`]: [`Handle::shutdown`] from any thread drops every core's future
///   ([`multi_thread::stopping()`](crate::multi_thread::stopping) resolves on the cores first).
/// - **Panics.** A panic in one core's future stops the others (their futures are dropped);
///   `join` returns the payload for the core that panicked and an `Err` with a message
///   payload for the stopped ones.
/// - **SO_REUSEPORT.** Bind a listener per core with
///   `TcpListener::bind_with_config(addr, &ListenerOpts::new().reuse_port(true))`. The kernel
///   picks the socket by a hash of the connection's addresses, so the split is only even on
///   average. To steer by CPU, add
///   [`incoming_cpu(Some(core.cpu))`](crate::net::ListenerOpts::incoming_cpu)
///   (`SO_INCOMING_CPU`): the kernel then prefers the core on the CPU that processed the
///   connection's packets (needs a NIC whose receive queues spread flows over these CPUs).
pub struct ThreadPerCore<D = TimeDriver<IoUringDriver>> {
    cpus: Vec<usize>,
    builder: Arc<BuilderFn<D>>,
    attach_wq: bool,
    thread_name: String,
}

impl<D> fmt::Debug for ThreadPerCore<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThreadPerCore")
            .field("cpus", &self.cpus)
            .field("attach_wq", &self.attach_wq)
            .field("thread_name", &self.thread_name)
            .finish_non_exhaustive()
    }
}

impl ThreadPerCore {
    /// One runtime per CPU in `cpus`, in that order (core `i` is pinned to the `i`-th CPU).
    /// Each core uses `RuntimeBuilder::new().enable_timer()` unless [`builder`](Self::builder)
    /// says otherwise.
    pub fn new(cpus: impl IntoIterator<Item = usize>) -> Self {
        Self {
            cpus: cpus.into_iter().collect(),
            builder: Arc::new(|_: &CoreInfo| RuntimeBuilder::new().enable_timer()),
            attach_wq: false,
            thread_name: "monoio-core".to_string(),
        }
    }
}

impl<D> ThreadPerCore<D> {
    /// The runtime builder of each core, called on that core's thread after pinning (so
    /// [`CoreInfo::rings`] is still empty). Return `RuntimeBuilder::<IoUringDriver>::new()`
    /// for a runtime without the timer, or add `.enable_timer()`. With the `sync` feature the
    /// blocking settings stay as this closure sets them (no pool is attached otherwise).
    ///
    /// Don't set `attach_wq` yourself; use [`attach_wq`](Self::attach_wq), which is applied
    /// after this closure (so it survives `uring_builder`).
    #[must_use]
    pub fn builder<D2, B>(self, f: B) -> ThreadPerCore<D2>
    where
        B: Fn(&CoreInfo) -> RuntimeBuilder<D2> + Send + Sync + 'static,
    {
        ThreadPerCore {
            cpus: self.cpus,
            builder: Arc::new(f),
            attach_wq: self.attach_wq,
            thread_name: self.thread_name,
        }
    }

    /// Share one io-wq (`IORING_SETUP_ATTACH_WQ`) between all cores. Core 0 is built first and
    /// is the primary; the others attach to its ring. Core 0's runtime is dropped after the
    /// threads of all other cores have ended.
    ///
    /// Default off: each ring has its own io-wq.
    #[must_use]
    pub fn attach_wq(mut self, attach: bool) -> Self {
        self.attach_wq = attach;
        self
    }

    /// Thread name prefix; core `i` is named `{prefix}-{i}`. Default `monoio-core`.
    #[must_use]
    pub fn thread_name(mut self, prefix: impl Into<String>) -> Self {
        self.thread_name = prefix.into();
        self
    }

    /// Start every core and run `f(info)` on each.
    ///
    /// Returns once all runtimes are built (see the type docs for the error behaviour), with a
    /// handle to join the cores. `cpus` must not be empty (`InvalidInput`).
    pub fn run<F, Fut, T>(self, f: F) -> io::Result<TpcHandle<T>>
    where
        D: Buildable + Driver + AsRawFd + 'static,
        F: Fn(CoreInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        if self.cpus.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "ThreadPerCore: empty CPU list",
            ));
        }
        let cpus: Arc<[usize]> = self.cpus.into();
        let builder = self.builder;
        let build_cpus = cpus.clone();
        let launched = MultiThreadBuilder::per_worker(
            move |w: &WorkerInfo| builder(&CoreInfo::new(w, &build_cpus)),
            LABEL,
        )
        .worker_threads(cpus.len())
        .pin_threads(cpus.iter().copied())
        .thread_name(self.thread_name)
        .share_io_wq(self.attach_wq)
        .launch(move |w: WorkerInfo| f(CoreInfo::new(&w, &cpus)))?;
        Ok(TpcHandle { launched })
    }
}

/// The running cores of a [`ThreadPerCore`].
pub struct TpcHandle<T> {
    launched: Launched<T>,
}

impl<T> fmt::Debug for TpcHandle<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TpcHandle")
            .field("cores", &self.len())
            .finish_non_exhaustive()
    }
}

impl<T> TpcHandle<T> {
    /// Number of cores.
    pub fn len(&self) -> usize {
        self.launched.handle().workers()
    }

    /// Always false: `run` never starts zero cores.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The runtime's handle, usable from any thread: [`Handle::shutdown`] stops every core
    /// (each core's [`stopping()`](crate::multi_thread::stopping) resolves, then its future is
    /// dropped), [`Handle::rings`] for `msg_ring` from outside.
    pub fn handle(&self) -> &Handle {
        self.launched.handle()
    }

    /// Wait until every core's future returned (or was stopped) and the threads ended; each
    /// result in core order. `Err` holds the panic payload of a core whose future (or runtime)
    /// panicked, or a `&'static str` payload for a core whose future was dropped because
    /// another core panicked or [`Handle::shutdown`] was called.
    pub fn join(self) -> Vec<thread::Result<T>> {
        let handle = self.launched.handle().clone();
        let results = self.launched.join();
        let shutdown = handle.is_stopping();
        results
            .into_iter()
            .map(|r| {
                r.map_err(|e| match e {
                    WorkerError::Panicked(p) => p,
                    WorkerError::Stopped if shutdown => {
                        Box::new("ThreadPerCore: core stopped by a shutdown") as _
                    }
                    WorkerError::Stopped => {
                        Box::new("ThreadPerCore: core stopped after another core panicked") as _
                    }
                    WorkerError::Gone => Box::new("ThreadPerCore: core gone") as _,
                })
            })
            .collect()
    }
}
