//! Blocking tasks related.
//!
//! [`spawn_blocking`] runs a closure on a thread pool attached to the runtime
//! ([`RuntimeBuilder::attach_thread_pool`](crate::RuntimeBuilder::attach_thread_pool)) and returns
//! a [`JoinHandle`] to await its result. [`DefaultThreadPool`] is the pool this crate provides:
//! one pool can be shared by many runtimes (attach a clone to each), it grows on demand up to
//! `max_threads` and shrinks after `keep_alive`, and every runtime pushes to its own lock-free
//! queue. Any type implementing [`ThreadPool`] can be attached instead.

use std::{any::Any, fmt, future::Future, io, task::Poll, time::Duration};

use crate::{
    task::{new_task, JoinHandle},
    utils::thread_id::DEFAULT_THREAD_ID,
};

mod idle;
#[cfg(all(test, loom))]
mod loom_tests;
mod mpmc;
mod pool;
mod queue;
mod sync;

use self::{
    mpmc::MpmcQueue,
    pool::{Config, Job, PoolHandle, Shared},
    queue::{RingQueue, MAX_RING, MIN_RING},
};

/// Users may implement a ThreadPool and attach it to runtime.
/// We also provide an implementation, [`DefaultThreadPool`].
pub trait ThreadPool {
    /// Monoio runtime will call `schedule_task` on `spawn_blocking`.
    /// ThreadPool impl must execute it now or later. Dropping the task instead cancels it: its
    /// [`JoinHandle`] resolves to [`JoinError::Canceled`].
    fn schedule_task(&self, task: BlockingTask);
}

/// Error on waiting blocking task.
#[non_exhaustive]
pub enum JoinError {
    /// Task is canceled (dropped by the thread pool without running, e.g. at shutdown).
    Canceled,
    /// The closure panicked; holds the panic payload.
    Panic(Box<dyn Any + Send + 'static>),
}

impl JoinError {
    /// Whether the task was canceled.
    pub fn is_canceled(&self) -> bool {
        matches!(self, Self::Canceled)
    }

    /// Whether the closure panicked.
    pub fn is_panic(&self) -> bool {
        matches!(self, Self::Panic(_))
    }

    /// The panic payload, or `Err(self)` if the task did not panic. Resume the panic with
    /// `std::panic::resume_unwind`.
    pub fn try_into_panic(self) -> Result<Box<dyn Any + Send + 'static>, JoinError> {
        match self {
            Self::Panic(payload) => Ok(payload),
            other => Err(other),
        }
    }

    fn panic_message(&self) -> Option<&str> {
        match self {
            Self::Panic(p) => p
                .downcast_ref::<&'static str>()
                .copied()
                .or_else(|| p.downcast_ref::<String>().map(String::as_str)),
            _ => None,
        }
    }
}

impl fmt::Debug for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Canceled => f.write_str("Canceled"),
            Self::Panic(_) => match self.panic_message() {
                Some(msg) => f.debug_tuple("Panic").field(&msg).finish(),
                None => f.write_str("Panic(..)"),
            },
        }
    }
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Canceled => f.write_str("blocking task was canceled"),
            Self::Panic(_) => match self.panic_message() {
                Some(msg) => write!(f, "blocking task panicked: {msg}"),
                None => f.write_str("blocking task panicked"),
            },
        }
    }
}

impl std::error::Error for JoinError {}

impl From<JoinError> for io::Error {
    fn from(e: JoinError) -> Self {
        io::Error::other(e.to_string())
    }
}

/// BlockingTask is contrusted by monoio, ThreadPool impl
/// will execute it with `.run()`.
pub struct BlockingTask {
    task: Option<crate::task::Task<NoopScheduler>>,
    blocking_vtable: &'static BlockingTaskVtable,
}

unsafe impl Send for BlockingTask {}

struct BlockingTaskVtable {
    drop: unsafe fn(&mut crate::task::Task<NoopScheduler>),
    /// From [`spawn_blocking_mandatory`]: run even when still queued at shutdown.
    mandatory: bool,
}

fn blocking_vtable<V>(mandatory: bool) -> &'static BlockingTaskVtable {
    if mandatory {
        &BlockingTaskVtable {
            drop: blocking_task_drop::<V>,
            mandatory: true,
        }
    } else {
        &BlockingTaskVtable {
            drop: blocking_task_drop::<V>,
            mandatory: false,
        }
    }
}

fn blocking_task_drop<V>(task: &mut crate::task::Task<NoopScheduler>) {
    let mut opt: Option<Result<V, JoinError>> = Some(Err(JoinError::Canceled));
    unsafe { task.finish((&mut opt) as *mut _ as *mut ()) };
}

impl Drop for BlockingTask {
    fn drop(&mut self) {
        if let Some(task) = self.task.as_mut() {
            unsafe { (self.blocking_vtable.drop)(task) };
        }
    }
}

impl BlockingTask {
    /// Run task.
    #[inline]
    pub fn run(mut self) {
        let task = self.task.take().unwrap();
        task.run();
    }

    /// Whether the task came from [`spawn_blocking_mandatory`]: a pool should run it rather than
    /// drop it when it is still queued at shutdown.
    #[inline]
    pub fn is_mandatory(&self) -> bool {
        self.blocking_vtable.mandatory
    }
}

impl fmt::Debug for BlockingTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingTask")
            .field("mandatory", &self.is_mandatory())
            .finish_non_exhaustive()
    }
}

impl Job for BlockingTask {
    #[inline]
    fn run(self) {
        BlockingTask::run(self);
    }

    #[inline]
    fn is_mandatory(&self) -> bool {
        BlockingTask::is_mandatory(self)
    }
}

/// BlockingStrategy can be set if there is no ThreadPool attached.
/// It controls how to handle `spawn_blocking` without thread pool.
#[derive(Clone, Copy, Debug)]
pub enum BlockingStrategy {
    /// Panic when `spawn_blocking`.
    Panic,
    /// Execute with current thread when `spawn_blocking`.
    ExecuteLocal,
}

/// `spawn_blocking` is used for executing a task(without async) with heavy computation or blocking
/// io.
///
/// To used it, users may initialize a thread pool and attach it on creating runtime.
/// Users can also set `BlockingStrategy` for a runtime when there is no thread pool.
/// A panic in `func` is caught and returned as [`JoinError::Panic`].
/// WARNING: DO NOT USE THIS FOR ASYNC TASK! Async tasks will not be executed but only built the
/// future!
pub fn spawn_blocking<F, R>(func: F) -> JoinHandle<Result<R, JoinError>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    spawn_blocking_inner(func, false)
}

/// [`spawn_blocking`] for work that must not be lost at shutdown (an `fsync`, a final write):
/// if the pool shuts down while the task is still queued, it runs instead of being canceled. A
/// task scheduled after the shutdown began is still canceled.
pub fn spawn_blocking_mandatory<F, R>(func: F) -> JoinHandle<Result<R, JoinError>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    spawn_blocking_inner(func, true)
}

fn spawn_blocking_inner<F, R>(func: F, mandatory: bool) -> JoinHandle<Result<R, JoinError>>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    let fut = BlockingFuture(Some(func));
    let (task, join) = new_task(DEFAULT_THREAD_ID, fut, NoopScheduler);
    crate::runtime::CURRENT.with(|inner| {
        let handle = &inner.blocking_handle;
        match handle {
            BlockingHandle::Attached(shared) => shared.schedule_task(BlockingTask {
                task: Some(task),
                blocking_vtable: blocking_vtable::<R>(mandatory),
            }),
            BlockingHandle::Empty(BlockingStrategy::ExecuteLocal) => task.run(),
            BlockingHandle::Empty(BlockingStrategy::Panic) => {
                // For users: if you see this panic, you have 2 choices:
                // 1. attach a shared thread pool to execute blocking tasks
                // 2. set runtime blocking strategy to `BlockingStrategy::ExecuteLocal`
                // Note: solution 2 will execute blocking task on current thread and may block other
                // tasks This may cause other tasks high latency.
                panic!("execute blocking task without thread pool attached")
            }
        }
    });

    join
}

// ===== DefaultThreadPool =====

/// The queue a [`DefaultThreadPool`] runs on, set with [`BlockingPoolBuilder::queue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum BlockingQueue {
    /// One bounded ring per runtime (adapted from tokio's run queue) with a locked overflow;
    /// workers take one task at a time. Strict FIFO per runtime; no allocation per task.
    #[default]
    Ring,
    /// `adaptif-gatotkaca-utils`' `GkTreiberMpmc`: one Treiber stack per runtime (one
    /// compare-and-swap per push), a worker reaps a whole stack at once and shares the rest of it;
    /// an idle worker takes over a chain whose worker has not moved for
    /// [`rescue_after`](BlockingPoolBuilder::rescue_after). FIFO within a chain. One allocation
    /// per task (an intrusive node).
    Mpmc,
}

enum PoolKind {
    Ring(PoolHandle<BlockingTask, RingQueue<BlockingTask>>),
    Mpmc(PoolHandle<BlockingTask, MpmcQueue<BlockingTask>>),
}

/// `$body` with `$h` bound to the handle, whichever the queue.
macro_rules! with_handle {
    ($kind:expr, $h:ident => $body:expr) => {
        match $kind {
            PoolKind::Ring($h) => $body,
            PoolKind::Mpmc($h) => $body,
        }
    };
}

/// The thread pool this crate provides for [`spawn_blocking`].
///
/// - **Shared by runtimes.** Attach a clone to each runtime
///   (`attach_thread_pool(Box::new(pool.clone()))`). Every clone pushes to its own queue: a ring
///   (lock-free; no read-modify-write per push) with an overflow list for bursts beyond its
///   capacity. Workers take one job at a time from any queue, so a worker blocked in a long call
///   holds no other job, and each runtime's jobs start in FIFO order.
/// - **Elastic.** It starts `core_threads` workers and adds one whenever a worker picks up a job
///   while no other worker is idle, up to `max_threads`, so a job always finds a worker to wake
///   (threads are started by pool threads, never by the runtime). A worker idle for `keep_alive`
///   exits while more than `core_threads` workers exist and another one is idle.
/// - **Wakes** follow tokio's protocol: a push costs the runtime one atomic read-modify-write and,
///   only when no worker is looking for work and one sleeps, one `futex` wake.
/// - **Shutdown** begins when the last clone is dropped (or with
///   [`shutdown_timeout`](Self::shutdown_timeout)): running tasks finish, queued
///   [`spawn_blocking_mandatory`] tasks run, the other queued tasks are canceled
///   ([`JoinError::Canceled`]), and so are tasks scheduled afterwards.
pub struct DefaultThreadPool {
    handle: PoolKind,
}

impl DefaultThreadPool {
    /// A fixed pool of `num_threads` threads (at least 1), started now. Use
    /// [`builder`](Self::builder) for a pool that grows and shrinks.
    ///
    /// # Panics
    /// If the threads cannot be started.
    pub fn new(num_threads: usize) -> Self {
        Self::builder()
            .core_threads(num_threads)
            .max_threads(num_threads)
            .build()
            .expect("monoio: failed to start the blocking pool threads")
    }

    /// Configure a pool.
    pub fn builder() -> BlockingPoolBuilder {
        BlockingPoolBuilder::default()
    }

    /// Counts of threads and queued tasks.
    pub fn stats(&self) -> BlockingPoolStats {
        let (state, queued) = with_handle!(&self.handle, h => h.shared().snapshot());
        BlockingPoolStats {
            threads: state.live(),
            idle_threads: state.sleeping(),
            searching_threads: state.searching(),
            queued,
        }
    }

    /// Shut the pool down (for every clone) and wait up to `timeout` for its threads to exit.
    /// Running tasks finish, queued mandatory tasks run, the others are canceled. Returns whether
    /// all threads exited in time; always `false` when called from a pool thread.
    pub fn shutdown_timeout(&self, timeout: Duration) -> bool {
        with_handle!(&self.handle, h => h.shared().shutdown(Some(timeout)))
    }
}

impl Clone for DefaultThreadPool {
    /// Another handle to the same pool, with its own queue.
    fn clone(&self) -> Self {
        Self {
            handle: match &self.handle {
                PoolKind::Ring(h) => PoolKind::Ring(h.clone()),
                PoolKind::Mpmc(h) => PoolKind::Mpmc(h.clone()),
            },
        }
    }
}

impl ThreadPool for DefaultThreadPool {
    #[inline]
    fn schedule_task(&self, task: BlockingTask) {
        with_handle!(&self.handle, h => h.schedule(task));
    }
}

impl fmt::Debug for DefaultThreadPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DefaultThreadPool")
            .field("stats", &self.stats())
            .finish()
    }
}

/// Counts of a [`DefaultThreadPool`], read without locks (each field is exact, together they are
/// a snapshot of a moving pool).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlockingPoolStats {
    /// Worker threads alive.
    pub threads: usize,
    /// Workers parked, waiting for a task.
    pub idle_threads: usize,
    /// Workers looking for a task.
    pub searching_threads: usize,
    /// Tasks queued, not yet started (for [`BlockingQueue::Mpmc`], a lower bound: runtimes with
    /// tasks queued plus shared chains).
    pub queued: usize,
}

/// Configuration of a [`DefaultThreadPool`].
#[derive(Clone)]
pub struct BlockingPoolBuilder {
    core_threads: usize,
    max_threads: usize,
    keep_alive: Option<Duration>,
    spin: Duration,
    queue_capacity: usize,
    max_runtimes: usize,
    queue: BlockingQueue,
    rescue_after: Duration,
    thread_name: String,
    stack_size: Option<usize>,
    on_thread_start: Option<crate::runtime::Hook>,
    on_thread_stop: Option<crate::runtime::Hook>,
}

impl fmt::Debug for BlockingPoolBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlockingPoolBuilder")
            .field("core_threads", &self.core_threads)
            .field("max_threads", &self.max_threads)
            .field("keep_alive", &self.keep_alive)
            .field("spin", &self.spin)
            .field("queue", &self.queue)
            .field("queue_capacity", &self.queue_capacity)
            .field("rescue_after", &self.rescue_after)
            .field("max_runtimes", &self.max_runtimes)
            .field("thread_name", &self.thread_name)
            .field("stack_size", &self.stack_size)
            .finish_non_exhaustive()
    }
}

impl Default for BlockingPoolBuilder {
    fn default() -> Self {
        Self {
            core_threads: 1,
            max_threads: 512,
            keep_alive: Some(Duration::from_secs(10)),
            spin: Duration::ZERO,
            queue_capacity: 256,
            max_runtimes: 64,
            queue: BlockingQueue::Ring,
            rescue_after: Duration::from_micros(50),
            thread_name: "monoio-blocking".into(),
            stack_size: None,
            on_thread_start: None,
            on_thread_stop: None,
        }
    }
}

impl BlockingPoolBuilder {
    /// Threads started at once and kept when idle (default 1; at least 1).
    #[must_use]
    pub fn core_threads(mut self, n: usize) -> Self {
        self.core_threads = n;
        self
    }

    /// Most threads (default 512, at most 32767). Blocking IO needs more threads than cores:
    /// a thread waiting in `fsync` or DNS uses no CPU.
    #[must_use]
    pub fn max_threads(mut self, n: usize) -> Self {
        self.max_threads = n;
        self
    }

    /// How long a thread beyond `core_threads` stays idle before it exits (default 10 s).
    /// `None`: threads never exit.
    #[must_use]
    pub fn keep_alive(mut self, keep_alive: Option<Duration>) -> Self {
        self.keep_alive = keep_alive;
        self
    }

    /// How long an idle thread keeps looking for work before it parks (default 0). A parked
    /// thread costs a `futex` wake (a few µs) to reach; spinning trades CPU for that latency, for
    /// short compute tasks.
    #[must_use]
    pub fn spin(mut self, spin: Duration) -> Self {
        self.spin = spin;
        self
    }

    /// Tasks each runtime's ring holds before it spills into a locked overflow list (default 256,
    /// rounded up to a power of two, 2..=65536).
    #[must_use]
    pub fn queue_capacity(mut self, n: usize) -> Self {
        self.queue_capacity = n;
        self
    }

    /// Runtimes (pool handles in use at once) that get their own ring (default 64); more share
    /// one locked queue.
    #[must_use]
    pub fn max_runtimes(mut self, n: usize) -> Self {
        self.max_runtimes = n;
        self
    }

    /// The queue (default [`BlockingQueue::Ring`]).
    #[must_use]
    pub fn queue(mut self, queue: BlockingQueue) -> Self {
        self.queue = queue;
        self
    }

    /// [`BlockingQueue::Mpmc`] only: how long a shared chain's worker may stay in one task before
    /// an idle worker takes the rest of the chain over (default 50 µs). Longer than a typical
    /// non-blocking task, shorter than the delay acceptable for the tasks behind a blocked one.
    #[must_use]
    pub fn rescue_after(mut self, rescue_after: Duration) -> Self {
        self.rescue_after = rescue_after;
        self
    }

    /// Thread name prefix (default `monoio-blocking`; threads are named `<prefix>-<n>`).
    #[must_use]
    pub fn thread_name(mut self, name: impl Into<String>) -> Self {
        self.thread_name = name.into();
        self
    }

    /// Stack size of the threads (default: the std default).
    #[must_use]
    pub fn stack_size(mut self, size: usize) -> Self {
        self.stack_size = Some(size);
        self
    }

    /// Run `f` on each pool thread when it starts, before it takes any task (like tokio's
    /// `on_thread_start`, for the blocking threads; they have no ring, so monoio's runtime
    /// APIs are not available in it).
    #[must_use]
    pub fn on_thread_start<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_start = Some(std::sync::Arc::new(f));
        self
    }

    /// Run `f` on each pool thread when it exits (keep-alive or shutdown).
    #[must_use]
    pub fn on_thread_stop<F>(mut self, f: F) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_thread_stop = Some(std::sync::Arc::new(f));
        self
    }

    /// Start the pool (its `core_threads` threads).
    pub fn build(self) -> io::Result<DefaultThreadPool> {
        let max_threads = self.max_threads.clamp(1, idle::MAX_THREADS);
        let config = Config {
            core_threads: self.core_threads.clamp(1, max_threads),
            max_threads,
            keep_alive: self.keep_alive,
            spin: self.spin,
            thread_name: self.thread_name,
            stack_size: self.stack_size,
            on_start: self.on_thread_start,
            on_stop: self.on_thread_stop,
        };
        let lanes = self.max_runtimes.clamp(1, 4096);
        let handle = match self.queue {
            BlockingQueue::Ring => {
                let capacity = self
                    .queue_capacity
                    .clamp(MIN_RING, MAX_RING)
                    .next_power_of_two();
                PoolKind::Ring(Shared::start(RingQueue::new(lanes, capacity), config)?)
            }
            BlockingQueue::Mpmc => {
                // A chain slot per worker (the queue's advice), capped: parking scans them all.
                let chains = max_threads.clamp(1, 256);
                let queue = MpmcQueue::new(lanes, chains, self.rescue_after);
                PoolKind::Mpmc(Shared::start(queue, config)?)
            }
        };
        Ok(DefaultThreadPool { handle })
    }
}

pub(crate) struct NoopScheduler;

impl crate::task::Schedule for NoopScheduler {
    fn schedule(&self, _task: crate::task::Task<Self>) {
        unreachable!()
    }

    fn yield_now(&self, _task: crate::task::Task<Self>) {
        unreachable!()
    }
}

pub(crate) enum BlockingHandle {
    Attached(Box<dyn crate::blocking::ThreadPool + Send + 'static>),
    Empty(BlockingStrategy),
}

impl From<BlockingStrategy> for BlockingHandle {
    fn from(value: BlockingStrategy) -> Self {
        Self::Empty(value)
    }
}

struct BlockingFuture<F>(Option<F>);

impl<T> Unpin for BlockingFuture<T> {}

impl<F, R> Future for BlockingFuture<F>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    type Output = Result<R, JoinError>;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let me = &mut *self;
        let func = me.0.take().expect("blocking task ran twice.");
        // Catch the panic: uncaught, the task would never complete and its `JoinHandle` would
        // wait forever.
        Poll::Ready(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(func)).map_err(JoinError::Panic),
        )
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::DefaultThreadPool;

    /// NaiveThreadPool always create a new thread on executing tasks.
    struct NaiveThreadPool;

    impl super::ThreadPool for NaiveThreadPool {
        fn schedule_task(&self, task: super::BlockingTask) {
            std::thread::spawn(move || {
                task.run();
            });
        }
    }

    /// FakeThreadPool always drop tasks.
    struct FakeThreadPool;

    impl super::ThreadPool for FakeThreadPool {
        fn schedule_task(&self, _task: super::BlockingTask) {}
    }

    #[test]
    fn hello_blocking() {
        let shared_pool = Box::new(NaiveThreadPool);
        let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .attach_thread_pool(shared_pool)
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let begin = std::time::Instant::now();
            let join = crate::spawn_blocking(|| {
                // Simulate a heavy computation.
                std::thread::sleep(std::time::Duration::from_millis(400));
                "hello spawn_blocking!".to_string()
            });
            let sleep_async = crate::time::sleep(std::time::Duration::from_millis(400));
            let (result, _) = crate::join!(join, sleep_async);
            let eps = begin.elapsed();
            assert!(eps < std::time::Duration::from_millis(800));
            assert!(eps >= std::time::Duration::from_millis(400));
            assert_eq!(result.unwrap(), "hello spawn_blocking!");
        });
    }

    #[test]
    #[should_panic]
    fn blocking_panic() {
        let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .with_blocking_strategy(crate::blocking::BlockingStrategy::Panic)
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let join = crate::spawn_blocking(|| 1);
            let _ = join.await;
        });
    }

    #[test]
    fn blocking_current() {
        let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .with_blocking_strategy(crate::blocking::BlockingStrategy::ExecuteLocal)
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let begin = std::time::Instant::now();
            let join = crate::spawn_blocking(|| {
                // Simulate a heavy computation.
                std::thread::sleep(std::time::Duration::from_millis(100));
                "hello spawn_blocking!".to_string()
            });
            let sleep_async = crate::time::sleep(std::time::Duration::from_millis(100));
            let (result, _) = crate::join!(join, sleep_async);
            let eps = begin.elapsed();
            assert!(eps > std::time::Duration::from_millis(200));
            assert_eq!(result.unwrap(), "hello spawn_blocking!");
        });
    }

    #[test]
    fn drop_task() {
        let shared_pool = Box::new(FakeThreadPool);
        let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .attach_thread_pool(shared_pool)
            .enable_timer()
            .build()
            .unwrap();
        rt.block_on(async {
            let ret = crate::spawn_blocking(|| 1).await;
            assert!(matches!(ret, Err(super::JoinError::Canceled)));
        });
    }

    #[test]
    fn default_pool() {
        let shared_pool = Box::new(DefaultThreadPool::new(6));
        let mut rt = crate::RuntimeBuilder::<crate::IoUringDriver>::new()
            .attach_thread_pool(shared_pool)
            .enable_timer()
            .build()
            .unwrap();
        macro_rules! thread_sleep {
            ($s:expr) => {
                || {
                    // Simulate a heavy computation.
                    std::thread::sleep(std::time::Duration::from_millis(500));
                    $s
                }
            };
        }
        rt.block_on(async {
            let begin = std::time::Instant::now();
            let join1 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking1!"));
            let join2 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking2!"));
            let join3 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking3!"));
            let join4 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking4!"));
            let join5 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking5!"));
            let join6 = crate::spawn_blocking(thread_sleep!("hello spawn_blocking6!"));
            let sleep_async = crate::time::sleep(std::time::Duration::from_millis(500));
            let (result1, result2, result3, result4, result5, result6, _) =
                crate::join!(join1, join2, join3, join4, join5, join6, sleep_async);
            let eps = begin.elapsed();
            assert!(eps < std::time::Duration::from_millis(3000));
            assert!(eps >= std::time::Duration::from_millis(500));
            assert_eq!(result1.unwrap(), "hello spawn_blocking1!");
            assert_eq!(result2.unwrap(), "hello spawn_blocking2!");
            assert_eq!(result3.unwrap(), "hello spawn_blocking3!");
            assert_eq!(result4.unwrap(), "hello spawn_blocking4!");
            assert_eq!(result5.unwrap(), "hello spawn_blocking5!");
            assert_eq!(result6.unwrap(), "hello spawn_blocking6!");
        });
    }
}
