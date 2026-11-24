//! tokio's runtime API (`tokio::runtime`, `tokio::spawn`) over the per-core launcher: the set the
//! `tokio` shim re-exports. Needs `sync`.
//!
//! ```no_run
//! use monoio::multi_thread::compat::{spawn, Builder};
//!
//! let rt = Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
//! rt.block_on(async {
//!     // Placed on the least-loaded worker; `Send` futures only, as in tokio.
//!     let h = spawn(async { 1 + 1 });
//!     assert_eq!(h.await.unwrap(), 2);
//! });
//! ```
//!
//! # Model
//!
//! - **Multi-thread** ([`Builder::new_multi_thread`]): `worker_threads` rings (default: the CPUs
//!   this process may use), one thread each, all background threads that run their tasks from
//!   `build` until shutdown (a [`MultiThreadBuilder::launch`](super::MultiThreadBuilder::launch)
//!   runtime). [`spawn`] places a task on one worker when it is spawned and it stays there
//!   (no work stealing, no migration): from a worker of the runtime on that worker unless its
//!   load exceeds the least-loaded worker's by more than an eighth plus [`LOCAL_SLACK`], from
//!   anywhere else on the least-loaded worker (ties rotate). A worker's load is the number of
//!   tasks placed on it that have not finished, counted from the moment they are placed (so
//!   spawns still queued in its control channel count).
//!   A spawn from another thread reaches the worker through its control channel and waits in the
//!   worker's inject queue, which the worker takes from every tuned interval while it has local
//!   tasks ready (tokio's global queue interval: 200 µs of task polls, 2 to 127 polls), and
//!   one per poll while it has none.
//! - **`block_on`** runs its future on the calling thread, on a ring of its own (built at the
//!   first `block_on` of the runtime on that thread and kept for the next one), never on a
//!   worker: the future need not be `Send`, so it cannot move. Tasks it spawns go to the
//!   workers. The same holds for [`Handle::block_on`] from any thread that is not a worker.
//! - **Current-thread** ([`Builder::new_current_thread`]): no worker threads. Tasks run on the
//!   ring of the thread inside `block_on`, only while it is inside; spawns from other threads
//!   (or from this one outside `block_on`) wait in a queue drained by the oldest running
//!   `block_on` (the next one takes over when it returns; a `block_on` whose future is ready
//!   takes none). Tasks stay on the thread that first ran them, the one that spawned or drained
//!   them (unlike tokio, whose single core moves between threads): such a task on thread B runs
//!   only while B is inside a `block_on` of the runtime. A shutdown cancels such a task on
//!   B's ring, never from another thread (B's ring owns it), so it is cancelled when B can
//!   (#60): if B is inside a `block_on` of the runtime, at that `block_on`'s next poll (the
//!   shutdown wakes it); if that `block_on` returns first, before it returns; if B is not inside
//!   one, at B's next compat `block_on` (of any compat runtime) or when B exits (its ring is
//!   dropped with its thread-locals, which cancels the ring's tasks). Until then the task's
//!   `JoinHandle` stays pending and its future is not dropped (tokio drops it in the shutdown).
//! - **Shutdown** (dropping the [`Runtime`], [`Runtime::shutdown_timeout`],
//!   [`Runtime::shutdown_background`]): every task placed by [`spawn`] is cancelled (its future
//!   dropped on its worker; its `JoinHandle` gives a cancelled `JoinError`), and so is every
//!   later spawn. Tasks spawned with the local [`crate::spawn`] on a worker are dropped with the
//!   worker's runtime, not cancelled. `spawn_blocking` closures keep running; the drop waits for the
//!   blocking pool's threads for [`BLOCKING_GRACE`] (one second) only, then detaches them.
//! - **Context**: workers, `block_on` and [`Handle::enter`] make the runtime current for
//!   [`Handle::current`], [`spawn`], [`spawn_blocking`]; `spawn_blocking` closures run with it
//!   entered. On a plain monoio runtime (no compat runtime current) [`spawn`] is the local
//!   [`crate::spawn`].
//! - Timers are always enabled (`enable_io`/`enable_time` are accepted and ignored); each ring
//!   is `RuntimeBuilder::<IoUringDriver>::new().enable_timer()`.
//! - **Paused clock** (feature `test-util`): the clock is per ring, as everywhere in the engine
//!   (see `time::pause`). A current-thread runtime may pause it (`Builder::start_paused` or
//!   `time::pause` inside `block_on`); a multi-thread runtime may not, as in tokio:
//!   `start_paused(true)` panics in [`Builder::build`] and `time::pause` panics on its workers and
//!   in its `block_on`. Unlike tokio, whose runtime has a single clock, a current-thread runtime
//!   whose `block_on` runs on several threads has one clock per thread (one per `block_on`
//!   ring): `start_paused(true)` pauses each of them when its ring is built, `pause`/`advance`
//!   act on the calling thread's ring only, and a task runs by the clock of the ring that runs
//!   it.

use std::{
    cell::{Cell, RefCell},
    fmt,
    future::{poll_fn, Future},
    io,
    marker::PhantomData,
    panic::{catch_unwind, AssertUnwindSafe},
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, Weak,
    },
    task::{Context, Poll, Waker},
    thread,
    time::{Duration, Instant},
};

use super::{Handle as Workers, Launched, Msg};
use crate::{
    blocking::DefaultThreadPool,
    runtime::{ParkHooks, CURRENT},
    scheduler::LocalScheduler,
    task::{new_task, AbortHandle, JoinHandle, Task},
    time::TimeDriver,
    utils::thread_id::DEFAULT_THREAD_ID,
    IoUringDriver, RuntimeBuilder,
};

/// The driver of every ring of a compat runtime.
type Drv = TimeDriver<IoUringDriver>;
type Ring = crate::Runtime<Drv>;
type Hook = Arc<dyn Fn() + Send + Sync>;

/// A worker keeps a task it spawns itself while its load is at most the least-loaded worker's
/// plus an eighth plus this many tasks.
pub const LOCAL_SLACK: usize = 4;

/// Grace the per-core runtime gives the workers to cancel their tasks after a shutdown.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(60);

/// How long dropping a [`Runtime`] waits for its blocking pool's threads (running closures are
/// detached after that).
pub const BLOCKING_GRACE: Duration = Duration::from_secs(1);

/// Task polls a shutdown waits for aborted tasks to finish before it gives up on them.
const SWEEP_ROUNDS: usize = 1024;

const NO_CONTEXT: &str =
    "there is no reactor running, must be called from the context of a Tokio 1.x runtime";

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

// ===== builder =====

/// tokio's `runtime::RuntimeFlavor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RuntimeFlavor {
    /// [`Builder::new_current_thread`].
    CurrentThread,
    /// [`Builder::new_multi_thread`].
    MultiThread,
}

/// tokio's `runtime::Builder`.
pub struct Builder {
    flavor: RuntimeFlavor,
    worker_threads: Option<usize>,
    thread_name: Arc<dyn Fn() -> String + Send + Sync>,
    stack_size: Option<usize>,
    on_start: Option<Hook>,
    on_stop: Option<Hook>,
    on_park: Option<Hook>,
    on_unpark: Option<Hook>,
    max_blocking_threads: usize,
    keep_alive: Option<Duration>,
    name: Option<String>,
    /// [`Builder::start_paused`].
    #[cfg(feature = "test-util")]
    start_paused: bool,
}

impl fmt::Debug for Builder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Builder")
            .field("flavor", &self.flavor)
            .field("worker_threads", &self.worker_threads)
            .field("stack_size", &self.stack_size)
            .field("max_blocking_threads", &self.max_blocking_threads)
            .field("keep_alive", &self.keep_alive)
            .finish_non_exhaustive()
    }
}

impl Builder {
    fn new(flavor: RuntimeFlavor) -> Builder {
        Builder {
            flavor,
            worker_threads: None,
            thread_name: Arc::new(|| "tokio-runtime-worker".into()),
            stack_size: None,
            on_start: None,
            on_stop: None,
            on_park: None,
            on_unpark: None,
            max_blocking_threads: 512,
            keep_alive: None,
            name: None,
            #[cfg(feature = "test-util")]
            start_paused: false,
        }
    }

    /// A runtime that runs its tasks on the thread inside `block_on`.
    pub fn new_current_thread() -> Builder {
        Builder::new(RuntimeFlavor::CurrentThread)
    }

    /// A per-core runtime: `worker_threads` rings, one thread each.
    pub fn new_multi_thread() -> Builder {
        Builder::new(RuntimeFlavor::MultiThread)
    }

    /// Accepted; IO and timers are always on.
    pub fn enable_all(&mut self) -> &mut Self {
        self
    }

    /// Accepted; IO is always on.
    pub fn enable_io(&mut self) -> &mut Self {
        self
    }

    /// Accepted; timers are always on.
    pub fn enable_time(&mut self) -> &mut Self {
        self
    }

    /// Number of worker rings (multi-thread only; ignored for current-thread). Default: the
    /// CPUs this process may run on.
    ///
    /// # Panics
    /// If `val` is 0.
    #[track_caller]
    pub fn worker_threads(&mut self, val: usize) -> &mut Self {
        assert!(val > 0, "Worker threads cannot be set to 0");
        self.worker_threads = Some(val);
        self
    }

    /// Most threads of the blocking pool (default 512).
    ///
    /// # Panics
    /// If `val` is 0.
    #[track_caller]
    pub fn max_blocking_threads(&mut self, val: usize) -> &mut Self {
        assert!(val > 0, "Max blocking threads cannot be set to 0");
        self.max_blocking_threads = val;
        self
    }

    /// Name of the runtime, returned by [`Handle::name`] (tokio's `Builder::name`).
    ///
    /// # Panics
    /// If `val` is empty or only whitespace.
    #[track_caller]
    pub fn name(&mut self, val: impl Into<String>) -> &mut Self {
        let val = val.into();
        assert!(!val.trim().is_empty(), "runtime name shouldn't be empty");
        self.name = Some(val);
        self
    }

    /// Name of the worker and blocking threads (default `tokio-runtime-worker`).
    pub fn thread_name(&mut self, val: impl Into<String>) -> &mut Self {
        let val = val.into();
        self.thread_name = Arc::new(move || val.clone());
        self
    }

    /// Names the worker and blocking threads with `f()`.
    pub fn thread_name_fn<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() -> String + Send + Sync + 'static,
    {
        self.thread_name = Arc::new(f);
        self
    }

    /// Stack size of the worker and blocking threads.
    pub fn thread_stack_size(&mut self, val: usize) -> &mut Self {
        self.stack_size = Some(val);
        self
    }

    /// Run `f` on every worker thread when it starts (with its ring current) and on every
    /// blocking thread.
    pub fn on_thread_start<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_start = Some(Arc::new(f));
        self
    }

    /// Run `f` on every worker and blocking thread before it stops.
    pub fn on_thread_stop<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_stop = Some(Arc::new(f));
        self
    }

    /// Run `f` before a ring of the runtime parks.
    pub fn on_thread_park<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_park = Some(Arc::new(f));
        self
    }

    /// Run `f` after a ring of the runtime unparks.
    pub fn on_thread_unpark<F>(&mut self, f: F) -> &mut Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.on_unpark = Some(Arc::new(f));
        self
    }

    /// How long an idle blocking thread lives (default 10 s).
    pub fn thread_keep_alive(&mut self, duration: Duration) -> &mut Self {
        self.keep_alive = Some(duration);
        self
    }

    /// Accepted and ignored: a worker handles at most
    /// [`INBOX_BATCH`](super::INBOX_BATCH) control messages (spawns) before its other tasks.
    pub fn event_interval(&mut self, _val: u32) -> &mut Self {
        self
    }

    /// Accepted and ignored: a worker takes the tasks spawned from other threads (its inject
    /// queue) at an interval it tunes itself, as tokio does without this setting (200 µs of
    /// task polls, between 2 and 127 polls).
    pub fn global_queue_interval(&mut self, _val: u32) -> &mut Self {
        self
    }

    /// Accepted and ignored: a ring reaps all its completions per park.
    pub fn max_io_events_per_tick(&mut self, _val: usize) -> &mut Self {
        self
    }

    /// Start the clock of the runtime paused (tokio's `Builder::start_paused`): time only moves
    /// with `time::advance` and by auto-advance, see `time::pause`. Current-thread runtimes only:
    /// [`build`](Self::build) panics on a multi-thread builder with `true`, as tokio. Each
    /// `block_on` ring starts paused (see the [module docs](self) on one clock per ring).
    #[cfg(feature = "test-util")]
    #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
    pub fn start_paused(&mut self, start_paused: bool) -> &mut Self {
        self.start_paused = start_paused;
        self
    }

    /// Start the runtime: the multi-thread flavor starts its workers here.
    ///
    /// # Panics
    /// With `test-util`, on a multi-thread builder with [`start_paused(true)`](Self::start_paused)
    /// (tokio's message).
    pub fn build(&mut self) -> io::Result<Runtime> {
        #[cfg(feature = "test-util")]
        if self.start_paused && self.flavor == RuntimeFlavor::MultiThread {
            // tokio's `Clock::new` panics with the message of its `pause`.
            panic!(
                "`time::pause()` requires the `current_thread` Tokio runtime. \
                 This is the default Runtime used by `#[tokio::test]."
            );
        }
        match self.flavor {
            RuntimeFlavor::CurrentThread => self.build_current(),
            RuntimeFlavor::MultiThread => self.build_multi(),
        }
    }

    fn pool(&self) -> io::Result<DefaultThreadPool> {
        let mut b = DefaultThreadPool::builder()
            .max_threads(self.max_blocking_threads)
            .thread_name((self.thread_name)());
        if let Some(k) = self.keep_alive {
            b = b.keep_alive(Some(k));
        }
        if let Some(s) = self.stack_size {
            b = b.stack_size(s);
        }
        if let Some(f) = self.on_start.clone() {
            b = b.on_thread_start(move || f());
        }
        if let Some(f) = self.on_stop.clone() {
            b = b.on_thread_stop(move || f());
        }
        b.build()
    }

    fn park_hooks(&self) -> ParkHooks {
        ParkHooks {
            on_park: self.on_park.clone(),
            on_unpark: self.on_unpark.clone(),
        }
    }

    fn shared(&self, kind: Kind, pool: DefaultThreadPool) -> Arc<Shared> {
        Arc::new(Shared {
            flavor: self.flavor,
            closed: AtomicBool::new(false),
            pool: Mutex::new(pool),
            template: Mutex::new(self.template()),
            park: self.park_hooks(),
            name: self.name.clone(),
            kind,
            timer: OnceLock::new(),
        })
    }

    fn build_current(&self) -> io::Result<Runtime> {
        let pool = self.pool()?;
        let shared = self.shared(
            Kind::Current {
                inject: Mutex::new(Inject::default()),
            },
            pool,
        );
        Ok(Runtime {
            handle: Handle { inner: shared },
            launched: None,
            shut_down: false,
        })
    }

    fn build_multi(&self) -> io::Result<Runtime> {
        let n = self.worker_threads.unwrap_or_else(|| {
            thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        });
        let pool = self.pool()?;
        let loads: Box<[Arc<Load>]> = (0..n).map(|_| Arc::new(Load::default())).collect();
        let shared = self.shared(
            Kind::Multi {
                workers: OnceLock::new(),
                loads,
            },
            pool.clone(),
        );

        let name = self.thread_name.clone();
        let mut b = self
            .template()
            .multi_thread()
            .worker_threads(n)
            .thread_name_fn(move |_| name())
            .remote_spawn(true)
            .blocking_pool(pool)
            .shutdown_grace(SHUTDOWN_GRACE);
        if let Some(s) = self.stack_size {
            b = b.thread_stack_size(s);
        }
        if let Some(f) = self.on_park.clone() {
            b = b.on_thread_park(move || f());
        }
        if let Some(f) = self.on_unpark.clone() {
            b = b.on_thread_unpark(move || f());
        }
        // The worker's context for its whole life, set before the user's hook so the hook can
        // use `Handle::current()` and `spawn`.
        let weak = Arc::downgrade(&shared);
        let user = self.on_start.clone();
        b = b.on_thread_start(move || {
            if let (Some(inner), Some(i)) = (weak.upgrade(), super::worker_index()) {
                if let Some(timer) = crate::time::driver::Handle::try_current() {
                    let _ = inner.timer.set(timer);
                }
                CONTEXT.with(|c| *c.borrow_mut() = Some((Handle { inner }, Role::Worker(i))));
            }
            if let Some(f) = &user {
                f();
            }
        });
        let user = self.on_stop.clone();
        b = b.on_thread_stop(move || {
            if let Some(f) = &user {
                f();
            }
            let _ = CONTEXT.try_with(|c| c.borrow_mut().take());
        });

        let launched = b.launch(|_| worker_root())?;
        if let Kind::Multi { workers, .. } = &shared.kind {
            let _ = workers.set(launched.handle().clone());
        }
        Ok(Runtime {
            handle: Handle { inner: shared },
            launched: Some(launched),
            shut_down: false,
        })
    }
}

impl Builder {
    /// Every ring of a compat runtime: the default ring with the timer. With `test-util`, the
    /// rings of a current-thread runtime start paused if asked; those of a multi-thread runtime
    /// (its `block_on` rings; the workers' are also set by `multi_thread`) cannot be paused.
    fn template(&self) -> RuntimeBuilder<Drv> {
        let b = RuntimeBuilder::<IoUringDriver>::new().enable_timer();
        #[cfg(feature = "test-util")]
        let b = match self.flavor {
            RuntimeFlavor::CurrentThread => b.start_paused(self.start_paused),
            RuntimeFlavor::MultiThread => b.disable_pausing(),
        };
        b
    }
}

// ===== shared state =====

struct Shared {
    flavor: RuntimeFlavor,
    /// Shut down: spawns are cancelled, adopted tasks too.
    closed: AtomicBool,
    /// One producer handle (`!Sync`), used under the lock by threads without a ring of this
    /// runtime; every ring has its own clone attached.
    pool: Mutex<DefaultThreadPool>,
    /// For the `block_on` rings (`clone_template` under the lock).
    template: Mutex<RuntimeBuilder<Drv>>,
    /// The park hooks of the current-thread ring.
    park: ParkHooks,
    /// [`Builder::name`].
    name: Option<String>,
    kind: Kind,
    /// The wheel that timers created on a thread with this runtime entered but no ring of its own
    /// (a `spawn_blocking` thread, after [`Handle::enter`]) register with: worker 0's (or the
    /// first worker to start) for the multi-thread flavor, the first `block_on` ring's for the
    /// current-thread flavor (it fires while that ring drives a `block_on`, as tokio's driver
    /// does only while a `block_on` runs). A ring that later polls the timer moves it to its own
    /// wheel.
    timer: OnceLock<crate::time::driver::Handle>,
}

enum Kind {
    Multi {
        /// The per-core runtime; set once `launch` returned (on a worker before that, use
        /// `super::Handle::current()`).
        workers: OnceLock<Workers>,
        /// One `Arc` per worker: a task's `Counted` shares a count with its worker only.
        loads: Box<[Arc<Load>]>,
    },
    Current {
        inject: Mutex<Inject>,
    },
}

/// Tasks spawned onto a current-thread runtime from outside its `block_on`.
#[derive(Default)]
struct Inject {
    tasks: Vec<Placed>,
    /// The wakers of the running `block_on`s (any thread), by `block_on` id, oldest first; the
    /// first one drains the queue.
    wakers: Vec<(u64, Waker)>,
}

/// Ids of current-thread `block_on` calls (their slot in `Inject::wakers`).
static BLOCK_ON_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Removes a `block_on`'s waker from its `Inject` when it ends (returns or unwinds).
struct DrainSlot<'a> {
    inject: &'a Mutex<Inject>,
    id: u64,
}

impl Drop for DrainSlot<'_> {
    fn drop(&mut self) {
        let (mine, next) = {
            let mut inj = lock(self.inject);
            let mine = inj
                .wakers
                .iter()
                .position(|(id, _)| *id == self.id)
                .map(|i| (i, inj.wakers.remove(i)));
            // The drainer leaves with tasks queued: the next oldest takes over.
            let next = match &mine {
                Some((0, _)) if !inj.tasks.is_empty() => inj.wakers.first().map(|(_, w)| w.clone()),
                _ => None,
            };
            (mine, next)
        };
        drop(mine);
        if let Some(w) = next {
            w.wake();
        }
    }
}

/// Placed tasks of a worker that have not finished; one cache line each.
#[derive(Default)]
#[repr(align(128))]
struct Load(AtomicUsize);

/// The least-loaded worker, or `here` (the calling worker) while its load is within the slack.
fn place(loads: &[Arc<Load>], here: Option<usize>) -> usize {
    let n = loads.len();
    if n == 1 {
        return 0;
    }
    let start = match here {
        Some(i) => i,
        None => NEXT.with(|c| {
            let v = c.get();
            c.set(v.wrapping_add(1));
            v % n
        }),
    };
    let mut best = start;
    let mut min = loads[start].0.load(Ordering::Relaxed);
    for k in 1..n {
        let i = if start + k >= n {
            start + k - n
        } else {
            start + k
        };
        let l = loads[i].0.load(Ordering::Relaxed);
        if l < min {
            min = l;
            best = i;
        }
    }
    if let Some(h) = here {
        if loads[h].0.load(Ordering::Relaxed) <= min + min / 8 + LOCAL_SLACK {
            return h;
        }
    }
    best
}

pin_project_lite::pin_project! {
    /// A placed task's future: counts in its worker's load until it is dropped (finished,
    /// cancelled, or never started).
    struct Counted<F> {
        #[pin]
        inner: F,
        load: Arc<Load>,
    }

    impl<F> PinnedDrop for Counted<F> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            this.load.0.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

impl<F: Future> Future for Counted<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.project().inner.poll(cx)
    }
}

// ===== a task on its way to its thread =====

/// A task created on one thread to be run by another: its future and output are `Send`, it was
/// never polled and has no owner yet. The receiving runtime [`adopt`](Self::adopt)s it; dropping
/// it instead cancels it (its `JoinHandle` resolves to a cancelled `JoinError`).
pub(crate) struct Placed {
    task: Option<Task<LocalScheduler>>,
}

// SAFETY: `Placed::new` is the only constructor and requires `F: Send` and `F::Output: Send`,
// so the task's future and output may be touched from any thread. The task was never polled
// and has no owner (`DEFAULT_THREAD_ID`), so nothing in it is tied to a thread yet: no waker of
// it exists, `Header::bulk` is unused until the owner polls, `LocalScheduler` is a unit struct,
// and the ref-count and state are atomic (the `JoinHandle`, already `Send`, works on them from
// any thread). The two things done with it are `adopt` (sets the owner, then queues it on the
// adopting thread's runtime, before any poll) and `Drop` (`cancel_unpolled`: drops the `Send`
// future and stores a cancelled output, as `BlockingTask` does on pool threads).
unsafe impl Send for Placed {}

impl Placed {
    fn new<F>(future: F) -> (Placed, JoinHandle<F::Output>)
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (task, join) = new_task(DEFAULT_THREAD_ID, future, LocalScheduler);
        (Placed { task: Some(task) }, join)
    }

    /// Run the task on this thread's runtime (inside its `block_on`), or cancel it if the compat
    /// runtime current here is shut down.
    pub(crate) fn adopt(self) {
        self.adopt_on(false)
    }

    /// [`adopt`](Self::adopt) for a task a worker received from another thread: its first run
    /// goes to the ring's inject queue, taken every tuned interval while local tasks are ready
    /// (tokio's global queue interval), so remote spawns do not run in bursts.
    pub(crate) fn adopt_remote(self) {
        self.adopt_on(true)
    }

    fn adopt_on(mut self, remote: bool) {
        let task = self.task.take().expect("a placed task is adopted once");
        let closed = CONTEXT
            .try_with(|c| {
                c.borrow()
                    .as_ref()
                    .is_some_and(|(h, _)| h.inner.closed.load(Ordering::Acquire))
            })
            .unwrap_or(true);
        if closed {
            task.cancel_unpolled();
            return;
        }
        track(task.abort_handle());
        CURRENT.with(|ctx| {
            // No waker of the task exists yet (never polled), so the owner is set before any
            // wake can read it.
            task.set_owner_id(ctx.thread_id);
            if remote {
                ctx.bind_remote(task);
            } else {
                ctx.bind(task);
            }
        });
    }
}

impl Drop for Placed {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.cancel_unpolled();
        }
    }
}

/// A `JoinHandle` that resolves to a cancelled `JoinError` (spawn after shutdown).
fn cancelled<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (placed, join) = Placed::new(future);
    drop(placed);
    join
}

// ===== per-thread state =====

/// What this thread is to the current compat runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// [`Handle::enter`] on a thread without a ring of the runtime.
    Entered,
    /// Inside the runtime's `block_on` on this thread.
    BlockOn,
    /// Worker `i` of a multi-thread runtime (for the thread's whole life).
    Worker(usize),
}

thread_local! {
    /// The compat runtime current on this thread.
    static CONTEXT: RefCell<Option<(Handle, Role)>> = const { RefCell::new(None) };
    /// Tasks placed or spawned onto this thread's ring by a compat runtime and not known to be
    /// finished: a worker's (for its life), or a current-thread runtime's while this thread is
    /// inside its `block_on`. Cancelled at shutdown.
    static TRACKED: RefCell<Vec<AbortHandle>> = const { RefCell::new(Vec::new()) };
    /// The `block_on` rings of this thread, one per compat runtime.
    static RINGS: RefCell<Vec<LocalRing>> = const { RefCell::new(Vec::new()) };
    /// Rotating start of `place` for threads that are not workers.
    static NEXT: Cell<usize> = const { Cell::new(0) };
    /// Live `ContextGuard`s on this thread.
    static DEPTH: Cell<usize> = const { Cell::new(0) };
}

fn track(task: AbortHandle) {
    // Forget finished tasks once the list is full. Their handles are dropped with `TRACKED`
    // not borrowed (the last one frees a task, which can run a future's `Drop`, which can spawn).
    let mut task = Some(task);
    let full = TRACKED.with(|t| {
        let mut t = t.borrow_mut();
        if t.len() >= 64 && t.len() == t.capacity() {
            Some(std::mem::take(&mut *t))
        } else {
            t.extend(task.take());
            None
        }
    });
    let (Some(mut list), Some(task)) = (full, task) else {
        return;
    };
    list.retain(|h| !h.is_finished());
    // At least twice the live tasks of room, so the next prune is that many spawns away
    // (amortised O(1) per spawn).
    list.reserve(list.len().max(64));
    list.push(task);
    TRACKED.with(|t| {
        let mut t = t.borrow_mut();
        // Tracked while the list was out (from a `Drop` above).
        let meanwhile = std::mem::replace(&mut *t, list);
        t.extend(meanwhile);
    });
}

/// Sets this thread's compat context; restores the previous one on drop.
struct ContextGuard {
    prev: Option<(Handle, Role)>,
    /// `DEPTH` after this guard was set: guards must be dropped in reverse order (tokio).
    depth: usize,
    /// `!Send` (it restores this thread's context) but `Sync` (nothing reachable through `&`), so
    /// `EnterGuard` is `!Send + Sync` as tokio's.
    _not_send: PhantomData<MutexGuard<'static, ()>>,
}

impl ContextGuard {
    fn set(handle: Handle, role: Role) -> ContextGuard {
        let prev = CONTEXT.with(|c| c.borrow_mut().replace((handle, role)));
        let depth = DEPTH.with(|d| {
            d.set(d.get() + 1);
            d.get()
        });
        ContextGuard {
            prev,
            depth,
            _not_send: PhantomData,
        }
    }
}

impl Drop for ContextGuard {
    fn drop(&mut self) {
        let in_order = DEPTH.try_with(|d| d.get() == self.depth).unwrap_or(true);
        if in_order {
            let prev = self.prev.take();
            let _ = CONTEXT.try_with(|c| *c.borrow_mut() = prev);
            let _ = DEPTH.try_with(|d| d.set(self.depth - 1));
            return;
        }
        // Out of order: the context and depth are left as they are (tokio's behaviour).
        if !thread::panicking() {
            panic!(
                "`EnterGuard` values dropped out of order. Guards returned by \
                 `Handle::enter()` must be dropped in the reverse order as they were acquired."
            );
        }
    }
}

/// A `block_on` ring of this thread.
struct LocalRing {
    shared: Weak<Shared>,
    /// `None` while a `block_on` uses it.
    ring: Option<Ring>,
    /// Current-thread runtime: its tasks on this ring (in `TRACKED` while inside `block_on`).
    tracked: Vec<AbortHandle>,
}

impl LocalRing {
    /// Whether its runtime is gone or shut down; the strong reference taken to check goes to
    /// `hold`, to be dropped by the caller outside any borrow.
    fn is_dead(&self, hold: &mut Vec<Arc<Shared>>) -> bool {
        match self.shared.upgrade() {
            Some(s) => {
                let closed = s.closed.load(Ordering::Acquire);
                hold.push(s);
                closed
            }
            None => true,
        }
    }

    /// Cancel this runtime's tasks on the ring (a current-thread runtime that shut down while
    /// they were here), then drop it. Outside any runtime only.
    fn sweep(mut self) {
        let tasks = std::mem::take(&mut self.tracked);
        if tasks.is_empty() || CURRENT.is_set() {
            return;
        }
        if let Some(ring) = self.ring.as_mut() {
            ring.block_on(abort_all(tasks));
        }
    }
}

impl Drop for LocalRing {
    fn drop(&mut self) {
        // A ring dropped without a sweep, such as at thread exit (with `RINGS`): the engine
        // runtime's drop cancels every task on it (its futures dropped on this thread, their
        // `JoinHandle`s cancelled), the tasks of a shut-down runtime included (#60). It also
        // handles thread-local storage being torn down; no `block_on` is run here, so nothing
        // of the sweep can panic in a TLS destructor.
        if let Some(ring) = self.ring.take() {
            // May run in this thread's TLS destructors, where the ring's own thread-locals can
            // be gone already: a failed drop leaks what is left of the ring.
            let _ = catch_unwind(AssertUnwindSafe(move || drop(ring)));
        }
    }
}

/// This thread's ring of a runtime, taken for one `block_on`; put back on drop.
struct RingLease {
    shared: Arc<Shared>,
    ring: Option<Ring>,
    /// `TRACKED` before a current-thread `block_on` swapped the runtime's list in.
    tracked_prev: Option<Vec<AbortHandle>>,
}

impl RingLease {
    fn take(shared: &Arc<Shared>) -> io::Result<RingLease> {
        let mut hold = Vec::new();
        let (dead, ring, tracked) = RINGS.with(|r| {
            let mut r = r.borrow_mut();
            let mut dead = Vec::new();
            let mut i = 0;
            while i < r.len() {
                if r[i].is_dead(&mut hold) {
                    dead.push(r.swap_remove(i));
                } else {
                    i += 1;
                }
            }
            match r
                .iter_mut()
                .find(|e| std::ptr::eq(e.shared.as_ptr(), Arc::as_ptr(shared)))
            {
                Some(e) => (dead, e.ring.take(), std::mem::take(&mut e.tracked)),
                None => {
                    r.push(LocalRing {
                        shared: Arc::downgrade(shared),
                        ring: None,
                        tracked: Vec::new(),
                    });
                    (dead, None, Vec::new())
                }
            }
        });
        drop(hold);
        for e in dead {
            e.sweep();
        }
        let mut lease = RingLease {
            shared: shared.clone(),
            ring: None,
            tracked_prev: None,
        };
        if shared.flavor == RuntimeFlavor::CurrentThread {
            lease.tracked_prev =
                Some(TRACKED.with(|t| std::mem::replace(&mut *t.borrow_mut(), tracked)));
        }
        lease.ring = Some(match ring {
            Some(ring) => ring,
            None => shared.build_ring()?,
        });
        Ok(lease)
    }

    fn ring(&mut self) -> &mut Ring {
        self.ring.as_mut().expect("leased ring")
    }
}

impl Drop for RingLease {
    fn drop(&mut self) {
        let tracked = self
            .tracked_prev
            .take()
            .map(|prev| TRACKED.with(|t| std::mem::replace(&mut *t.borrow_mut(), prev)));
        let ring = self.ring.take();
        // The runtime shut down while this `block_on` ran: its tasks on this ring are cancelled
        // now, not at this thread's next `block_on` (#60). Not while unwinding: the ring is then
        // only put back (or dropped), as before.
        let closed = self.shared.closed.load(Ordering::Acquire) && !thread::panicking();
        let mut back = Some((ring, tracked));
        let mut dead = None;
        let _ = RINGS.try_with(|r| {
            let mut r = r.borrow_mut();
            if let Some(i) = r
                .iter()
                .position(|e| std::ptr::eq(e.shared.as_ptr(), Arc::as_ptr(&self.shared)))
            {
                let (ring, tracked) = back.take().expect("once");
                if closed {
                    let mut e = r.swap_remove(i);
                    e.ring = ring;
                    e.tracked.extend(tracked.into_iter().flatten());
                    dead = Some(e);
                } else {
                    let e = &mut r[i];
                    e.ring = ring;
                    if let Some(t) = tracked {
                        e.tracked = t;
                    }
                }
            }
        });
        if closed && dead.is_none() {
            // Not found: the shutdown ran on this thread inside this `block_on` (its
            // `sweep_this_thread` took the entry) or TLS is going away. Swept all the same.
            if let Some((ring, tracked)) = back.take() {
                dead = Some(LocalRing {
                    shared: Arc::downgrade(&self.shared),
                    ring,
                    tracked: tracked.unwrap_or_default(),
                });
            }
        }
        if let Some(e) = dead {
            e.sweep();
        }
        // Not found and still open (TLS is going away): dropped here.
        drop(back);
    }
}

impl Shared {
    fn build_ring(&self) -> io::Result<Ring> {
        let b = lock(&self.template).clone_template();
        let pool = lock(&self.pool).clone();
        let mut b = b.attach_thread_pool(Box::new(pool));
        if self.flavor == RuntimeFlavor::CurrentThread {
            b = b.with_park_hooks(&self.park);
        }
        let ring = b.build()?;
        if self.flavor == RuntimeFlavor::CurrentThread {
            if let Some(timer) = &ring.context.time_handle {
                let _ = self.timer.set(timer.clone());
            }
        }
        Ok(ring)
    }
}

/// Abort `tasks` (inside their runtime: the abort wakes them locally) and wait until they
/// finished, at most [`SWEEP_ROUNDS`] polls of this future.
async fn abort_all(tasks: Vec<AbortHandle>) {
    for t in &tasks {
        t.abort();
    }
    // Remote spawns not taken yet wait in the ring's inject queue, which is taken from once per
    // interval only while local tasks (this one) are ready: queue them with the local ones, so
    // the rounds below reach them and they are cancelled here, with the runtime current.
    CURRENT.try_with(|ctx| {
        if let Some(ctx) = ctx {
            ctx.tasks.flush_inject();
        }
    });
    let mut rounds = 0;
    poll_fn(|cx| {
        if rounds >= SWEEP_ROUNDS || tasks.iter().all(|t| t.is_finished()) {
            return Poll::Ready(());
        }
        rounds += 1;
        // Behind the aborted tasks, which are queued already.
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// A multi-thread worker's top-level future: idle until shutdown, then cancel the placed tasks.
async fn worker_root() {
    super::stopping().await;
    // Set by `Runtime::shutdown` before the shutdown this worker saw; set here too for a
    // shutdown through the native handle (`Handle::workers().shutdown()`). From here on
    // `adopt` and `spawn` cancel.
    if let Ok(h) = Handle::try_current() {
        h.inner.closed.store(true, Ordering::Release);
    }
    let tasks = TRACKED.with(|t| std::mem::take(&mut *t.borrow_mut()));
    abort_all(tasks).await;
}

// ===== handle =====

/// tokio's `runtime::Handle`: `Send + Sync`, cheap to clone, usable from any thread.
#[derive(Clone)]
pub struct Handle {
    inner: Arc<Shared>,
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle")
            .field("flavor", &self.inner.flavor)
            .finish_non_exhaustive()
    }
}

impl Handle {
    /// The runtime current on this thread (a worker, inside `block_on`, or entered).
    ///
    /// # Panics
    /// Without one; see [`try_current`](Self::try_current).
    #[track_caller]
    pub fn current() -> Handle {
        match Handle::try_current() {
            Ok(h) => h,
            Err(e) => panic!("{e}"),
        }
    }

    /// The runtime current on this thread, if any.
    pub fn try_current() -> Result<Handle, TryCurrentError> {
        match CONTEXT.try_with(|c| c.borrow().as_ref().map(|(h, _)| h.clone())) {
            Ok(Some(h)) => Ok(h),
            Ok(None) => Err(TryCurrentError(TryCurrentErrorKind::NoContext)),
            Err(_) => Err(TryCurrentError(TryCurrentErrorKind::ThreadLocalDestroyed)),
        }
    }

    /// This runtime's role on this thread, if it is the current one.
    fn role(&self) -> Option<Role> {
        CONTEXT
            .try_with(|c| match &*c.borrow() {
                Some((h, role)) if Arc::ptr_eq(&h.inner, &self.inner) => Some(*role),
                _ => None,
            })
            .ok()
            .flatten()
    }

    /// Make this runtime current on this thread until the guard is dropped (on a worker or
    /// inside `block_on` of this runtime, that role is kept).
    pub fn enter(&self) -> EnterGuard<'_> {
        let role = match self.role() {
            Some(r) => r,
            None => Role::Entered,
        };
        EnterGuard {
            _guard: ContextGuard::set(self.clone(), role),
            _handle: PhantomData,
        }
    }

    /// The flavor of the runtime.
    pub fn runtime_flavor(&self) -> RuntimeFlavor {
        self.inner.flavor
    }

    /// The name given with [`Builder::name`], if any.
    pub fn name(&self) -> Option<&str> {
        self.inner.name.as_deref()
    }

    /// The per-core runtime under a multi-thread runtime (worker rings for `msg_ring`,
    /// `spawn_on` of `!Send` futures, `stopping()`); `None` for current-thread.
    pub fn workers(&self) -> Option<Workers> {
        match &self.inner.kind {
            Kind::Multi { workers, .. } => workers.get().cloned().or_else(Workers::try_current),
            Kind::Current { .. } => None,
        }
    }

    /// Spawn `future` on this runtime: see the [module docs](self) for where it runs.
    #[track_caller]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_inner(future, self.role(), None)
    }

    /// Spawn `future` on worker `i` of a multi-thread runtime (no placement); on a
    /// current-thread runtime the same as [`spawn`](Self::spawn).
    ///
    /// # Panics
    /// If `i` is not a worker index.
    #[track_caller]
    pub fn spawn_on<F>(&self, i: usize, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_inner(future, self.role(), Some(i))
    }

    fn spawn_inner<F>(
        &self,
        future: F,
        role: Option<Role>,
        on: Option<usize>,
    ) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        if self.inner.closed.load(Ordering::Acquire) {
            return cancelled(future);
        }
        match &self.inner.kind {
            Kind::Multi { workers, loads } => {
                let here = match role {
                    Some(Role::Worker(i)) => Some(i),
                    _ => None,
                };
                let i = match on {
                    Some(i) => {
                        assert!(i < loads.len(), "no worker {i}: {} workers", loads.len());
                        i
                    }
                    None => place(loads, here),
                };
                loads[i].0.fetch_add(1, Ordering::Relaxed);
                let future = Counted {
                    inner: future,
                    load: loads[i].clone(),
                };
                if here == Some(i) && CURRENT.is_set() {
                    let join = crate::spawn(future);
                    track(join.abort_handle());
                    return join;
                }
                let (placed, join) = Placed::new(future);
                let msg = Msg::Task(placed);
                match workers.get() {
                    Some(w) => w.post(i, msg),
                    // On a worker before `build` returned (a start hook).
                    None => match Workers::try_current() {
                        Some(w) => w.post(i, msg),
                        None => drop(msg),
                    },
                }
                join
            }
            Kind::Current { inject } => {
                if role == Some(Role::BlockOn) && CURRENT.is_set() {
                    let join = crate::spawn(future);
                    track(join.abort_handle());
                    return join;
                }
                let (placed, join) = Placed::new(future);
                let waker = {
                    let mut inj = lock(inject);
                    // Under the lock: the shutdown drains the queue after setting `closed`.
                    if self.inner.closed.load(Ordering::Acquire) {
                        drop(inj);
                        drop(placed);
                        return join;
                    }
                    inj.tasks.push(placed);
                    // Only the oldest running `block_on` drains (usually the long-lived main
                    // one), so a short `block_on` elsewhere does not take tasks away with it.
                    inj.wakers.first().map(|(_, w)| w.clone())
                };
                if let Some(w) = waker {
                    w.wake();
                }
                join
            }
        }
    }

    /// Run `f` on the runtime's blocking pool, with this runtime entered.
    pub fn spawn_blocking<F, R>(&self, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        if self.inner.closed.load(Ordering::Acquire) {
            // Cancelled; the closure is dropped here, with no lock held.
            return cancelled(async move { f() });
        }
        let h = self.clone();
        let f = move || {
            let _g = h.enter();
            f()
        };
        if matches!(self.role(), Some(Role::Worker(_) | Role::BlockOn)) && CURRENT.is_set() {
            // This thread's ring has its own producer handle of the pool.
            crate::spawn_blocking(f)
        } else {
            crate::blocking::spawn_blocking_on(&*lock(&self.inner.pool), f)
        }
    }

    /// Run `future` to completion on this thread (see the [module docs](self)).
    ///
    /// # Panics
    /// Inside a runtime (a worker, a task, another `block_on`); if the ring of this thread
    /// cannot be built; or if `future` panics.
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        if CURRENT.is_set() {
            panic!(
                "Cannot start a runtime from within a runtime. This happens because a function \
                 (like `block_on`) attempted to block the current thread while the thread is \
                 being used to drive asynchronous tasks. If you are in an async function, use \
                 `.await` on the future instead of blocking on it."
            );
        }
        let mut lease = match RingLease::take(&self.inner) {
            Ok(l) => l,
            Err(e) => panic!("failed to build the block_on ring: {e}"),
        };
        let _ctx = ContextGuard::set(self.clone(), Role::BlockOn);
        match &self.inner.kind {
            Kind::Multi { .. } => lease.ring().block_on(future),
            Kind::Current { inject } => {
                let mut future = std::pin::pin!(future);
                let slot = DrainSlot {
                    inject,
                    id: BLOCK_ON_ID.fetch_add(1, Ordering::Relaxed),
                };
                let mut aborted = false;
                let mut started = false;
                lease.ring().block_on(poll_fn(|cx| {
                    if started {
                        // Tasks were just started behind this one in the queue (the future may
                        // have woken itself, as `yield_now` does): requeue after them, so each
                        // runs once before the future is polled again, as in tokio.
                        started = false;
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }
                    // The future first: once it is ready this `block_on` takes no more tasks.
                    if let Poll::Ready(out) = future.as_mut().poll(cx) {
                        return Poll::Ready(out);
                    }
                    started = drain(&slot, cx);
                    // Checked after `drain` registered this `block_on`'s waker under the inject
                    // lock: a shutdown that took the wakers before that stored `closed` before
                    // it (seen here); one that takes them after wakes this `block_on` (#60).
                    if !aborted && self.inner.closed.load(Ordering::Acquire) {
                        aborted = true;
                        abort_tracked();
                        // The shutdown's wake, which this `block_on` missed if the shutdown took
                        // the wakers before `drain` registered it: the future is polled again
                        // after the shutdown either way.
                        cx.waker().wake_by_ref();
                    }
                    Poll::Pending
                }))
            }
        }
    }
}

/// Abort the tasks of the current-thread runtime on this ring (inside its `block_on`, after it
/// shut down): the aborts are local, so they are cancelled at their next poll on this ring,
/// which keeps running while the `block_on` does. Spawns and adoptions after the shutdown are
/// cancelled at once, so nothing new is tracked after this.
fn abort_tracked() {
    let tasks = TRACKED.with(|t| std::mem::take(&mut *t.borrow_mut()));
    for t in &tasks {
        t.abort();
    }
    // Kept: if the `block_on` returns before they ran, its `RingLease` sweep waits for them.
    TRACKED.with(|t| t.borrow_mut().extend(tasks));
}

/// Start the tasks queued for a current-thread runtime and register for more.
fn drain(slot: &DrainSlot<'_>, cx: &Context<'_>) -> bool {
    let tasks = {
        let mut inj = lock(slot.inject);
        match inj.wakers.iter_mut().find(|(id, _)| *id == slot.id) {
            Some((_, w)) => {
                if !w.will_wake(cx.waker()) {
                    *w = cx.waker().clone();
                }
            }
            None => inj.wakers.push((slot.id, cx.waker().clone())),
        }
        // Registration order is age order: only the oldest running `block_on` drains.
        if inj.tasks.is_empty() || inj.wakers.first().is_none_or(|(id, _)| *id != slot.id) {
            return false;
        }
        std::mem::take(&mut inj.tasks)
    };
    for t in tasks {
        t.adopt();
    }
    true
}

/// tokio's `runtime::EnterGuard`, from [`Handle::enter`]; `!Send`.
pub struct EnterGuard<'a> {
    _guard: ContextGuard,
    _handle: PhantomData<&'a Handle>,
}

impl fmt::Debug for EnterGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EnterGuard").finish_non_exhaustive()
    }
}

/// tokio's `runtime::TryCurrentError`, from [`Handle::try_current`].
pub struct TryCurrentError(TryCurrentErrorKind);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TryCurrentErrorKind {
    NoContext,
    ThreadLocalDestroyed,
}

impl TryCurrentError {
    /// No runtime is current on this thread.
    pub fn is_missing_context(&self) -> bool {
        self.0 == TryCurrentErrorKind::NoContext
    }

    /// The thread is exiting and its runtime context is gone.
    pub fn is_thread_local_destroyed(&self) -> bool {
        self.0 == TryCurrentErrorKind::ThreadLocalDestroyed
    }
}

impl fmt::Debug for TryCurrentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl fmt::Display for TryCurrentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            TryCurrentErrorKind::NoContext => f.write_str(NO_CONTEXT),
            TryCurrentErrorKind::ThreadLocalDestroyed => {
                f.write_str("The Tokio context thread-local variable has been destroyed.")
            }
        }
    }
}

impl std::error::Error for TryCurrentError {}

// ===== free functions =====

/// tokio's `spawn`: [`Handle::spawn`] on the current compat runtime; on a plain monoio runtime,
/// the local [`crate::spawn`].
///
/// # Panics
/// Outside any runtime.
#[track_caller]
pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match CONTEXT.try_with(|c| c.borrow().as_ref().map(|(h, role)| (h.clone(), *role))) {
        Ok(Some((h, role))) => h.spawn_inner(future, Some(role), None),
        _ if CURRENT.is_set() => crate::spawn(future),
        _ => panic!("{NO_CONTEXT}"),
    }
}

/// tokio's `task::spawn_blocking`: [`Handle::spawn_blocking`] on the current compat runtime;
/// on a plain monoio runtime, [`crate::spawn_blocking`].
///
/// # Panics
/// Outside any runtime.
#[track_caller]
pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    match Handle::try_current() {
        Ok(h) => h.spawn_blocking(f),
        Err(_) if CURRENT.is_set() => crate::spawn_blocking(f),
        Err(e) => panic!("{e}"),
    }
}

/// Whether this thread is driving a runtime right now: a worker, or inside any `block_on` (compat
/// or native). tokio's blocking calls (`blocking_recv`, `blocking_lock`, …) and `block_on` panic
/// then, because blocking would stall the tasks of that ring. `spawn_blocking` threads and threads
/// that only [`Handle::enter`]ed a runtime are not driving one, nor is a thread inside
/// [`block_in_place`](crate::task::block_in_place) (as in tokio).
pub fn is_driving_runtime() -> bool {
    CURRENT.is_set() && !crate::task::in_block_in_place()
}

/// The timer wheel for a timer created on this thread when it runs no ring: the one of the compat
/// runtime entered here (see `Shared::timer`), if any.
pub(crate) fn entered_timer() -> Option<crate::time::driver::Handle> {
    CONTEXT
        .try_with(|c| {
            c.borrow()
                .as_ref()
                .and_then(|(h, _)| h.inner.timer.get().cloned())
        })
        .ok()
        .flatten()
}

/// tokio's `runtime::worker_index`: `Some(i)` on worker `i` of a multi-thread runtime, `Some(0)`
/// inside `block_on` of a current-thread runtime (where its tasks run), `None` elsewhere (outside a
/// runtime, a multi-thread runtime's `block_on`, `spawn_blocking` threads, inside
/// [`block_in_place`](crate::task::block_in_place)).
///
/// Unlike tokio, every concurrent `block_on` of a current-thread runtime (including
/// `Handle::block_on`) reports `Some(0)`: each drives its own ring, there is no single core to own.
pub fn worker_index() -> Option<usize> {
    if crate::task::in_block_in_place() {
        return None;
    }
    CONTEXT
        .try_with(|c| match &*c.borrow() {
            Some((_, Role::Worker(i))) => Some(*i),
            Some((h, Role::BlockOn)) if matches!(h.inner.kind, Kind::Current { .. }) => Some(0),
            _ => None,
        })
        .ok()
        .flatten()
}

// ===== runtime =====

/// tokio's `runtime::Runtime`: `Send + Sync`. Dropping it shuts it down (see the
/// [module docs](self)) and waits for the worker threads.
pub struct Runtime {
    handle: Handle,
    launched: Option<Launched<()>>,
    /// `shutdown` ran (`closed` may also be set by a native shutdown, which joins nothing).
    shut_down: bool,
}

impl fmt::Debug for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Runtime")
            .field("flavor", &self.handle.inner.flavor)
            .finish_non_exhaustive()
    }
}

impl Runtime {
    /// A multi-thread runtime with the default settings.
    pub fn new() -> io::Result<Runtime> {
        Builder::new_multi_thread().enable_all().build()
    }

    /// The runtime's handle.
    pub fn handle(&self) -> &Handle {
        &self.handle
    }

    /// [`Handle::spawn`].
    #[track_caller]
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }

    /// [`Handle::spawn_blocking`].
    pub fn spawn_blocking<F, R>(&self, f: F) -> JoinHandle<R>
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        self.handle.spawn_blocking(f)
    }

    /// [`Handle::block_on`].
    #[track_caller]
    pub fn block_on<F: Future>(&self, future: F) -> F::Output {
        self.handle.block_on(future)
    }

    /// [`Handle::enter`].
    pub fn enter(&self) -> EnterGuard<'_> {
        self.handle.enter()
    }

    /// Shut down and wait at most `duration` for the worker threads and the blocking pool;
    /// threads still running after that are detached.
    pub fn shutdown_timeout(mut self, duration: Duration) {
        let deadline = Instant::now().checked_add(duration);
        self.shutdown(Some(deadline.unwrap_or_else(far_future)));
    }

    /// Shut down without waiting for the worker threads.
    pub fn shutdown_background(mut self) {
        self.shutdown(Some(Instant::now()));
    }

    /// `deadline`: `None` waits for the workers (not for the blocking pool).
    fn shutdown(&mut self, deadline: Option<Instant>) {
        if std::mem::replace(&mut self.shut_down, true) {
            return;
        }
        let inner = self.handle.inner.clone();
        inner.closed.store(true, Ordering::Release);
        match &inner.kind {
            Kind::Multi { workers, .. } => {
                // `closed` is visible to a worker that saw this shutdown (`stopping()`).
                if let Some(w) = workers.get() {
                    w.shutdown();
                }
            }
            Kind::Current { inject } => {
                let (queued, running) = {
                    let mut inj = lock(inject);
                    let running: Vec<Waker> = inj.wakers.iter().map(|(_, w)| w.clone()).collect();
                    (std::mem::take(&mut inj.tasks), running)
                };
                // Cancelled: their `JoinHandle`s resolve. Their futures drop with the runtime
                // entered, as tokio's do (`Handle::try_current` works in a `Drop`).
                let _ctx = enter_for_drop(&self.handle, Role::Entered);
                drop(queued);
                // Every running `block_on` (any thread) aborts its tasks at its next poll.
                for w in running {
                    w.wake();
                }
            }
        }
        sweep_this_thread(&inner);
        if let Some(launched) = self.launched.take() {
            if matches!(self.handle.role(), Some(Role::Worker(_))) {
                // Waiting for the workers here would wait for this thread: detach.
                drop(launched);
            } else {
                match deadline {
                    None => {
                        let _ = launched.join();
                    }
                    Some(d) => {
                        if launched.wait_until(d) {
                            let _ = launched.join();
                        }
                    }
                }
                // The workers' control channels are closed now: this thread's cached senders
                // into them (from `block_on`, `spawn` and the shutdown above) hold the channels
                // and their arenas until it sends into another channel or exits otherwise.
                crate::driver::drop_dead_senders();
            }
        }
        // A drop gives the pool a short grace to stop its idle threads (so `on_thread_stop` has
        // run for them when it returns, as tokio's does); a closure still running is detached.
        let wait = match deadline {
            Some(d) => d.saturating_duration_since(Instant::now()),
            None => BLOCKING_GRACE,
        };
        let pool = lock(&inner.pool).clone();
        pool.shutdown_timeout(wait);
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.shutdown(None);
    }
}

fn far_future() -> Instant {
    Instant::now() + Duration::from_secs(86400 * 365 * 30)
}

/// The runtime entered while a shutdown drops its tasks' futures; `None` inside a runtime or when
/// this thread's locals are gone already (a runtime dropped by a TLS destructor).
fn enter_for_drop(handle: &Handle, role: Role) -> Option<ContextGuard> {
    let usable =
        !CURRENT.is_set() && CONTEXT.try_with(|_| ()).is_ok() && DEPTH.try_with(|_| ()).is_ok();
    usable.then(|| ContextGuard::set(handle.clone(), role))
}

/// Drop this thread's `block_on` ring of `inner` (closed). A current-thread runtime's tasks on
/// it are cancelled first, which needs a `block_on` of the ring: not possible inside another
/// runtime, where they are only dropped with the ring.
fn sweep_this_thread(inner: &Arc<Shared>) {
    let entry = RINGS.try_with(|r| {
        let mut r = r.borrow_mut();
        r.iter()
            .position(|e| std::ptr::eq(e.shared.as_ptr(), Arc::as_ptr(inner)))
            .map(|i| r.swap_remove(i))
    });
    if let Ok(Some(entry)) = entry {
        // The aborted tasks drop with the runtime entered (see `Runtime::shutdown`).
        let _ctx = enter_for_drop(
            &Handle {
                inner: inner.clone(),
            },
            Role::BlockOn,
        );
        entry.sweep();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn loads(v: &[usize]) -> Vec<Arc<Load>> {
        v.iter()
            .map(|&l| Arc::new(Load(AtomicUsize::new(l))))
            .collect()
    }

    #[test]
    fn place_least_loaded() {
        assert_eq!(place(&loads(&[5, 2, 7]), None), 1);
        assert_eq!(place(&loads(&[3]), None), 0);
    }

    #[test]
    fn place_rotates_ties() {
        let l = loads(&[0, 0, 0, 0]);
        let mut seen = [0; 4];
        for _ in 0..8 {
            seen[place(&l, None)] += 1;
        }
        assert_eq!(seen, [2, 2, 2, 2]);
    }

    #[test]
    fn place_keeps_local_within_slack() {
        // min 8: local kept up to 8 + 1 + LOCAL_SLACK.
        assert_eq!(place(&loads(&[8, 8 + 1 + LOCAL_SLACK, 9]), Some(1)), 1);
        assert_eq!(place(&loads(&[8, 8 + 2 + LOCAL_SLACK, 9]), Some(1)), 0);
        assert_eq!(place(&loads(&[0, 0]), Some(1)), 1);
    }
}
