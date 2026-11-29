//! The blocking pool: worker threads over a [`JobQueue`], woken with tokio's searching protocol
//! (see [`super::idle`]), growing on demand up to `max_threads` and shrinking after `keep_alive`.
//!
//! Wake protocol (tokio's, `multi_thread/{idle,worker}.rs`):
//! - A producer pushes, then issues a `SeqCst` fence and loads the state (relaxed). If nobody
//!   searches and someone sleeps, it takes the most recently parked worker off the sleeper list
//!   (LIFO: warm caches; the oldest ones time out) and unparks it, counting it as unparked and
//!   searching. The producer writes nothing shared beyond its own lane, so producers on different
//!   runtimes do not bounce the state word's cache line between them (`adaptif-gatotkaca-utils`
//!   0.17's recommended handshake for `GkTreiberMpmc`; a `SeqCst` read-modify-write there measured
//!   15 to 25% slower with 2 or 4 producers).
//! - A worker with nothing to do becomes a searcher (at most about half the workers search),
//!   scans, and parks: under the sleeper lock it leaves the unparked (and searching) count and
//!   joins the list. The last searcher to park re-checks the queue and wakes a worker if a job
//!   slipped in. A searcher that finds a job leaves the searching count; if it was the last one
//!   and more jobs are queued, it wakes the next worker.
//! - Both sides order themselves with `SeqCst` fences: the worker changes the state word with a
//!   read-modify-write, then fences before it looks at the queue again (`has_work_after_fence`).
//!   Whichever fence comes first, the load after the other one sees the write before the first:
//!   either the producer sees one fewer searcher or unparked worker (and wakes one), or the
//!   worker's re-check sees the job. Every change that takes the searching count to 0 is
//!   followed by such a re-check (parking, finding work, a failed thread start), so a job a
//!   producer left to the searchers is never stranded.
//!
//! Growth (no thread is ever started on a producer's thread): a searcher that finds a job while no
//! worker sleeps starts one more (counted as searching until it parks or finds work). So while the
//! pool is below `max_threads`, a producer always finds a sleeper or a searcher. Shrinking: a worker
//! that slept `keep_alive` exits if the pool is above `core_threads` and another worker sleeps.
//!
//! Shutdown: the shutdown bit lives in the state word, so the producer's load after a push also
//! tells it the pool is gone (it then cancels what it pushed). Workers wake, fence, drain every
//! lane (running mandatory jobs, dropping the others) and exit: a push whose producer did not see
//! the bit fenced before the bit was set, so the drain after the worker's fence finds the job.

use std::{
    io,
    marker::PhantomData,
    panic::{catch_unwind, AssertUnwindSafe},
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
    time::{Duration, Instant},
};

use adaptif_gatotkaca_utils::crossbeam_utils::CachePadded;

use super::{
    idle::{State, LIVE_ONE, SEARCH_ONE, SHUTDOWN, UNPARK_ONE},
    queue::{JobQueue, Pop},
    sync::{
        fence, lock, spin_hint, thread, Arc, AtomicBool, AtomicU64, AtomicUsize, Mutex, Parker,
        Unparker,
    },
};

/// A unit of work the pool runs. Dropping it without running it cancels it.
pub(crate) trait Job: Send + 'static {
    fn run(self);
    /// Run even when it is still queued at shutdown.
    fn is_mandatory(&self) -> bool;
}

pub(crate) struct Config {
    pub(crate) core_threads: usize,
    pub(crate) max_threads: usize,
    /// `None`: workers never time out.
    pub(crate) keep_alive: Option<Duration>,
    /// How long a searcher keeps scanning before it parks.
    pub(crate) spin: Duration,
    pub(crate) thread_name: String,
    pub(crate) stack_size: Option<usize>,
    /// Run on each worker thread when it starts, and when it exits.
    pub(crate) on_start: Option<crate::runtime::Hook>,
    pub(crate) on_stop: Option<crate::runtime::Hook>,
}

struct Sleeper {
    unparker: Unparker,
    /// Set (under the sleeper lock) by whoever takes this worker off the list.
    notified: AtomicBool,
}

struct Threads {
    handles: Vec<(usize, thread::JoinHandle<()>)>,
    next_id: usize,
    /// Thread waiting in `shutdown` for the last worker to exit.
    waiter: Option<Unparker>,
}

pub(crate) struct Shared<J, Q> {
    state: CachePadded<AtomicU64>,
    queue: Q,
    /// Parked workers, the most recently parked last.
    sleepers: Mutex<Vec<Arc<Sleeper>>>,
    threads: Mutex<Threads>,
    /// Producer handles alive; the last one to drop shuts the pool down.
    handles: AtomicUsize,
    /// A parked worker polls for work only polling reaches (see `JobQueue::poll_interval`).
    poller: AtomicBool,
    config: Config,
    _job: PhantomData<fn(J)>,
}

enum Parked {
    Woken,
    Shutdown,
    Exit,
}

struct Worker {
    searching: bool,
    rng: u32,
}

impl Worker {
    /// xorshift: where a scan starts, so workers spread over the lanes.
    #[inline]
    fn next_start(&mut self) -> usize {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        self.rng = x;
        x as usize
    }
}

#[cfg(not(loom))]
thread_local! {
    static IN_WORKER: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

impl<J: Job, Q: JobQueue<J>> Shared<J, Q> {
    /// Start a pool with `core_threads` workers (at least one).
    pub(crate) fn start(queue: Q, config: Config) -> io::Result<PoolHandle<J, Q>> {
        let core = config.core_threads.max(1);
        let shared = Arc::new(Shared {
            state: CachePadded::new(AtomicU64::new(0)),
            queue,
            sleepers: Mutex::new(Vec::new()),
            threads: Mutex::new(Threads {
                handles: Vec::new(),
                next_id: 0,
                waiter: None,
            }),
            handles: AtomicUsize::new(1),
            poller: AtomicBool::new(false),
            config,
            _job: PhantomData,
        });
        for _ in 0..core {
            if let Err(e) = Self::spawn_worker(&shared) {
                shared.begin_shutdown();
                return Err(e);
            }
        }
        Ok(PoolHandle {
            shared,
            lane: std::cell::OnceCell::new(),
        })
    }

    #[inline]
    fn state(&self) -> State {
        State(self.state.load(SeqCst))
    }

    // ===== producer side =====

    /// The state as a producer sees it right after publishing work: a `SeqCst` fence, then a
    /// relaxed load. Pairs with the fence in [`has_work_after_fence`](Self::has_work_after_fence)
    /// (and before the shutdown drain): see the module docs.
    #[inline]
    fn state_after_publish(&self) -> State {
        fence(SeqCst);
        State(self.state.load(Relaxed))
    }

    /// After a push to `lane`: wake a worker if needed, or cancel the lane if the pool shut down.
    #[inline]
    fn after_push(&self, lane: &Q::Lane) {
        let state = self.state_after_publish();
        if state.is_shutdown() {
            // Workers may be gone already: cancel what this producer queued.
            // Safety: called by the lane's producer, from `PoolHandle::schedule`.
            unsafe { self.queue.drain_lane(lane, &mut |job| drop_job(job)) };
        } else if state.should_wake() {
            self.wake_sleeper();
        }
    }

    /// Wake a worker if nobody searches and someone sleeps.
    fn notify_one(&self) {
        if self.state_after_publish().should_wake() {
            self.wake_sleeper();
        }
    }

    fn wake_sleeper(&self) {
        let sleeper = {
            let mut sleepers = lock(&self.sleepers);
            // Re-check under the lock (another producer may have woken one already).
            if !self.state().should_wake() {
                return;
            }
            let Some(sleeper) = sleepers.pop() else {
                return;
            };
            // It wakes as an unparked searcher.
            self.state.fetch_add(UNPARK_ONE + SEARCH_ONE, SeqCst);
            // A swap, not a store: every write to the flag is then one read-modify-write chain
            // (the same on hardware; loom orders a plain store against a concurrent swap only
            // partially and would see the worker's earlier `swap(false)` land after it).
            sleeper.notified.swap(true, Release);
            sleeper
        };
        sleeper.unparker.unpark();
    }

    // ===== worker side =====

    /// A worker's re-check of the queue after it changed the state word (left the searching or
    /// unparked count): the fence pairs with the producer's in
    /// [`state_after_publish`](Self::state_after_publish), so a job whose producer saw the old
    /// state (and woke nobody) is seen here.
    #[inline]
    fn has_work_after_fence(&self) -> bool {
        fence(SeqCst);
        self.queue.has_work()
    }

    // ===== threads =====

    /// Start one more worker, unless at `max_threads` or shutting down (`Ok(false)`).
    fn spawn_worker(this: &Arc<Self>) -> io::Result<bool> {
        // Count it first, as live, unparked and searching: producers rely on it to find the job.
        let mut cur = this.state.load(Relaxed);
        loop {
            let s = State(cur);
            if s.is_shutdown() || s.live() >= this.config.max_threads {
                return Ok(false);
            }
            let next = cur + LIVE_ONE + UNPARK_ONE + SEARCH_ONE;
            match this.state.compare_exchange_weak(cur, next, SeqCst, Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
        let mut threads = lock(&this.threads);
        let id = threads.next_id;
        threads.next_id += 1;
        let mut builder =
            thread::Builder::new().name(format!("{}-{}", this.config.thread_name, id));
        if let Some(size) = this.config.stack_size {
            builder = builder.stack_size(size);
        }
        let shared = this.clone();
        match builder.spawn(move || Self::run_worker(shared, id)) {
            Ok(handle) => {
                threads.handles.push((id, handle));
                Ok(true)
            }
            Err(e) => {
                drop(threads);
                let prev = State(
                    this.state
                        .fetch_sub(LIVE_ONE + UNPARK_ONE + SEARCH_ONE, SeqCst),
                );
                // We counted as a searcher: if we were the last, a job may wait for nobody.
                if prev.searching() == 1 && this.has_work_after_fence() {
                    this.notify_one();
                }
                Err(e)
            }
        }
    }

    fn run_worker(this: Arc<Self>, id: usize) {
        #[cfg(not(loom))]
        IN_WORKER.with(|w| w.set(true));
        if let Some(f) = &this.config.on_start {
            f();
        }
        // `on_stop` on every way out, a panic included.
        struct OnStop<'a>(&'a Option<crate::runtime::Hook>);
        impl Drop for OnStop<'_> {
            fn drop(&mut self) {
                if let Some(f) = self.0 {
                    f();
                }
            }
        }
        let shared = this.clone();
        let _on_stop = OnStop(&shared.config.on_stop);
        let parker = Parker::new();
        let sleeper = Arc::new(Sleeper {
            unparker: parker.unparker(),
            notified: AtomicBool::new(false),
        });
        let mut w = Worker {
            searching: true,
            rng: (id as u32).wrapping_mul(0x9e37_79b9) | 1,
        };
        loop {
            if this.state().is_shutdown() {
                this.drain();
                this.exit(id, Some(w.searching));
                return;
            }
            if let Some(batch) = this.next_batch(&mut w) {
                Self::run_batch(&this, batch, &mut w);
                continue;
            }
            if !w.searching {
                w.searching = this.try_start_searching();
                if w.searching {
                    // A push between the scan above and now may have relied on us searching.
                    if let Some(batch) = this.next_batch(&mut w) {
                        Self::run_batch(&this, batch, &mut w);
                        continue;
                    }
                }
            }
            if w.searching && !this.config.spin.is_zero() {
                if let Some(batch) = this.spin_for_batch(&mut w) {
                    Self::run_batch(&this, batch, &mut w);
                    continue;
                }
            }
            match this.park(&parker, &sleeper, &mut w) {
                Parked::Woken | Parked::Shutdown => {}
                Parked::Exit => {
                    this.exit(id, None);
                    return;
                }
            }
        }
    }

    /// Work from any lane, or `None` when there is none.
    fn next_batch(&self, w: &mut Worker) -> Option<Q::Batch<'_>> {
        loop {
            match self.queue.pop(w.next_start()) {
                Pop::Taken(batch) => return Some(batch),
                Pop::Empty => return None,
                Pop::Busy => spin_hint(),
            }
        }
    }

    fn spin_for_batch(&self, w: &mut Worker) -> Option<Q::Batch<'_>> {
        let deadline = Instant::now() + self.config.spin;
        loop {
            spin_hint();
            if let Some(batch) = self.next_batch(w) {
                return Some(batch);
            }
            if Instant::now() >= deadline || self.state().is_shutdown() {
                return None;
            }
        }
    }

    /// Tokio: at most about half the workers search at once.
    fn try_start_searching(&self) -> bool {
        let s = self.state();
        if 2 * s.searching() >= s.live() {
            return false;
        }
        self.state.fetch_add(SEARCH_ONE, SeqCst);
        true
    }

    fn run_batch(this: &Arc<Self>, batch: Q::Batch<'_>, w: &mut Worker) {
        if w.searching {
            w.searching = false;
            let prev = State(this.state.fetch_sub(SEARCH_ONE, SeqCst));
            let now = State(prev.0 - SEARCH_ONE);
            // Nobody sleeps: start a worker, so the next job has someone to wake.
            if now.sleeping() == 0 && now.live() < this.config.max_threads {
                let _ = Self::spawn_worker(this);
            }
            // The last searcher found work; producers that pushed while it searched did not wake
            // anyone, so hand over to the next worker if work is left (in a lane, or in a chain
            // only a polling worker would reach).
            if prev.searching() == 1
                && (this.has_work_after_fence() || this.queue.poll_interval().is_some())
            {
                this.notify_one();
            }
        } else if Q::shares(&batch) && !this.poller.load(Acquire) {
            // We published the rest of a chain and may block in its first job: make sure an idle
            // worker polls for it (the woken one finds nothing yet and parks as the poller).
            this.notify_one();
        }
        for job in batch {
            // `BlockingTask` catches the closure's panic; this guards the rest (and the counts).
            let _ = catch_unwind(AssertUnwindSafe(move || job.run()));
            // At shutdown, drop the batch (its rest stays queued) and drain with the others.
            if this.state().is_shutdown() {
                break;
            }
        }
    }

    fn park(&self, parker: &Parker, sleeper: &Arc<Sleeper>, w: &mut Worker) -> Parked {
        let was_last_searcher = {
            let mut sleepers = lock(&self.sleepers);
            // `begin_shutdown` sets the bit before it takes this lock to wake every sleeper:
            // either we see the bit here, or it sees us on the list.
            if self.state().is_shutdown() {
                return Parked::Shutdown;
            }
            let dec = UNPARK_ONE + if w.searching { SEARCH_ONE } else { 0 };
            let prev = State(self.state.fetch_sub(dec, SeqCst));
            sleepers.push(sleeper.clone());
            w.searching && prev.searching() == 1
        };
        w.searching = false;
        // A job pushed while we searched did not wake anyone (we were searching): look again.
        if was_last_searcher && self.has_work_after_fence() {
            self.notify_one();
        }

        // Work that only a polling worker reaches (a shared chain whose owner may be blocked):
        // one parked worker, the poller, looks again every `poll` while there is any.
        let poll = self.queue.poll_interval();
        let poller = poll.is_some()
            && self
                .poller
                .compare_exchange(false, true, AcqRel, Relaxed)
                .is_ok();
        let timed = self.config.keep_alive.is_some() || poller;
        let start = timed.then(Instant::now);
        let mut keep_deadline = self.config.keep_alive.zip(start).map(|(d, t)| t + d);
        let poll_deadline = if poller {
            poll.zip(start).map(|(d, t)| t + d)
        } else {
            None
        };
        let parked = loop {
            if sleeper.notified.swap(false, Acquire) {
                // The waker counted us as unparked and searching.
                w.searching = true;
                break Parked::Woken;
            }
            let now = timed.then(Instant::now);
            if let (Some(now), Some(d)) = (now, poll_deadline) {
                if now >= d {
                    // Time to look: leave the list as an unparked searcher, as if woken.
                    let mut sleepers = lock(&self.sleepers);
                    if sleeper.notified.load(Acquire) {
                        continue;
                    }
                    if let Some(i) = sleepers.iter().position(|x| Arc::ptr_eq(x, sleeper)) {
                        sleepers.remove(i);
                    }
                    self.state.fetch_add(UNPARK_ONE + SEARCH_ONE, SeqCst);
                    w.searching = true;
                    break Parked::Woken;
                }
            }
            if let (Some(now), Some(d)) = (now, keep_deadline) {
                if now >= d {
                    // Slept `keep_alive` without a wake: exit if the pool can spare us.
                    let mut sleepers = lock(&self.sleepers);
                    if sleeper.notified.load(Acquire) {
                        continue;
                    }
                    let s = self.state();
                    if !s.is_shutdown() && s.live() > self.config.core_threads && sleepers.len() > 1
                    {
                        if let Some(i) = sleepers.iter().position(|x| Arc::ptr_eq(x, sleeper)) {
                            sleepers.remove(i);
                        }
                        self.state.fetch_sub(LIVE_ONE, SeqCst);
                        break Parked::Exit;
                    }
                    drop(sleepers);
                    keep_deadline = self.config.keep_alive.map(|k| now + k);
                    continue;
                }
            }
            let timeout = [keep_deadline, poll_deadline]
                .into_iter()
                .flatten()
                .min()
                .zip(now)
                .map(|(d, now)| d.saturating_duration_since(now));
            parker.park(timeout);
        };
        if poller {
            self.poller.store(false, Release);
        }
        parked
    }

    /// At shutdown (the bit seen): take every queued job, running the mandatory ones.
    fn drain(&self) {
        // Pairs with the producers' fence: a push whose producer did not see the shutdown bit
        // fenced before the bit was set, so its job is visible after this fence.
        fence(SeqCst);
        self.queue.drain_all(&mut |job: J| {
            if job.is_mandatory() {
                let _ = catch_unwind(AssertUnwindSafe(move || job.run()));
            } else {
                drop_job(job);
            }
        });
    }

    /// A worker leaves. `searching`: `Some` for an unparked worker (shutdown), `None` for a
    /// sleeper whose count was already removed (keep-alive).
    fn exit(&self, id: usize, searching: Option<bool>) {
        let last = match searching {
            Some(searching) => {
                let dec = LIVE_ONE + UNPARK_ONE + if searching { SEARCH_ONE } else { 0 };
                State(self.state.fetch_sub(dec, SeqCst)).live() == 1
            }
            None => false,
        };
        let mut threads = lock(&self.threads);
        if searching.is_none() {
            // Not shutting down: nobody will join us.
            threads.handles.retain(|(i, _)| *i != id);
        }
        if last {
            if let Some(waiter) = threads.waiter.take() {
                waiter.unpark();
            }
        }
    }

    // ===== shutdown =====

    /// Flag the shutdown and wake every sleeper. `false` if it had begun already.
    pub(crate) fn begin_shutdown(&self) -> bool {
        if self.state.fetch_or(SHUTDOWN, SeqCst) & SHUTDOWN != 0 {
            return false;
        }
        let woken = {
            let mut sleepers = lock(&self.sleepers);
            let n = sleepers.len() as u64;
            if n > 0 {
                self.state.fetch_add(n * (UNPARK_ONE + SEARCH_ONE), SeqCst);
            }
            for s in sleepers.iter() {
                s.notified.swap(true, Release);
            }
            std::mem::take(&mut *sleepers)
        };
        for s in woken {
            s.unparker.unpark();
        }
        true
    }

    /// Shut down and wait for the workers (running jobs finish, mandatory queued jobs run, the
    /// others are cancelled). `None` waits as long as it takes. `false` if the timeout elapsed
    /// first, or if called from a worker (which cannot wait for itself).
    pub(crate) fn shutdown(&self, timeout: Option<Duration>) -> bool {
        self.begin_shutdown();
        #[cfg(not(loom))]
        if IN_WORKER.with(|w| w.get()) {
            return false;
        }
        let deadline = timeout.map(|d| Instant::now() + d);
        let parker = Parker::new();
        lock(&self.threads).waiter = Some(parker.unparker());
        loop {
            if self.state().live() == 0 {
                break;
            }
            match deadline {
                None => parker.park(None),
                Some(d) => {
                    let now = Instant::now();
                    if now >= d {
                        lock(&self.threads).waiter = None;
                        return false;
                    }
                    parker.park(Some(d - now));
                }
            }
        }
        let handles = {
            let mut threads = lock(&self.threads);
            threads.waiter = None;
            std::mem::take(&mut threads.handles)
        };
        for (_, handle) in handles {
            let _ = handle.join();
        }
        true
    }

    pub(crate) fn snapshot(&self) -> (State, usize) {
        (self.state(), self.queue.len())
    }
}

/// Cancel a job (its `Drop` reports the cancellation); a panic there must not take the worker.
fn drop_job<J>(job: J) {
    let _ = catch_unwind(AssertUnwindSafe(move || drop(job)));
}

// ===== producer handle =====

/// A producer's handle: pushes to its own lane (registered on first use). Cloning gives a new
/// handle with its own lane. When the last handle drops, the pool shuts down (without waiting).
pub(crate) struct PoolHandle<J: Job, Q: JobQueue<J>> {
    // Dropped before `shared`: a lane may point into the queue.
    lane: std::cell::OnceCell<Q::Lane>,
    shared: Arc<Shared<J, Q>>,
}

impl<J: Job, Q: JobQueue<J>> PoolHandle<J, Q> {
    #[inline]
    pub(crate) fn schedule(&self, job: J) {
        let shared = &*self.shared;
        let lane = self.lane.get_or_init(|| shared.queue.register());
        // Safety: the lane belongs to this handle, which is `!Sync`.
        unsafe { shared.queue.push(lane, job) };
        shared.after_push(lane);
    }

    pub(crate) fn shared(&self) -> &Shared<J, Q> {
        &self.shared
    }
}

impl<J: Job, Q: JobQueue<J>> Clone for PoolHandle<J, Q> {
    fn clone(&self) -> Self {
        self.shared.handles.fetch_add(1, Relaxed);
        Self {
            shared: self.shared.clone(),
            lane: std::cell::OnceCell::new(),
        }
    }
}

impl<J: Job, Q: JobQueue<J>> Drop for PoolHandle<J, Q> {
    fn drop(&mut self) {
        if let Some(lane) = self.lane.get() {
            self.shared.queue.release(lane);
        }
        if self.shared.handles.fetch_sub(1, AcqRel) == 1 {
            self.shared.begin_shutdown();
        }
    }
}
