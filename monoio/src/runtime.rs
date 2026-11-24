use std::future::Future;

use crate::{
    driver::Driver,
    scheduler::{LocalScheduler, TaskQueue},
    task::{
        new_task,
        waker_fn::{dummy_waker, poll_pending, set_poll, should_poll},
        JoinHandle, OwnedTasks, Task,
    },
    time::driver::Handle as TimeHandle,
};

#[cfg(feature = "sync")]
thread_local! {
    pub(crate) static DEFAULT_CTX: Context = Context {
        thread_id: crate::utils::thread_id::DEFAULT_THREAD_ID,
        remote_targets: Default::default(),
        tasks: Default::default(),
        owned: Default::default(),
        time_handle: None,
        blocking_handle: crate::blocking::BlockingHandle::Empty(crate::blocking::BlockingStrategy::Panic),
        task_budget: None,
        coop_budget: None,
        lifo_slot: false,
        small_io_max: 0,
        park_hooks: ParkHooks::NONE,
        #[cfg(feature = "metrics")]
        stats: Default::default(),
    };
}

/// A hook run on a runtime thread, see `RuntimeBuilder::on_thread_park`.
pub(crate) type Hook = std::sync::Arc<dyn Fn() + Send + Sync>;

/// `RuntimeBuilder::{on_thread_park, on_thread_unpark}`.
#[derive(Clone, Default)]
pub(crate) struct ParkHooks {
    pub(crate) on_park: Option<Hook>,
    pub(crate) on_unpark: Option<Hook>,
}

impl ParkHooks {
    pub(crate) const NONE: Self = Self {
        on_park: None,
        on_unpark: None,
    };
}

scoped_thread_local!(pub(crate) static CURRENT: Context);

pub(crate) struct Context {
    /// Local run queue
    pub(crate) tasks: TaskQueue,

    /// Every unfinished task of this runtime, shut down when the runtime is dropped.
    pub(crate) owned: OwnedTasks<LocalScheduler>,

    /// Thread id(not the kernel thread id but a generated unique number)
    pub(crate) thread_id: usize,

    /// Remote-waker queues and unpark handles of other runtimes this thread woke tasks of.
    #[cfg(feature = "sync")]
    pub(crate) remote_targets: std::cell::RefCell<RemoteTargets>,

    /// Time Handle
    pub(crate) time_handle: Option<TimeHandle>,

    /// Blocking Handle
    #[cfg(feature = "sync")]
    pub(crate) blocking_handle: crate::blocking::BlockingHandle,

    /// Tasks run before the driver is checked again; `None`: about twice the queue length.
    pub(crate) task_budget: Option<usize>,

    /// Per-poll coop budget of each task, see `RuntimeBuilder::coop_budget`.
    pub(crate) coop_budget: Option<u32>,

    /// Run a task woken by the running task right after it, see `RuntimeBuilder::lifo_slot`.
    pub(crate) lifo_slot: bool,

    /// Tasks woken by a completion below this many bytes run first, see
    /// `RuntimeBuilder::small_io_priority` (0: off).
    pub(crate) small_io_max: u32,

    /// `RuntimeBuilder::{on_thread_park, on_thread_unpark}`.
    pub(crate) park_hooks: ParkHooks,

    /// Scheduler counters, see [`crate::RuntimeStats`].
    #[cfg(feature = "metrics")]
    pub(crate) stats: crate::runtime_stats::StatsCell,
}

impl Drop for Context {
    fn drop(&mut self) {
        // The runtime's queued notifications (dropped after its driver drained, see `Runtime`).
        // Its tasks were shut down by `Runtime`'s drop, so these only drop references; any task
        // still bound (a runtime whose drop could not enter it) is shut down here. Drops may wake
        // other tasks of this runtime (an fd's `close()` waiter, a buffer waiter), with no
        // runtime left to schedule them on: those wakes are dropped, as in the driver's drain.
        let tasks = std::mem::take(&mut self.tasks);
        crate::task::drop_wakes_of(self.thread_id, || {
            self.shutdown_tasks();
            drop(tasks)
        });
    }
}

impl Context {
    /// Make `task` (new, never polled, owned by this runtime) a task of this runtime and queue
    /// its first run. If the runtime is shutting down, the task is cancelled at once instead
    /// (its future dropped here, its `JoinHandle` resolving to a cancelled `JoinError`).
    pub(crate) fn bind(&self, task: Task<LocalScheduler>) {
        if self.owned.bind(&task) {
            self.tasks.push(task);
        } else {
            task.cancel_unpolled();
        }
    }

    /// [`bind`](Self::bind) for a task spawned from another thread (a compat multi-thread
    /// worker's control channel): its first run is queued on the inject queue, which the
    /// runtime interleaves with the local tasks as tokio's workers do with their global queue.
    #[cfg(feature = "sync")]
    pub(crate) fn bind_remote(&self, task: Task<LocalScheduler>) {
        if self.owned.bind(&task) {
            self.tasks.push_inject(task);
        } else {
            task.cancel_unpolled();
        }
    }

    /// Shut down every task of this runtime (the runtime is dropped): their futures are dropped
    /// here, on the owner thread, and their `JoinHandle`s resolve to a cancelled `JoinError`.
    /// Tasks spawned meanwhile (by a future's drop) are cancelled as they are bound.
    pub(crate) fn shutdown_tasks(&self) {
        self.owned.close();
        // One at a time: if a shutdown panics (a drop outside its catch), the tasks not reached
        // stay in the list, and `Context`'s drop shuts them down, here on the owner thread.
        while let Some(task) = self.owned.pop() {
            task.shutdown();
        }
    }

    #[cfg(feature = "sync")]
    pub(crate) fn new(blocking_handle: crate::blocking::BlockingHandle) -> Self {
        let thread_id = crate::builder::BUILD_THREAD_ID.with(|id| *id);

        Self {
            thread_id,
            remote_targets: Default::default(),
            tasks: TaskQueue::default(),
            owned: Default::default(),
            time_handle: None,
            blocking_handle,
            task_budget: None,
            coop_budget: None,
            lifo_slot: false,
            small_io_max: 0,
            park_hooks: ParkHooks::NONE,
            #[cfg(feature = "metrics")]
            stats: Default::default(),
        }
    }

    #[cfg(not(feature = "sync"))]
    pub(crate) fn new() -> Self {
        let thread_id = crate::builder::BUILD_THREAD_ID.with(|id| *id);

        Self {
            thread_id,
            tasks: TaskQueue::default(),
            owned: Default::default(),
            time_handle: None,
            task_budget: None,
            coop_budget: None,
            lifo_slot: false,
            small_io_max: 0,
            park_hooks: ParkHooks::NONE,
            #[cfg(feature = "metrics")]
            stats: Default::default(),
        }
    }

    /// Hand `waker` (of a task owned by runtime `id`) to its runtime and wake it if it sleeps.
    /// The waker is dropped if that runtime is gone.
    #[cfg(feature = "sync")]
    pub(crate) fn remote_wake(&self, id: usize, mut waker: std::task::Waker) {
        use adaptif_gatotkaca_utils::GkTrySendError;
        // A runtime was dropped since the last sweep (one relaxed load otherwise).
        if self
            .remote_targets
            .borrow()
            .stale(crate::driver::thread::waker_registry())
        {
            self.sweep_remote_targets(false);
        }
        let mut targets = self.remote_targets.borrow_mut();
        let Some(target) = targets.get_or_insert_with(id, || RemoteTarget::new(id)) else {
            return;
        };
        loop {
            match target.sender.try_send(waker) {
                Ok(()) => break,
                // The waker arena could not map more memory: back off rather than lose a
                // wakeup.
                Err(GkTrySendError::Full(w)) => {
                    waker = w;
                    std::thread::yield_now();
                }
                // The runtime is gone (its driver dropped the receiver).
                Err(GkTrySendError::Closed(w)) => {
                    let target = targets.evict(id);
                    // Drop the waker and the target only after the borrow ends: dropping a task
                    // may wake, and so may the sender's drop (it drops the wakers it still
                    // queued, its receiver being gone).
                    drop(targets);
                    drop(target);
                    drop(w);
                    return;
                }
            }
        }
        // No fence or unpark here: the send itself wakes the driver if it published its waker
        // (see `DriverWaker`).
    }

    /// Drop the remote targets of runtimes dropped since the last sweep (#1462): their senders
    /// and arena handles would otherwise keep each dead runtime's waker arena mapped until this
    /// thread wakes that id again, which it never does. `true` if any was dropped. `wait`:
    /// wait for the registry's lock (a park); a wake does not (`TargetCache::sweep`).
    ///
    /// A target is dropped only once its runtime's id left the registry, which its driver does
    /// when it drops, and ids are never reused: a live runtime's target stays. Dropping one
    /// gives back this thread's sender and one handle to the arena; the arena's `Inner` and
    /// segments are freed only with its last handle (`ChannelArena` counts them), and the
    /// queue's other holders (its channel, the dead driver's receiver while it drains, other
    /// threads' senders) each hold their own. Nothing in flight points into the arena on this
    /// thread's behalf either: a wake's `MSG_RING` (`driver::doorbell::send_msg_ring`) is a
    /// synchronous register call with a constant `user_data`, done by the time `try_send`
    /// returns, and the eventfd and futex wakes go to the `EventWaker`, not the arena.
    #[cfg(feature = "sync")]
    pub(crate) fn sweep_remote_targets(&self, wait: bool) -> bool {
        let registry = crate::driver::thread::waker_registry();
        let mut targets = self.remote_targets.borrow_mut();
        if !targets.stale(registry) {
            return false;
        }
        let dead = targets.sweep(registry, wait);
        // Dropped after the borrow ends: a sender's drop drops the wakers it still queued (its
        // receiver is gone), and dropping a task may wake one of another runtime.
        drop(targets);
        let any = !dead.is_empty();
        drop(dead);
        any
    }
}

/// Hand `waker` to runtime `id` (its remote-waker queue), from any thread: a runtime thread
/// uses its own cache of targets, any other thread the default context's. Dropped if that
/// runtime is gone.
#[cfg(feature = "sync")]
pub(crate) fn wake_remote(id: usize, waker: std::task::Waker) {
    let mut waker = Some(waker);
    CURRENT.try_with(|maybe_ctx| match maybe_ctx {
        Some(ctx) => ctx.remote_wake(id, waker.take().unwrap()),
        None => {
            let _ = DEFAULT_CTX.try_with(|default_ctx| {
                CURRENT.set(default_ctx, || {
                    CURRENT.with(|ctx| ctx.remote_wake(id, waker.take().unwrap()));
                });
            });
        }
    });
}

/// Where to send wakers of another runtime's tasks: this thread's own sender into its
/// remote-waker queue.
#[cfg(feature = "sync")]
pub(crate) struct RemoteTarget {
    sender: crate::driver::thread::WakerSender,
    /// The queue's arena, held here too: the sender's handles to it live in the arena's memory,
    /// which LeakSanitizer does not scan (see `gk_arena`).
    _arena: crate::driver::gk_arena::ChannelArena,
}

/// Per-thread cache of [`RemoteTarget`]s, with the last one used checked first. Targets of
/// runtimes dropped since are swept out before this thread's next wake of another runtime and
/// before its runtime parks (`Context::sweep_remote_targets`).
#[cfg(feature = "sync")]
pub(crate) type RemoteTargets = crate::driver::thread::TargetCache<RemoteTarget>;

#[cfg(feature = "sync")]
impl RemoteTarget {
    /// The target for runtime `id`, `None` if that runtime is gone.
    fn new(id: usize) -> Option<Self> {
        let queue = crate::driver::thread::get_waker_sender(id)?;
        Some(RemoteTarget {
            // Registers this thread with the runtime's queue (one slab).
            sender: queue.sender().ok()?,
            _arena: queue.memory().clone(),
        })
    }
}

/// Most consecutive polls of LIFO-slot tasks after a task taken from the queue; the next
/// slot task goes to the back of the queue (tokio's rule against ping-pong starvation).
const LIFO_MAX_STREAK: u32 = 3;

/// Monoio runtime
pub struct Runtime<D> {
    // Dropped first (fields drop in declaration order): the IO driver drains its ring (see
    // `driver::uring`, "Driver shutdown"), taking every waker out of its op table and dropping
    // the tasks parked on IO, before `context` drops the tasks still queued. Those then find no
    // waker left that a CQE reaped by their drops could wake (with no runtime to schedule on),
    // and their ops are cancelled by the ring's final drain.
    pub(crate) driver: D,
    pub(crate) context: Context,
    // `shutdown::<D>`: kept as a function pointer so that `Drop` needs no `D: Driver` bound.
    shutdown: fn(&D, &Context),
}

impl<D> Drop for Runtime<D> {
    fn drop(&mut self) {
        // Before the driver drains: shut every task down with the runtime entered, so their
        // futures drop as in a running runtime (ops cancelled through the ring, timers taken off
        // the wheel), on this thread.
        (self.shutdown)(&self.driver, &self.context);
    }
}

/// [`Runtime`]'s drop: shut down the runtime's tasks inside it (see
/// [`Context::shutdown_tasks`]).
fn shutdown<D: Driver>(driver: &D, context: &Context) {
    // Thread-local storage being torn down (a runtime kept in a thread local): the driver can't
    // be entered; `Context`'s drop shuts the tasks down without it.
    if !crate::driver::ring::can_enter() {
        return;
    }
    // Nested inside another runtime's `block_on` (a runtime dropped by a task): entering
    // replaces that runtime's thread-locals for the duration, as `enter` would.
    // Staged file writes in flight finish first (tokio lets them finish too): their tasks'
    // drops below would cancel them.
    driver.with(|| {
        CURRENT.set(context, || {
            driver.finish_marked_ops();
            context.shutdown_tasks()
        })
    });
}

impl<D> Runtime<D> {
    pub(crate) fn new(context: Context, driver: D) -> Self
    where
        D: Driver,
    {
        Self {
            context,
            driver,
            shutdown: shutdown::<D>,
        }
    }

    /// Take the runtime apart without shutting its tasks down (the builder wraps the driver).
    pub(crate) fn into_parts(self) -> (D, Context) {
        let this = std::mem::ManuallyDrop::new(self);
        // SAFETY: `this` is never used or dropped again, so each field is moved out exactly
        // once; `shutdown` is a function pointer (nothing to drop).
        unsafe { (std::ptr::read(&this.driver), std::ptr::read(&this.context)) }
    }

    /// The driver of this runtime.
    pub fn driver(&self) -> &D {
        &self.driver
    }

    /// Scheduler counters of this runtime, see [`crate::runtime_stats`].
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub fn stats(&self) -> crate::RuntimeStats {
        self.context.runtime_stats()
    }

    /// Reset the scheduler counters of this runtime, see [`crate::reset_runtime_stats`].
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub fn reset_stats(&self) {
        self.context.reset_runtime_stats()
    }

    /// Run `f` with this runtime current (as inside `block_on`, without driving it): it may
    /// spawn tasks (they run at the next `block_on`) and use the ring.
    pub(crate) fn enter<R>(&self, f: impl FnOnce() -> R) -> R
    where
        D: Driver,
    {
        assert!(
            !CURRENT.is_set(),
            "Can not enter a runtime inside a runtime"
        );
        self.driver.with(|| CURRENT.set(&self.context, f))
    }

    /// Block on
    pub fn block_on<F>(&mut self, future: F) -> F::Output
    where
        F: Future,
        D: Driver,
    {
        assert!(
            !CURRENT.is_set(),
            "Can not start a runtime inside a runtime"
        );

        let waker = dummy_waker();
        let cx = &mut std::task::Context::from_waker(&waker);

        self.driver.with(|| {
            CURRENT.set(&self.context, || {
                // Cold (once per `block_on`): reap what finished and run the wakes that came
                // from other threads or from outside a `block_on` since the last one, so those
                // tasks queue ahead of the future (tokio polls a task woken between two
                // `block_on`s before it polls the new future again).
                let _ = self.driver.submit();
                // SAFETY: `join` stays in this frame (pinned below), and `_main_guard` shuts the
                // task down before the frame ends on an unwind; otherwise `block_on` returns only
                // once the task completed.
                #[cfg(feature = "sync")]
                let join = unsafe { spawn_without_static(future) };
                #[cfg(not(feature = "sync"))]
                let join = future;

                let mut join = std::pin::pin!(join);
                // The main future may borrow from the caller's frame: if a panic leaves
                // `block_on` (a park hook, a waker that panics in the reap), it is dropped here,
                // during the unwind, while those borrows are alive. Declared after `join`, so
                // dropped before it (the handle's reference keeps the task alive).
                #[cfg(feature = "sync")]
                let _main_guard = join.as_ref().get_ref().shutdown_on_unwind();
                set_poll();
                let coop = self.context.coop_budget;
                let lifo = self.context.lifo_slot;
                // A runtime without coop must not inherit a budget left by an earlier one, and
                // code that runs on this thread after `block_on` (another executor) must not see
                // a spent one: unconstrained now and again on the way out (also on a panic).
                crate::task::coop::set(crate::task::coop::UNCONSTRAINED);
                let _coop_reset = crate::task::coop::ResetOnDrop;
                // Same for the small-I/O priority threshold the driver reads.
                crate::scheduler::set_small_io_max(self.context.small_io_max);
                self.context.tasks.set_prio(self.context.small_io_max != 0);
                // End of the latest park (start of the busy period), for `busy_ns`.
                #[cfg(feature = "metrics")]
                let mut busy_since = std::time::Instant::now();
                loop {
                    loop {
                        metric!(
                            let len = self.context.tasks.len() as u64;
                            self.context.stats.with(|s| {
                                s.rounds += 1;
                                s.ready_queue_len = len;
                            });
                        );
                        #[cfg(feature = "metrics")]
                        let mut polled = 0u64;
                        // Consume all tasks(with max round to prevent io starvation)
                        // (with an explicit budget of `n`, exactly `n` tasks run, at least 1)
                        let mut remaining = match self.context.task_budget {
                            Some(n) => n.max(1),
                            None => self.context.tasks.len() * 2 + 1,
                        };
                        // Polls from the priority queue left in this round (`small_io_priority`):
                        // at most half of the round, so it can't starve the queue.
                        let mut prio_left = if self.context.small_io_max != 0 {
                            (remaining / 2).max(1)
                        } else {
                            0
                        };
                        #[cfg(feature = "metrics")]
                        let prio_start = prio_left;
                        // Consecutive polls from the LIFO slot.
                        let mut streak = 0u32;
                        // With an inject queue: the round is timed to tune its interval.
                        let round_budget = remaining;
                        let round_start =
                            self.context.tasks.inject_on().then(std::time::Instant::now);
                        loop {
                            let t = if lifo {
                                match self.context.tasks.take_slot() {
                                    Some(t) if streak < LIFO_MAX_STREAK => {
                                        streak += 1;
                                        metric!(self.context.stats.with(|s| s.lifo_polls += 1));
                                        t
                                    }
                                    slot => {
                                        streak = 0;
                                        // Capped: the slot task goes to the back of the queue.
                                        if let Some(t) = slot {
                                            self.context.tasks.push(t);
                                        }
                                        match self.context.tasks.pop_next(&mut prio_left) {
                                            Some(t) => t,
                                            None => break,
                                        }
                                    }
                                }
                            } else {
                                match self.context.tasks.pop_next(&mut prio_left) {
                                    Some(t) => t,
                                    None => break,
                                }
                            };
                            if let Some(n) = coop {
                                crate::task::coop::set(n);
                            }
                            // With thousands of tasks their memory is cold: let the next one
                            // load while this one runs.
                            self.context.tasks.prefetch_next();
                            if lifo {
                                self.context.tasks.set_use_slot(true);
                                t.run();
                                self.context.tasks.set_use_slot(false);
                            } else {
                                t.run();
                            }
                            metric!(polled += 1);
                            remaining -= 1;
                            if remaining == 0 {
                                // maybe there's a looping task
                                metric!(if !self.context.tasks.is_empty() {
                                    self.context.stats.with(|s| s.budget_exhausted_rounds += 1);
                                });
                                break;
                            }
                        }
                        if let Some(start) = round_start {
                            self.context.tasks.note_round(
                                round_budget - remaining,
                                start.elapsed().as_nanos() as u64,
                            );
                        }
                        metric!(self.context.stats.with(|s| {
                            s.prio_polls += (prio_start - prio_left) as u64;
                            s.tasks_polled += polled;
                            s.polls_per_round[crate::runtime_stats::poll_bucket(polled)] += 1;
                        }));

                        // Check the main future, at most once per round: one that keeps waking
                        // itself (without `sync` it is not a task) takes the cold path below,
                        // which reaps completions and fires due timers, instead of being polled
                        // in a loop that starves them.
                        if should_poll() {
                            if let Some(n) = coop {
                                crate::task::coop::set(n);
                            }
                            // check if ready
                            if let std::task::Poll::Ready(t) = join.as_mut().poll(cx) {
                                // Cold (once per `block_on`): nothing may drive this ring after
                                // the return, so push out the SQ and run the kernel's deferred
                                // task work now. A socket dropped in this round queued the cancel
                                // of its armed readiness poll, and the kernel keeps the file (no
                                // FIN) until that cancel's task work runs.
                                crate::driver::drain_task_work();
                                return main_output(t);
                            }
                        }

                        if self.context.tasks.is_empty() && !poll_pending() {
                            // No task to execute, we should wait for io blockingly
                            // Hot path
                            break;
                        }

                        // Cold path
                        metric!(self.context.stats.with(|s| s.submits += 1));
                        let _ = self.driver.submit();
                    }

                    #[cfg(feature = "metrics")]
                    let park_start = std::time::Instant::now();

                    // The hook may have woken or spawned something (tokio's `before_park`):
                    // then only poll the driver, do not sleep.
                    let mut hook_woke = false;
                    // Before sleeping: drop what this thread holds of runtimes dropped since
                    // (#1462). A waker dropped with a target may have woken a task here: then
                    // do not sleep either.
                    #[cfg(feature = "sync")]
                    if self.context.sweep_remote_targets(true) {
                        hook_woke = !self.context.tasks.is_empty() || poll_pending();
                    }
                    if let Some(f) = &self.context.park_hooks.on_park {
                        f();
                        hook_woke = !self.context.tasks.is_empty() || poll_pending();
                    }

                    // Wait and Process CQ(the error is ignored for not debug mode)
                    let parked = if hook_woke {
                        self.driver.park_timeout(std::time::Duration::ZERO)
                    } else {
                        self.driver.park()
                    };
                    #[cfg(not(all(debug_assertions, feature = "debug")))]
                    let _ = parked;

                    #[cfg(all(debug_assertions, feature = "debug"))]
                    if let Err(e) = parked {
                        trace!("park error: {:?}", e);
                    }

                    if let Some(f) = &self.context.park_hooks.on_unpark {
                        f();
                    }

                    metric!(
                        let park_end = std::time::Instant::now();
                        let busy = park_start.saturating_duration_since(busy_since);
                        let park = park_end.saturating_duration_since(park_start);
                        busy_since = park_end;
                        self.context.stats.with(|s| {
                            s.parks += 1;
                            s.park_ns += park.as_nanos() as u64;
                            s.busy_ns += busy.as_nanos() as u64;
                        });
                    );
                }
            })
        })
    }
}

/// The output of `block_on`'s future. With `sync` it runs as a task, whose panic is caught:
/// resume it here, so `block_on` panics as the future did.
#[cfg(feature = "sync")]
fn main_output<T>(res: Result<T, crate::task::JoinError>) -> T {
    match res {
        Ok(t) => t,
        Err(e) => match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // Nothing can abort it: no handle to it is given out.
            Err(e) => unreachable!("block_on future failed: {e}"),
        },
    }
}

#[cfg(not(feature = "sync"))]
#[inline(always)]
fn main_output<T>(t: T) -> T {
    t
}

/// Whether this thread is inside a monoio runtime (in its `block_on`), so that [`spawn`] and
/// ring ops can be used here. Cheap: two thread-local reads.
#[inline]
pub fn in_runtime() -> bool {
    CURRENT.is_set() && crate::driver::CURRENT.is_set()
}

/// Whether this thread's runtime is shutting its tasks down (its drop, see
/// [`Context::shutdown_tasks`]): a task [`spawn`]ed now is cancelled at once, never polled.
#[cfg(feature = "ktls")]
pub(crate) fn shutting_down() -> bool {
    CURRENT.is_set() && CURRENT.with(|ctx| ctx.owned.is_closed())
}

/// Spawns a new asynchronous task, returning a [`JoinHandle`] for it.
///
/// Spawning a task enables the task to execute concurrently to other tasks.
/// There is no guarantee that a spawned task will execute to completion. When a
/// runtime is shutdown, all outstanding tasks are dropped, regardless of the
/// lifecycle of that task.
///
/// Awaiting the handle yields `Ok(output)`, or a [`JoinError`](crate::task::JoinError) if the
/// task panicked (the panic is caught and does not reach the runtime) or was aborted
/// ([`JoinHandle::abort`]). Dropping the handle detaches the task.
///
///
/// [`JoinHandle`]: super::task::JoinHandle
///
/// # Examples
///
/// In this example, a server is started and `spawn` is used to start a new task
/// that processes each received connection.
///
/// ```no_run
/// #[monoio::main]
/// async fn main() {
///     let handle = monoio::spawn(async {
///         println!("hello from a background task");
///     });
///
///     // Let the task complete
///     handle.await.unwrap();
/// }
/// ```
pub fn spawn<T>(future: T) -> JoinHandle<T::Output>
where
    T: Future + 'static,
    T::Output: 'static,
{
    let (task, join) = new_task(
        crate::utils::thread_id::get_current_thread_id(),
        future,
        LocalScheduler,
    );

    CURRENT.with(|ctx| {
        ctx.bind(task);
        metric!(ctx.stats.with(|s| s.tasks_spawned += 1));
    });
    join
}

/// `block_on`'s main future as a task of this runtime. It is not bound to the owned-task list:
/// it may borrow from `block_on`'s caller, so it must never outlive that frame, which a drop by
/// `Runtime`'s drop could. `block_on` completes it, or shuts it down in place on an unwind
/// (`JoinHandle::shutdown_on_unwind`).
///
/// # Safety
/// The caller keeps the returned `JoinHandle` (and so the future) within the frame the future
/// borrows from, and shuts the task down before that frame ends if it is not complete.
#[cfg(feature = "sync")]
unsafe fn spawn_without_static<T>(future: T) -> JoinHandle<T::Output>
where
    T: Future,
{
    use crate::task::new_task_holding;
    let (task, join) = new_task_holding(
        crate::utils::thread_id::get_current_thread_id(),
        future,
        LocalScheduler,
    );

    CURRENT.with(|ctx| {
        ctx.tasks.push(task);
        metric!(ctx.stats.with(|s| s.tasks_spawned += 1));
    });
    join
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "sync")]
    #[test]
    fn across_thread() {
        use futures::channel::oneshot;

        use crate::driver::IoUringDriver;

        let (tx1, rx1) = oneshot::channel::<u8>();
        let (tx2, rx2) = oneshot::channel::<u8>();

        std::thread::spawn(move || {
            let mut rt = crate::RuntimeBuilder::<IoUringDriver>::new()
                .build()
                .unwrap();
            rt.block_on(async move {
                let n = rx1.await.expect("unable to receive rx1");
                assert!(tx2.send(n).is_ok());
            });
        });

        let mut rt = crate::RuntimeBuilder::<IoUringDriver>::new()
            .build()
            .unwrap();
        rt.block_on(async move {
            assert!(tx1.send(24).is_ok());
            assert_eq!(rx2.await.expect("unable to receive rx2"), 24);
        });
    }

    #[test]
    fn timer() {
        use crate::driver::IoUringDriver;
        let mut rt = crate::RuntimeBuilder::<IoUringDriver>::new()
            .enable_timer()
            .build()
            .unwrap();
        let instant = std::time::Instant::now();
        rt.block_on(async {
            crate::time::sleep(std::time::Duration::from_millis(200)).await;
        });
        let eps = instant.elapsed().subsec_millis();
        assert!((eps as i32 - 200).abs() < 50);
    }
}
