use std::{
    cell::{Cell, UnsafeCell},
    collections::VecDeque,
    marker::PhantomData,
};

use crate::task::{Schedule, Task};

// `small_io_priority`: the threshold of the running runtime (0 = off), and the class of the CQE
// the driver is completing (`HINT_*`). Thread-locals because the driver has no access to the
// runtime's queue; both are only written when the option is on.
#[cfg(feature = "unstable")]
#[thread_local]
static SMALL_IO_MAX: Cell<u32> = Cell::new(0);
#[cfg(feature = "unstable")]
#[thread_local]
static CQE_HINT: Cell<u8> = Cell::new(HINT_NONE);

#[cfg(not(feature = "unstable"))]
thread_local! {
    static SMALL_IO_MAX: Cell<u32> = const { Cell::new(0) };
    static CQE_HINT: Cell<u8> = const { Cell::new(HINT_NONE) };
}

/// Not inside a CQE completion: a wake by a task, a timer, another thread.
const HINT_NONE: u8 = 0;
/// Completion with a result below the threshold (or an error).
const HINT_SMALL: u8 = 1;
/// Completion of at least the threshold: bulk I/O.
const HINT_BULK: u8 = 2;

/// A bulk completion marks its task as a bulk task until it has been woken by this many small
/// completions in a row; until then its completion wakes use the normal queue. Covers the small
/// steps of a bulk transfer cycle (read the next request, open/close a file) between its large
/// reads/writes, so tasks that move bulk data don't get the priority between chunks.
pub(crate) const BULK_STICKY_WAKES: u8 = 8;

/// Threshold of `RuntimeBuilder::small_io_priority` for this thread's runtime (0: off).
#[inline]
pub(crate) fn small_io_max() -> u32 {
    SMALL_IO_MAX.get()
}

/// Set by `block_on` for the runtime it drives.
#[inline]
pub(crate) fn set_small_io_max(n: u32) {
    SMALL_IO_MAX.set(n);
    CQE_HINT.set(HINT_NONE);
}

/// The driver is about to complete an op with result `res` (only called with the option on):
/// classify the wakes it causes.
#[inline]
pub(crate) fn set_cqe_hint(res: i32, max: u32) {
    CQE_HINT.set(if res < 0 || (res as u32) < max {
        HINT_SMALL
    } else {
        HINT_BULK
    });
}

/// The driver finished completing that op: later wakes are not CQE wakes.
#[inline]
pub(crate) fn clear_cqe_hint() {
    CQE_HINT.set(HINT_NONE);
}

/// tokio 1.54.1's global queue interval tuning (`runtime/scheduler/multi_thread/stats.rs`):
/// aim to take a task from the inject queue every 200 µs of task polls, ...
const INJECT_TARGET_NS: f64 = 200_000.0;
/// ... at most every 127 polls ...
const INJECT_MAX_INTERVAL: u32 = 127;
/// ... at least every 2 polls ...
const INJECT_MIN_INTERVAL: u32 = 2;
/// ... starting from 61 polls (tokio's `TARGET_TASKS_POLLED_PER_GLOBAL_QUEUE_INTERVAL`) ...
const INJECT_START_INTERVAL: u32 = 61;
/// ... with this weight per poll in the moving average of the poll time.
const POLL_TIME_EWMA_ALPHA: f64 = 0.1;

pub(crate) struct LocalScheduler;

impl Schedule for LocalScheduler {
    /// A task was woken (by a waker, not by itself).
    fn schedule(&self, task: Task<Self>) {
        crate::runtime::CURRENT.with(|cx| cx.tasks.push_woken(task));
    }

    /// The task woke itself while it ran (`yield_now`, a coop yield): always the back of the
    /// queue, never the LIFO slot.
    fn yield_now(&self, task: Task<Self>) {
        crate::runtime::CURRENT.with(|cx| cx.tasks.push(task));
    }

    /// Tasks complete inside their owner's `block_on`, so `CURRENT` is the runtime whose list
    /// holds them.
    fn release(&self, task: &Task<Self>) -> Option<Task<Self>> {
        crate::runtime::CURRENT.try_with(|cx| cx.and_then(|cx| cx.owned.remove(task)))
    }
}

pub(crate) struct TaskQueue {
    // Local queue.
    queue: UnsafeCell<VecDeque<Task<LocalScheduler>>>,
    // LIFO slot: the task most recently woken by the running task (`lifo_slot` only).
    slot: UnsafeCell<Option<Task<LocalScheduler>>>,
    // Tasks woken by a small completion (`small_io_priority` only), run before `queue`.
    prio: UnsafeCell<VecDeque<Task<LocalScheduler>>>,
    // `small_io_priority` is on.
    prio_on: Cell<bool>,
    // `lifo_slot` is on and a task is being polled: wakes go to `slot`.
    use_slot: Cell<bool>,
    // Tasks spawned from other threads onto this ring (compat multi-thread workers): tokio's
    // inject queue. One is taken every `inject_interval` pops while local tasks are ready, all
    // of them (one per pop) when none is.
    inject: UnsafeCell<VecDeque<Task<LocalScheduler>>>,
    // `inject` was used once: the runtime times its rounds to tune `inject_interval`.
    inject_on: Cell<bool>,
    // Pops by `pop_next` (tokio's worker `tick`).
    tick: Cell<u32>,
    // Pops between two takes from `inject` (tokio's tuned `global_queue_interval`).
    inject_interval: Cell<u32>,
    // Moving average of the poll time in ns (tokio's `task_poll_time_ewma`).
    poll_ewma: Cell<f64>,
    // Highest length seen after a push.
    #[cfg(feature = "metrics")]
    high_water: std::cell::Cell<usize>,
    // Make sure the type is `!Send` and `!Sync`.
    _marker: PhantomData<*const ()>,
}

impl Default for TaskQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TaskQueue {
    fn drop(&mut self) {
        // SAFETY: `&mut self`: no other reference into the cells exists.
        unsafe {
            let queue = &mut *self.queue.get();
            while let Some(_task) = queue.pop_front() {}
            drop((*self.slot.get()).take());
            let prio = &mut *self.prio.get();
            while let Some(_task) = prio.pop_front() {}
            let inject = &mut *self.inject.get();
            while let Some(_task) = inject.pop_front() {}
        }
    }
}

impl TaskQueue {
    pub(crate) fn new() -> Self {
        const DEFAULT_TASK_QUEUE_SIZE: usize = 4096;
        Self::new_with_capacity(DEFAULT_TASK_QUEUE_SIZE)
    }
    pub(crate) fn new_with_capacity(capacity: usize) -> Self {
        Self {
            queue: UnsafeCell::new(VecDeque::with_capacity(capacity)),
            slot: UnsafeCell::new(None),
            prio: UnsafeCell::new(VecDeque::new()),
            prio_on: Cell::new(false),
            use_slot: Cell::new(false),
            inject: UnsafeCell::new(VecDeque::new()),
            inject_on: Cell::new(false),
            tick: Cell::new(0),
            inject_interval: Cell::new(INJECT_START_INTERVAL),
            poll_ewma: Cell::new(INJECT_TARGET_NS / INJECT_START_INTERVAL as f64),
            #[cfg(feature = "metrics")]
            high_water: std::cell::Cell::new(0),
            _marker: PhantomData,
        }
    }

    /// Queued tasks, the LIFO slot, the priority queue and the inject queue included.
    pub(crate) fn len(&self) -> usize {
        // SAFETY: `!Sync`, and no reference into the cells outlives these reads.
        unsafe {
            (*self.queue.get()).len()
                + (*self.slot.get()).is_some() as usize
                + (*self.prio.get()).len()
                + (*self.inject.get()).len()
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn push(&self, runnable: Task<LocalScheduler>) {
        unsafe {
            (*self.queue.get()).push_back(runnable);
        }
        metric!(
            let len = self.len();
            if len > self.high_water.get() {
                self.high_water.set(len);
            }
        );
    }

    pub(crate) fn pop(&self) -> Option<Task<LocalScheduler>> {
        unsafe { (*self.queue.get()).pop_front() }
    }

    /// Next task outside the LIFO slot: every `inject_interval`-th pop the inject queue first
    /// (tokio's global queue interval), then the priority queue while `prio_left > 0` (each
    /// such pop spends one), then the queue, then the inject queue, then the priority queue
    /// regardless of `prio_left` (nothing else is ready). Without `small_io_priority` the
    /// priority queue is always empty, and without remote spawns the inject queue is.
    #[inline]
    pub(crate) fn pop_next(&self, prio_left: &mut usize) -> Option<Task<LocalScheduler>> {
        let tick = self.tick.get().wrapping_add(1);
        self.tick.set(tick);
        if self.inject_on.get() && tick.is_multiple_of(self.inject_interval.get()) {
            // SAFETY: `!Sync`, and the reference ends with the pop.
            if let Some(t) = unsafe { (*self.inject.get()).pop_front() } {
                return Some(t);
            }
        }
        if *prio_left > 0 {
            if let Some(t) = unsafe { (*self.prio.get()).pop_front() } {
                *prio_left -= 1;
                return Some(t);
            }
        }
        if let Some(t) = self.pop() {
            return Some(t);
        }
        // SAFETY: `!Sync`, and each reference ends with its pop.
        if let Some(t) = unsafe { (*self.inject.get()).pop_front() } {
            return Some(t);
        }
        unsafe { (*self.prio.get()).pop_front() }
    }

    /// Queue a task spawned from another thread onto this ring (tokio's inject queue), behind
    /// the other remote ones; [`pop_next`](Self::pop_next) interleaves them with the local tasks.
    #[cfg_attr(not(feature = "sync"), allow(dead_code))]
    pub(crate) fn push_inject(&self, task: Task<LocalScheduler>) {
        self.inject_on.set(true);
        // SAFETY: `!Sync`, and nothing here re-enters the queue.
        unsafe { (*self.inject.get()).push_back(task) };
        metric!(
            let len = self.len();
            if len > self.high_water.get() {
                self.high_water.set(len);
            }
        );
    }

    /// Move the inject queue to the back of the local queue, in order: a shutdown sweep that
    /// waits behind its aborted tasks (compat `abort_all`) reaches them all within its rounds.
    #[cfg_attr(not(feature = "sync"), allow(dead_code))]
    pub(crate) fn flush_inject(&self) {
        // SAFETY: `!Sync`, and nothing here re-enters the queue: moving tasks drops none (and
        // `inject` is taken out of its cell before `queue` is borrowed).
        let mut inject = std::mem::take(unsafe { &mut *self.inject.get() });
        // SAFETY: as above; the reference ends with the append.
        unsafe { (*self.queue.get()).append(&mut inject) };
    }

    /// Whether the runtime should time its rounds for [`note_round`](Self::note_round): the
    /// inject queue was used.
    #[inline]
    pub(crate) fn inject_on(&self) -> bool {
        self.inject_on.get()
    }

    /// A round polled `polls` tasks in `elapsed_ns`: update the moving average of the poll time
    /// and the inject interval from it, as tokio 1.54.1 does after each batch of polls
    /// (`Stats::end_processing_scheduled_tasks`, `tuned_global_queue_interval`).
    pub(crate) fn note_round(&self, polls: usize, elapsed_ns: u64) {
        if polls == 0 {
            return;
        }
        let n = polls as f64;
        let mean = elapsed_ns as f64 / n;
        let alpha = 1.0 - (1.0 - POLL_TIME_EWMA_ALPHA).powf(n);
        let ewma = alpha * mean + (1.0 - alpha) * self.poll_ewma.get();
        self.poll_ewma.set(ewma);
        // `as` saturates: a zero average gives `u32::MAX`, then the maximum.
        let interval =
            ((INJECT_TARGET_NS / ewma) as u32).clamp(INJECT_MIN_INTERVAL, INJECT_MAX_INTERVAL);
        self.inject_interval.set(interval);
    }

    /// The current inject interval (tests).
    #[cfg(test)]
    pub(crate) fn inject_interval(&self) -> u32 {
        self.inject_interval.get()
    }

    /// Enable the priority queue for tasks woken by small completions (`small_io_priority`).
    pub(crate) fn set_prio(&self, on: bool) {
        self.prio_on.set(on);
    }

    /// Prefetch the task at the front of the queue (the next one to run after the current).
    #[inline]
    pub(crate) fn prefetch_next(&self) {
        if let Some(t) = unsafe { (*self.queue.get()).front() } {
            t.prefetch();
        }
    }

    /// A task woken by a waker: into the LIFO slot while a task runs with `lifo_slot` on (the
    /// previous occupant goes to the back of the queue), else to the back of the queue.
    #[inline]
    pub(crate) fn push_woken(&self, task: Task<LocalScheduler>) {
        if self.use_slot.get() {
            // Safety: `!Sync`, and nothing here re-enters the queue (dropping is not possible:
            // the displaced task is pushed).
            if let Some(prev) = unsafe { (*self.slot.get()).replace(task) } {
                self.push(prev);
            }
            return;
        }
        if self.prio_on.get() && self.cqe_priority(&task) {
            // Safety: as above.
            unsafe { (*self.prio.get()).push_back(task) };
            metric!(
                let len = self.len();
                if len > self.high_water.get() {
                    self.high_water.set(len);
                }
            );
            return;
        }
        self.push(task);
    }

    /// `small_io_priority`: whether `task`, being woken now, goes to the priority queue: a
    /// small completion woke it and it is not a bulk task. Updates its bulk mark.
    #[inline]
    fn cqe_priority(&self, task: &Task<LocalScheduler>) -> bool {
        let bulk = task.bulk();
        match CQE_HINT.get() {
            HINT_SMALL => match bulk.get() {
                0 => true,
                n => {
                    bulk.set(n - 1);
                    false
                }
            },
            HINT_BULK => {
                bulk.set(BULK_STICKY_WAKES);
                false
            }
            _ => false,
        }
    }

    /// While `on`, [`push_woken`](Self::push_woken) uses the LIFO slot. The runtime sets it
    /// around each task poll when `lifo_slot` is enabled.
    #[inline]
    pub(crate) fn set_use_slot(&self, on: bool) {
        self.use_slot.set(on);
    }

    /// Take the LIFO slot task.
    #[inline]
    pub(crate) fn take_slot(&self) -> Option<Task<LocalScheduler>> {
        unsafe { (*self.slot.get()).take() }
    }

    #[cfg(feature = "metrics")]
    pub(crate) fn high_water(&self) -> usize {
        self.high_water.get()
    }

    #[cfg(feature = "metrics")]
    pub(crate) fn reset_high_water(&self) {
        self.high_water.set(0);
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, rc::Rc};

    use super::*;
    use crate::task::{new_task, JoinHandle};

    /// Drops its count when the task's future is dropped.
    struct Probe(Rc<Cell<usize>>);

    impl Drop for Probe {
        fn drop(&mut self) {
            self.0.set(self.0.get() + 1);
        }
    }

    fn task(dropped: &Rc<Cell<usize>>) -> (Task<LocalScheduler>, JoinHandle<()>) {
        let probe = Probe(dropped.clone());
        new_task(16, async move { drop(probe) }, LocalScheduler)
    }

    fn inject_len(q: &TaskQueue) -> usize {
        // SAFETY: test, single thread, the reference ends here.
        unsafe { (*q.inject.get()).len() }
    }

    /// Pops `n` tasks; the 1-based pop numbers that took from the inject queue.
    fn pops(q: &TaskQueue, n: usize) -> Vec<usize> {
        let mut from_inject = Vec::new();
        for i in 1..=n {
            let before = inject_len(q);
            let t = q.pop_next(&mut 0).expect("a task is queued");
            if inject_len(q) < before {
                from_inject.push(i);
            }
            drop(t);
        }
        from_inject
    }

    /// While local tasks are ready, one remote task runs every interval (61 to start with, as
    /// tokio's); without local tasks, every pop takes one. `len` counts them.
    #[test]
    fn inject_interleaves_at_interval() {
        let dropped = Rc::new(Cell::new(0));
        let q = TaskQueue::new();
        let mut handles = Vec::new();
        for _ in 0..200 {
            let (t, h) = task(&dropped);
            q.push(t);
            handles.push(h);
        }
        for _ in 0..10 {
            let (t, h) = task(&dropped);
            q.push_inject(t);
            handles.push(h);
        }
        assert_eq!(q.len(), 210);
        assert!(q.inject_on());
        assert_eq!(q.inject_interval(), INJECT_START_INTERVAL);
        // 183 = 3 intervals: three remote tasks among the first 183 pops, at 61, 122, 183.
        assert_eq!(pops(&q, 183), [61, 122, 183]);
        // 27 left: 20 local, then the 7 remote ones (pop 244 = 61 * 4 is not reached).
        assert_eq!(q.len(), 27);
        assert_eq!(pops(&q, 27), [21, 22, 23, 24, 25, 26, 27]);
        assert!(q.is_empty());
        drop(handles);
        assert_eq!(dropped.get(), 210);
    }

    /// The interval follows the moving average of the poll time: 200 µs of polls, clamped to
    /// [2, 127].
    #[test]
    fn inject_interval_tunes() {
        let q = TaskQueue::new();
        // Slow polls (100 µs each): the minimum.
        for _ in 0..10 {
            q.note_round(100, 100 * 100_000);
        }
        assert_eq!(q.inject_interval(), INJECT_MIN_INTERVAL);
        // Fast polls (100 ns each): the maximum.
        for _ in 0..10 {
            q.note_round(100, 100 * 100);
        }
        assert_eq!(q.inject_interval(), INJECT_MAX_INTERVAL);
        // 5 µs per poll: 40 polls per 200 µs.
        for _ in 0..10 {
            q.note_round(100, 100 * 5_000);
        }
        assert_eq!(q.inject_interval(), 40);
        // An empty round changes nothing; a zero-time round gives the maximum, no panic.
        q.note_round(0, 1_000_000);
        assert_eq!(q.inject_interval(), 40);
        for _ in 0..100 {
            q.note_round(1_000, 0);
        }
        assert_eq!(q.inject_interval(), INJECT_MAX_INTERVAL);
    }

    /// With the tuned minimum interval, every second pop takes a remote task.
    #[test]
    fn inject_at_min_interval() {
        let dropped = Rc::new(Cell::new(0));
        let q = TaskQueue::new();
        q.note_round(1_000, 1_000 * 1_000_000);
        assert_eq!(q.inject_interval(), INJECT_MIN_INTERVAL);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let (l, h1) = task(&dropped);
            let (r, h2) = task(&dropped);
            q.push(l);
            q.push_inject(r);
            handles.extend([h1, h2]);
        }
        assert_eq!(pops(&q, 16), [2, 4, 6, 8, 10, 12, 14, 16]);
        drop(handles);
        assert_eq!(dropped.get(), 16);
    }

    /// Remote tasks still queued when the queue is dropped are released with it.
    #[test]
    fn inject_dropped_with_queue() {
        let dropped = Rc::new(Cell::new(0));
        let q = TaskQueue::new();
        let (t, h) = task(&dropped);
        q.push_inject(t);
        drop(h);
        assert_eq!(dropped.get(), 0);
        drop(q);
        assert_eq!(dropped.get(), 1);
    }
}
