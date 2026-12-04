//! [`JobQueue`] over `adaptif-gatotkaca-utils`' [`GkTreiberMpmc`]: one lane (a Treiber stack) per
//! runtime, and a worker reaps a whole lane at once. It keeps the first job and publishes the rest
//! in a chain slot; it takes its next jobs from there, and when it stalls in one (a job that has not
//! changed for `rescue_after`), an idle worker takes the chain over. The queue never parks anyone:
//! while chains are shared, the pool keeps one parked worker polling every `rescue_after`
//! ([`JobQueue::poll_interval`]).
//!
//! Jobs are intrusive nodes from a [`GkTreiberPool`] per lane: the lane's producer allocates from
//! the pool's private list (no atomic operation), and a worker that took a job sends its node home
//! with one compare-and-swap (dropping its [`GkPoolBox`]); when the private list runs dry the
//! producer takes everything that came home with one swap, so a warm lane allocates nothing. The
//! pool grows in blocks of [`GK_POOL_GROW_NODES`](adaptif_gatotkaca_utils::GK_POOL_GROW_NODES)
//! (one allocation each), and nodes may outlive it: a lane dropped with jobs still queued leaves
//! them to the workers, and the last node to come home frees the blocks. (Tried on
//! `blocking_bench`: a `Box` per job gave 4.0–4.5 M jobs/s from one runtime and 12.3 M from four,
//! recycling 5.5 and 17.1–17.6; the runtimes' shared `ChannelArena` was worst, 4.5–5.2 M from four
//! or eight, with its one free list per block size and its byte counter shared by every thread.)
//! Runtimes beyond `max_lanes` share one locked queue.

#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    cell::UnsafeCell,
    ptr::{self, NonNull},
    sync::atomic::AtomicPtr,
    time::Duration,
};

use adaptif_gatotkaca_utils::{
    GkMpmcChain, GkMpmcLane, GkPoolBox, GkTreiberMpmc, GkTreiberMpmcConfig, GkTreiberPool,
    TreiberNode,
};

use super::queue::{Inject, JobQueue, Pop};

/// Shortest poll interval: `rescue_after(0)` shares chains at once, but a parked poller must not
/// spin.
const MIN_POLL: Duration = Duration::from_micros(20);

/// A queued job. It lives in a [`GkPoolBox`] of its lane's pool; the queue holds it through
/// [`GkPoolBox::into_raw`], and whoever the queue hands it to takes it back with
/// [`GkPoolBox::from_raw`] (once).
pub(crate) struct JobNode<J> {
    next: AtomicPtr<JobNode<J>>,
    job: J,
}

impl<J> TreiberNode for JobNode<J> {
    type Value = J;

    #[inline]
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    #[inline]
    fn value(&self) -> &J {
        &self.job
    }

    unsafe fn drop_node(ptr: *mut Self) {
        let Some(node) = NonNull::new(ptr) else {
            return;
        };
        // Safety: the queue hands a node out once, and every queued node came from `into_raw`
        // (`push`). Dropping the box cancels the job and sends the node home.
        drop(unsafe { GkPoolBox::from_raw(node) });
    }
}

#[inline]
fn into_job<J>(node: NonNull<JobNode<J>>) -> J {
    // Safety: the queue hands a node out once, and every queued node came from `into_raw`
    // (`push`). `into_inner` moves the job out and sends the node home.
    GkPoolBox::into_inner(unsafe { GkPoolBox::from_raw(node) }).job
}

pub(crate) struct MpmcQueue<J> {
    queue: GkTreiberMpmc<JobNode<J>>,
    /// Producers beyond `max_lanes`.
    inject: Inject<J>,
    poll: Duration,
}

impl<J> MpmcQueue<J> {
    pub(crate) fn new(lanes: usize, chains: usize, rescue_after: Duration) -> Self {
        let config = GkTreiberMpmcConfig::DEFAULT
            .with_max_lanes(lanes.max(1))
            .with_max_chains(chains)
            .with_rescue_after(rescue_after);
        Self {
            queue: GkTreiberMpmc::with_config(config).expect("valid MPMC config"),
            inject: Inject::new(),
            poll: rescue_after.max(MIN_POLL),
        }
    }
}

/// A producer's lane and the pool its nodes come from.
pub(crate) struct LaneState<J> {
    lane: GkMpmcLane<JobNode<J>>,
    pool: GkTreiberPool<JobNode<J>>,
}

impl<J> LaneState<J> {
    /// A node holding `job`: from the pool, or, only if the heap refused the pool a new block, a
    /// node of its own from the heap (which aborts like `Box::new` if that fails too).
    #[inline]
    fn alloc(&mut self, job: J) -> GkPoolBox<JobNode<J>> {
        let node = JobNode {
            next: AtomicPtr::new(ptr::null_mut()),
            job,
        };
        self.pool.alloc(node).unwrap_or_else(GkPoolBox::new)
    }
}

pub(crate) enum MpmcLane<J> {
    /// `UnsafeCell`: pushing needs `&mut`; the pool hands a lane to one thread at a time.
    Lane(UnsafeCell<LaneState<J>>),
    Inject,
}

pub(crate) enum MpmcBatch<'a, J> {
    Chain(GkMpmcChain<'a, JobNode<J>>),
    One(Option<J>),
}

impl<J> Iterator for MpmcBatch<'_, J> {
    type Item = J;

    #[inline]
    fn next(&mut self) -> Option<J> {
        match self {
            MpmcBatch::Chain(chain) => chain.next().map(into_job),
            MpmcBatch::One(job) => job.take(),
        }
    }
}

impl<J: Send + 'static> JobQueue<J> for MpmcQueue<J> {
    type Lane = MpmcLane<J>;
    type Batch<'a> = MpmcBatch<'a, J>;

    fn register(&self) -> MpmcLane<J> {
        match self.queue.lane() {
            Ok(lane) => MpmcLane::Lane(UnsafeCell::new(LaneState {
                lane,
                pool: GkTreiberPool::new(),
            })),
            Err(_) => MpmcLane::Inject,
        }
    }

    #[inline]
    unsafe fn push(&self, lane: &MpmcLane<J>, job: J) {
        match lane {
            MpmcLane::Lane(lane) => {
                // Safety: one thread at a time uses the lane (caller), so the `&mut` is unique.
                let state = unsafe { &mut *lane.get() };
                let node = state.alloc(job);
                state.lane.push(GkPoolBox::into_raw(node));
            }
            MpmcLane::Inject => self.inject.push(job),
        }
    }

    fn release(&self, _lane: &MpmcLane<J>) {
        // Dropping the `GkMpmcLane` releases it; its jobs stay queued.
    }

    fn pop(&self, _start: usize) -> Pop<MpmcBatch<'_, J>> {
        // The queue picks the lane itself (largest backlog first, rotating per call).
        if let Some(chain) = self.queue.try_reap() {
            return Pop::Taken(MpmcBatch::Chain(chain));
        }
        match self.inject.pop() {
            Some(job) => Pop::Taken(MpmcBatch::One(Some(job))),
            None => Pop::Empty,
        }
    }

    fn has_work(&self) -> bool {
        self.queue.has_work() || self.inject.len() != 0
    }

    fn poll_interval(&self) -> Option<Duration> {
        (self.queue.shared_chains() != 0).then_some(self.poll)
    }

    fn shares(batch: &MpmcBatch<'_, J>) -> bool {
        matches!(batch, MpmcBatch::Chain(chain) if chain.published())
    }

    unsafe fn drain_lane<F: FnMut(J)>(&self, lane: &MpmcLane<J>, mut f: F) {
        match lane {
            MpmcLane::Lane(lane) => {
                // SAFETY: as for `push`: the caller guarantees one thread at a time on the lane,
                // so the `&mut` to its state is unique; `drain` hands each node out once, holding
                // its job, as `into_job` requires.
                unsafe { (*lane.get()).lane.drain(|node| f(into_job(node))) };
            }
            MpmcLane::Inject => {
                while let Some(job) = self.inject.pop() {
                    f(job);
                }
            }
        }
    }

    fn drain_all<F: FnMut(J)>(&self, mut f: F) {
        self.queue.drain(|node| f(into_job(node)));
        while let Some(job) = self.inject.pop() {
            f(job);
        }
    }

    /// A lower bound: the queue keeps no job count (lanes with jobs count once, plus shared
    /// chains).
    fn len(&self) -> usize {
        usize::from(self.queue.has_work()) + self.queue.shared_chains() + self.inject.len()
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn take_all<J: Send + 'static>(q: &MpmcQueue<J>) -> Vec<J> {
        let mut out = Vec::new();
        while let Pop::Taken(batch) = q.pop(0) {
            out.extend(batch);
        }
        out
    }

    /// Nodes come home and are reused: a second full slab of jobs, pushed after the first was
    /// taken, needs no new block. (Without the return the pool would grow by a block.)
    #[test]
    fn nodes_are_recycled_per_lane() {
        use adaptif_gatotkaca_utils::GK_POOL_SLAB_NODES as SLAB;
        let allocated = |lane: &MpmcLane<u32>| {
            let MpmcLane::Lane(state) = lane else {
                panic!("expected a lane");
            };
            // SAFETY: only this thread uses `lane`, and no push is running.
            unsafe { (*state.get()).pool.allocated() }
        };
        let q = MpmcQueue::<u32>::new(2, 4, Duration::from_micros(50));
        let lane = q.register();
        for round in 0..2u32 {
            let jobs = round * 10_000..round * 10_000 + SLAB as u32;
            for i in jobs.clone() {
                // SAFETY: only this thread uses `lane`.
                unsafe { q.push(&lane, i) };
            }
            assert_eq!(allocated(&lane), SLAB, "round {round}: the pool grew");
            assert_eq!(take_all(&q), jobs.collect::<Vec<_>>());
        }
    }

    #[test]
    fn drop_frees_queued_jobs_and_nodes() {
        let counter = Arc::new(());
        let q = MpmcQueue::<Arc<()>>::new(1, 4, Duration::from_micros(50));
        let lane = q.register();
        for _ in 0..6 {
            // SAFETY: only this thread uses `lane`.
            unsafe { q.push(&lane, counter.clone()) };
        }
        // Take some (their nodes come home), leave the rest queued.
        let mut taken = 0;
        if let Pop::Taken(mut batch) = q.pop(0) {
            for _ in 0..2 {
                drop(batch.next());
                taken += 1;
            }
        }
        assert_eq!(taken, 2);
        assert_eq!(Arc::strong_count(&counter), 5);
        drop(lane);
        drop(q);
        assert_eq!(Arc::strong_count(&counter), 1);
    }

    /// Two producers, which recycle their lanes' nodes, against two workers that reap lanes and
    /// take shared chains over: every job comes out once.
    #[test]
    fn concurrent_push_and_pop() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        const N: usize = 12;
        let q = Arc::new(MpmcQueue::<Box<usize>>::new(2, 2, Duration::ZERO));
        let (count, sum) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let producers: Vec<_> = (0..2)
            .map(|p| {
                let q = q.clone();
                std::thread::spawn(move || {
                    let lane = q.register();
                    for i in 0..N {
                        // SAFETY: only this thread uses `lane`.
                        unsafe { q.push(&lane, Box::new(p * N + i)) };
                        std::thread::yield_now();
                    }
                })
            })
            .collect();
        let workers: Vec<_> = (0..2)
            .map(|_| {
                let (q, count, sum) = (q.clone(), count.clone(), sum.clone());
                std::thread::spawn(move || {
                    while count.load(SeqCst) < 2 * N {
                        if let Pop::Taken(batch) = q.pop(0) {
                            for job in batch {
                                sum.fetch_add(*job, SeqCst);
                                count.fetch_add(1, SeqCst);
                                std::thread::yield_now();
                            }
                        }
                        std::thread::yield_now();
                    }
                })
            })
            .collect();
        producers
            .into_iter()
            .chain(workers)
            .for_each(|t| t.join().unwrap());
        assert_eq!(count.load(SeqCst), 2 * N);
        assert_eq!(sum.load(SeqCst), (0..2 * N).sum::<usize>());
    }

    #[test]
    fn producer_drains_its_lane() {
        let q = MpmcQueue::<u32>::new(1, 4, Duration::from_micros(50));
        let lane = q.register();
        for i in 0..5 {
            // SAFETY: only this thread uses `lane`.
            unsafe { q.push(&lane, i) };
        }
        let mut got = Vec::new();
        // SAFETY: only this thread uses `lane`.
        unsafe { q.drain_lane(&lane, |j| got.push(j)) };
        assert_eq!(got, [0, 1, 2, 3, 4]);
        assert!(!q.has_work());
    }
}
