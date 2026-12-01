//! [`JobQueue`] over `adaptif-gatotkaca-utils`' [`GkTreiberMpmc`]: one lane (a Treiber stack) per
//! runtime, and a worker reaps a whole lane at once. It keeps the first job and publishes the rest
//! in a chain slot; it takes its next jobs from there, and when it stalls in one (a job that has not
//! changed for `rescue_after`), an idle worker takes the chain over. The queue never parks anyone:
//! while chains are shared, the pool keeps one parked worker polling every `rescue_after`
//! ([`JobQueue::poll_interval`]).
//!
//! Jobs are intrusive nodes. Nodes are recycled per lane: a worker that took a job pushes its node
//! onto the lane's `returned` stack (one compare-and-swap), and the lane's producer takes the whole
//! stack back with one swap when its own cache runs dry, so a warm lane allocates nothing (one
//! producer swaps and many workers only push: no ABA). Nodes stay with their lane, up to the
//! most it had in flight at once, and are freed with the queue. (Tried on `blocking_bench`: a
//! `Box` per job gave 4.0–4.5 M jobs/s from one runtime and 12.3 M from four, recycling 5.5 and
//! 17.1–17.6; the runtimes' shared `ChannelArena` was worst, 4.5–5.2 M from four or eight, with
//! its one free list per block size and its byte counter shared by every thread.) Runtimes beyond
//! `max_lanes` share one locked queue.

#![warn(clippy::undocumented_unsafe_blocks)]

use std::{
    cell::UnsafeCell,
    mem::MaybeUninit,
    ptr::{self, NonNull},
    sync::atomic::{
        AtomicPtr,
        Ordering::{Acquire, Relaxed, Release},
    },
    time::Duration,
};

use adaptif_gatotkaca_utils::{
    crossbeam_utils::CachePadded, GkMpmcChain, GkMpmcLane, GkTreiberMpmc, GkTreiberMpmcConfig,
    TreiberNode,
};

use super::queue::{Inject, JobQueue, Pop};

/// Shortest poll interval: `rescue_after(0)` shares chains at once, but a parked poller must not
/// spin.
const MIN_POLL: Duration = Duration::from_micros(20);

/// Where a lane's nodes go back to.
struct Home<J> {
    /// Nodes whose job was taken: pushed by workers, taken all at once by the lane's producer.
    returned: CachePadded<AtomicPtr<JobNode<J>>>,
}

pub(crate) struct JobNode<J> {
    next: AtomicPtr<JobNode<J>>,
    home: *const Home<J>,
    job: MaybeUninit<J>,
}

impl<J> TreiberNode for JobNode<J> {
    type Value = J;

    #[inline]
    fn next(&self) -> &AtomicPtr<Self> {
        &self.next
    }

    #[inline]
    fn value(&self) -> &J {
        // Safety: a node in the queue holds its job.
        unsafe { self.job.assume_init_ref() }
    }

    unsafe fn drop_node(ptr: *mut Self) {
        if ptr.is_null() {
            return;
        }
        // Safety: a queued node holds its job; dropping it cancels it.
        unsafe {
            (*ptr).job.assume_init_drop();
            release(ptr);
        }
    }
}

/// Send a node whose job was moved out (or dropped) back to its lane.
#[inline]
unsafe fn release<J>(node: *mut JobNode<J>) {
    // Safety: a node's home lives as long as the queue, which outlives every node in use.
    let returned = unsafe { &(*(*node).home).returned };
    let mut head = returned.load(Relaxed);
    loop {
        // Safety: the node is ours until the CAS publishes it.
        unsafe { (*node).next.store(head, Relaxed) };
        // Release: the producer that takes it back sees the job moved out.
        match returned.compare_exchange_weak(head, node, Release, Relaxed) {
            Ok(_) => return,
            Err(h) => head = h,
        }
    }
}

/// Free a chain of nodes that hold no job.
unsafe fn free_chain<J>(mut node: *mut JobNode<J>) {
    while !node.is_null() {
        // Safety: the chain is ours; every node was made by `Box::new_uninit`.
        unsafe {
            let next = (*node).next.load(Relaxed);
            drop(Box::from_raw(node.cast::<MaybeUninit<JobNode<J>>>()));
            node = next;
        }
    }
}

#[inline]
fn into_job<J>(node: NonNull<JobNode<J>>) -> J {
    // Safety: the queue hands a node out once, holding its job.
    unsafe {
        let job = node.as_ref().job.assume_init_read();
        release(node.as_ptr());
        job
    }
}

pub(crate) struct MpmcQueue<J> {
    /// Dropped first, by hand: its queued nodes go back to their home, freed after.
    queue: std::mem::ManuallyDrop<GkTreiberMpmc<JobNode<J>>>,
    /// A `Vec`, not a `Box<[_]>`: lanes keep raw pointers into it, and moving a `Box` asserts
    /// unique access to its contents (Stacked Borrows), which would invalidate them.
    homes: Vec<Home<J>>,
    /// Producers beyond `max_lanes`.
    inject: Inject<J>,
    poll: Duration,
}

// SAFETY: only the raw `home` pointers of the nodes (into `homes`, which the queue owns and never
// reallocates) keep this from being auto `Send`. Moving the queue moves the jobs it owns, hence
// `J: Send`; nothing in it is tied to a thread.
unsafe impl<J: Send> Send for MpmcQueue<J> {}
// SAFETY: every `&self` path is synchronised: the lanes and chains of `GkTreiberMpmc` are atomic
// (a worker takes a node once), each `Home::returned` is an atomic stack (workers push with CAS,
// the lane's producer swaps), `inject` is a `Mutex`, and `push`/`drain_lane` on a lane's
// `UnsafeCell` are `unsafe`, one thread per lane. Jobs cross threads by value, hence `J: Send`.
unsafe impl<J: Send> Sync for MpmcQueue<J> {}

impl<J> MpmcQueue<J> {
    pub(crate) fn new(lanes: usize, chains: usize, rescue_after: Duration) -> Self {
        let lanes = lanes.max(1);
        let config = GkTreiberMpmcConfig::DEFAULT
            .with_max_lanes(lanes)
            .with_max_chains(chains)
            .with_rescue_after(rescue_after);
        Self {
            queue: std::mem::ManuallyDrop::new(
                GkTreiberMpmc::with_config(config).expect("valid MPMC config"),
            ),
            homes: (0..lanes)
                .map(|_| Home {
                    returned: CachePadded::new(AtomicPtr::new(ptr::null_mut())),
                })
                .collect(),
            inject: Inject::new(),
            poll: rescue_after.max(MIN_POLL),
        }
    }
}

impl<J> Drop for MpmcQueue<J> {
    fn drop(&mut self) {
        // Drop the queue first (its queued nodes come home), then free what came home.
        // Safety: dropped once, here; `queue` is not used afterwards.
        unsafe { std::mem::ManuallyDrop::drop(&mut self.queue) };
        for home in self.homes.iter() {
            // Safety: every worker and producer is gone; the nodes hold no job.
            unsafe { free_chain(home.returned.swap(ptr::null_mut(), Acquire)) };
        }
    }
}

/// A producer's lane, with its node cache.
pub(crate) struct LaneState<J> {
    lane: GkMpmcLane<JobNode<J>>,
    home: *const Home<J>,
    /// Nodes taken back from `home.returned`, not yet reused.
    cache: *mut JobNode<J>,
}

impl<J> LaneState<J> {
    /// A node for a new job: from the cache, else everything that came back, else a new one.
    #[inline]
    fn alloc(&mut self) -> *mut JobNode<J> {
        if self.cache.is_null() {
            // Safety: the home lives as long as the queue, which outlives its lanes.
            // Acquire: pairs with the workers' Release pushes.
            self.cache = unsafe { &*self.home }
                .returned
                .swap(ptr::null_mut(), Acquire);
        }
        let node = self.cache;
        let node = if node.is_null() {
            Box::into_raw(Box::<JobNode<J>>::new_uninit()).cast::<JobNode<J>>()
        } else {
            // Safety: the cached chain is ours.
            self.cache = unsafe { (*node).next.load(Relaxed) };
            node
        };
        // Safety: the node is ours and not in any queue.
        unsafe {
            ptr::addr_of_mut!((*node).next).write(AtomicPtr::new(ptr::null_mut()));
            ptr::addr_of_mut!((*node).home).write(self.home);
        }
        node
    }
}

impl<J> Drop for LaneState<J> {
    fn drop(&mut self) {
        // Safety: the cached nodes are ours and hold no job.
        unsafe { free_chain(self.cache) };
    }
}

pub(crate) enum MpmcLane<J> {
    /// `UnsafeCell`: pushing needs `&mut`; the pool hands a lane to one thread at a time.
    Lane(UnsafeCell<LaneState<J>>),
    Inject,
}

// SAFETY: the `home` pointer points into the queue, which outlives its lanes, and only atomics
// are reached through it; the `UnsafeCell` state is used by one thread at a time (`push` and
// `drain_lane` contract), so the lane may move to another thread. Its cached nodes hold no job;
// its queued jobs are `J: Send`.
unsafe impl<J: Send> Send for MpmcLane<J> {}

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
            Ok(lane) => {
                let home: *const Home<J> = &self.homes[lane.index()];
                MpmcLane::Lane(UnsafeCell::new(LaneState {
                    lane,
                    home,
                    cache: ptr::null_mut(),
                }))
            }
            Err(_) => MpmcLane::Inject,
        }
    }

    #[inline]
    unsafe fn push(&self, lane: &MpmcLane<J>, job: J) {
        match lane {
            MpmcLane::Lane(lane) => {
                // Safety: one thread at a time uses the lane (caller); a fresh node in no queue.
                unsafe {
                    let state = &mut *lane.get();
                    let node = state.alloc();
                    ptr::addr_of_mut!((*node).job).write(MaybeUninit::new(job));
                    state.lane.push(NonNull::new_unchecked(node));
                }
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

    unsafe fn drain_lane(&self, lane: &MpmcLane<J>, f: &mut dyn FnMut(J)) {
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

    fn drain_all(&self, f: &mut dyn FnMut(J)) {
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

    #[test]
    fn nodes_are_recycled_per_lane() {
        let q = MpmcQueue::<u32>::new(2, 4, Duration::from_micros(50));
        let lane = q.register();
        for i in 0..8 {
            // SAFETY: only this thread uses `lane`.
            unsafe { q.push(&lane, i) };
        }
        assert_eq!(take_all(&q), (0..8).collect::<Vec<_>>());
        // The 8 nodes came home; the next 8 pushes reuse them.
        let MpmcLane::Lane(state) = &lane else {
            panic!("expected a lane");
        };
        // SAFETY: the shared read of the lane state only copies `home` out and ends at once (no
        // push is running); `home` points into `q.homes`, which outlives `returned`.
        let returned = unsafe { &(*(*state.get()).home).returned };
        assert!(!returned.load(Acquire).is_null());
        for i in 0..8 {
            // SAFETY: only this thread uses `lane`.
            unsafe { q.push(&lane, 10 + i) };
        }
        assert!(
            returned.load(Acquire).is_null(),
            "the producer took them back"
        );
        assert_eq!(take_all(&q), (10..18).collect::<Vec<_>>());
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
        unsafe { q.drain_lane(&lane, &mut |j| got.push(j)) };
        assert_eq!(got, [0, 1, 2, 3, 4]);
        assert!(!q.has_work());
    }
}
