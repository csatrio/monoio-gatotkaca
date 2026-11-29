//! Job queue of the blocking pool.
//!
//! [`JobQueue`] is what the pool needs from a queue: producers (runtime threads) each push to
//! their own lane, any worker takes one job from any lane. [`RingQueue`] implements it with one
//! bounded ring per producer, adapted from tokio's work-stealing run queue
//! (`tokio/src/runtime/scheduler/multi_thread/queue.rs`, MIT, Copyright (c) Tokio Contributors):
//!
//! - The producer owns the ring and only pushes: a slot write and a `Release` store of `tail`, no
//!   read-modify-write.
//! - Workers steal **one** job with tokio's two-step claim: a CAS moves the real head past the job
//!   while the steal head stays behind it, the job is read, then the steal head catches up. While
//!   they differ the producer cannot reuse the slot, and other workers see [`Pop::Busy`]. (Taking
//!   a batch, as tokio does, would leave jobs stuck behind a worker that blocks in `fsync`.)
//! - A full ring spills into the lane's overflow (`Mutex<VecDeque>`); while the overflow holds
//!   jobs, the producer keeps pushing there, and workers take from the ring first. The lock is only
//!   taken with a ring's worth of jobs already waiting. A lane is strictly FIFO: a worker that found
//!   the ring empty takes from the overflow only if no new spill began since (a spill counter), as
//!   the producer may have refilled the ring in between.
//! - Lanes are never freed while the pool lives: a lane released by its producer is reused by the
//!   next one that registers, so workers scan the lane table without memory reclamation.

use std::{
    collections::VecDeque,
    mem::MaybeUninit,
    ptr,
    sync::atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
};

use adaptif_gatotkaca_utils::crossbeam_utils::CachePadded;

use super::sync::{
    lock, spin_hint, AtomicBool, AtomicPtr, AtomicU32, AtomicU64, AtomicUsize, Mutex, UnsafeCell,
};

/// Result of taking work.
pub(crate) enum Pop<B> {
    Taken(B),
    /// Nothing queued.
    Empty,
    /// Another worker is in the middle of taking a job from a lane: look again soon, do not park.
    Busy,
}

#[cfg(test)]
impl<B> Pop<B> {
    pub(crate) fn map<C>(self, f: impl FnOnce(B) -> C) -> Pop<C> {
        match self {
            Pop::Taken(b) => Pop::Taken(f(b)),
            Pop::Empty => Pop::Empty,
            Pop::Busy => Pop::Busy,
        }
    }
}

/// The queue the pool runs on. Producers push to their own lane; workers take batches of jobs
/// (one job for [`RingQueue`], a reaped chain for the MPMC queue) from any lane.
pub(crate) trait JobQueue<J>: Send + Sync + 'static {
    /// A producer's lane. Used by one thread at a time.
    type Lane: Send;

    /// Jobs a worker took; it runs them in order. Dropping it with jobs left must not lose them.
    type Batch<'a>: Iterator<Item = J>
    where
        Self: 'a;

    /// A lane for a new producer.
    fn register(&self) -> Self::Lane;

    /// Push `job` to `lane`. The pool follows every push with a `SeqCst` fence and a load of its
    /// state; the push (a store or read-modify-write, `Release` at least) must be visible to
    /// `has_work`/`pop` on a thread that fences after that one.
    ///
    /// # Safety
    /// Only one thread at a time pushes to (or drains) `lane`.
    unsafe fn push(&self, lane: &Self::Lane, job: J);

    /// The producer is gone. Its queued jobs stay and are still taken.
    fn release(&self, lane: &Self::Lane);

    /// Take work, scanning lanes from the `start`-th.
    fn pop(&self, start: usize) -> Pop<Self::Batch<'_>>;

    /// Whether any lane holds a job a worker would find with `pop` right away.
    fn has_work(&self) -> bool;

    /// Jobs exist that an idle worker reaches only by looking again later (the MPMC queue's shared
    /// chains, rescued once stalled): how long a parked worker may sleep before it looks. `None`:
    /// nothing such.
    fn poll_interval(&self) -> Option<std::time::Duration> {
        None
    }

    /// Whether `batch` shared the rest of its jobs with other workers, who reach them only by
    /// polling (`poll_interval`) once its worker stalls.
    fn shares(_batch: &Self::Batch<'_>) -> bool {
        false
    }

    /// Take every job of `lane` (the producer cancelling what it pushed after shutdown).
    ///
    /// # Safety
    /// As for [`push`](Self::push).
    unsafe fn drain_lane(&self, lane: &Self::Lane, f: &mut dyn FnMut(J));

    /// Take every queued job (shutdown).
    fn drain_all(&self, f: &mut dyn FnMut(J));

    /// Jobs queued (approximate while producers and workers run).
    fn len(&self) -> usize;
}

// ===== Inject: a locked FIFO with a lock-free length check =====

/// `Mutex<VecDeque>` whose length can be checked without the lock (as tokio's inject queue).
pub(crate) struct Inject<J> {
    queue: Mutex<VecDeque<J>>,
    len: AtomicUsize,
}

impl<J> Inject<J> {
    pub(crate) fn new() -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            len: AtomicUsize::new(0),
        }
    }

    pub(crate) fn push(&self, job: J) {
        let mut q = lock(&self.queue);
        q.push_back(job);
        self.len.store(q.len(), Release);
    }

    pub(crate) fn pop(&self) -> Option<J> {
        if self.len.load(Acquire) == 0 {
            return None;
        }
        let mut q = lock(&self.queue);
        let job = q.pop_front();
        self.len.store(q.len(), Release);
        job
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len.load(Acquire)
    }
}

// ===== Ring: one producer, many single-job stealers =====

/// Ring capacity limits (a power of two). `u32` indices wrap; the capacity must stay far below.
pub(crate) const MIN_RING: usize = 2;
pub(crate) const MAX_RING: usize = 1 << 16;

pub(crate) struct Ring<J> {
    /// `(steal << 32) | real`: `real` is the next job to take; `steal` trails it while a worker
    /// copies a job out. The producer may only reuse slots before `steal`.
    head: CachePadded<AtomicU64>,
    /// Next slot the producer writes. Only the producer stores it.
    tail: CachePadded<AtomicU32>,
    buffer: Box<[UnsafeCell<MaybeUninit<J>>]>,
    mask: u32,
    /// Jobs that did not fit; taken after the ring.
    overflow: Inject<J>,
    /// Spills begun (the ring full and the overflow empty); written under the overflow lock.
    spills: AtomicU32,
    /// A producer owns this lane.
    in_use: AtomicBool,
}

unsafe impl<J: Send> Send for Ring<J> {}
unsafe impl<J: Send> Sync for Ring<J> {}

#[inline]
fn unpack(head: u64) -> (u32, u32) {
    ((head >> 32) as u32, head as u32)
}

#[inline]
fn pack(steal: u32, real: u32) -> u64 {
    ((steal as u64) << 32) | real as u64
}

impl<J> Ring<J> {
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two() && (MIN_RING..=MAX_RING).contains(&capacity));
        let buffer = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect();
        Self {
            head: CachePadded::new(AtomicU64::new(0)),
            tail: CachePadded::new(AtomicU32::new(0)),
            buffer,
            mask: (capacity - 1) as u32,
            overflow: Inject::new(),
            spills: AtomicU32::new(0),
            in_use: AtomicBool::new(false),
        }
    }

    #[inline]
    fn capacity(&self) -> u32 {
        self.mask + 1
    }

    /// Push as the producer.
    ///
    /// # Safety
    /// Only one thread at a time pushes.
    pub(crate) unsafe fn push(&self, job: J) {
        // The producer is the only thread that raises the overflow length, so reading 0 means it
        // is empty: the job is newer than everything in the overflow and may go into the ring.
        if self.overflow.len.load(Relaxed) != 0 {
            self.overflow.push(job);
            return;
        }
        // Acquire: a stealer's release of `steal` happens before we write its slot again.
        let (steal, _) = unpack(self.head.load(Acquire));
        // Only this thread stores `tail`.
        let tail = self.tail.load(Relaxed);
        if tail.wrapping_sub(steal) < self.capacity() {
            self.buffer[(tail & self.mask) as usize].with_mut(|slot| unsafe {
                ptr::write(slot, MaybeUninit::new(job));
            });
            self.tail.store(tail.wrapping_add(1), Release);
        } else {
            // Ring full, overflow empty: a spill begins.
            let mut q = lock(&self.overflow.queue);
            self.spills
                .store(self.spills.load(Relaxed).wrapping_add(1), Release);
            q.push_back(job);
            self.overflow.len.store(q.len(), Release);
        }
    }

    /// Take the oldest job of the ring (not the overflow).
    fn steal(&self) -> Pop<J> {
        let mut prev = self.head.load(Acquire);
        let real = loop {
            let (steal, real) = unpack(prev);
            if steal != real {
                return Pop::Busy;
            }
            let tail = self.tail.load(Acquire);
            if real == tail {
                return Pop::Empty;
            }
            // Claim the job: `real` moves on, `steal` stays, so the producer keeps off the slot.
            let next = pack(steal, real.wrapping_add(1));
            match self.head.compare_exchange_weak(prev, next, AcqRel, Acquire) {
                Ok(_) => break real,
                Err(actual) => prev = actual,
            }
        };
        let job = self.buffer[(real & self.mask) as usize]
            .with(|slot| unsafe { ptr::read(slot).assume_init() });
        // Release the slot. Nothing else writes `head` while `steal != real`: other stealers back
        // off and the producer only reads it.
        let next = real.wrapping_add(1);
        self.head.store(pack(next, next), Release);
        Pop::Taken(job)
    }

    /// Take the oldest job: the ring, then the overflow.
    pub(crate) fn pop(&self) -> Pop<J> {
        // Before the ring: Acquire, so the ring pushes before this spill are visible to the steal.
        let spills = self.spills.load(Acquire);
        match self.steal() {
            Pop::Empty => {}
            other => return other,
        }
        if self.overflow.len() == 0 {
            return Pop::Empty;
        }
        let mut q = lock(&self.overflow.queue);
        // While a spill lasts the producer pushes only to the overflow (a new spill needs the
        // overflow drained and the ring refilled). The same spill as when we found the ring empty:
        // the ring is still empty and the overflow's front is the lane's oldest job. A new one:
        // the ring may hold older jobs, look again.
        if self.spills.load(Relaxed) != spills {
            return Pop::Busy;
        }
        match q.pop_front() {
            Some(job) => {
                self.overflow.len.store(q.len(), Release);
                Pop::Taken(job)
            }
            None => Pop::Empty,
        }
    }

    pub(crate) fn len(&self) -> usize {
        let (_, real) = unpack(self.head.load(Acquire));
        let tail = self.tail.load(Acquire);
        tail.wrapping_sub(real) as usize + self.overflow.len()
    }
}

impl<J> Drop for Ring<J> {
    fn drop(&mut self) {
        // Exclusive access: no steal is in flight.
        while let Pop::Taken(job) = self.steal() {
            drop(job);
        }
    }
}

// ===== RingQueue: a table of rings =====

pub(crate) enum RingLane<J> {
    Ring(*const Ring<J>),
    /// No ring left in the table: the shared fallback queue.
    Inject,
}

// The pointer is a ring of the table, alive as long as the queue; one thread at a time uses a lane.
unsafe impl<J: Send> Send for RingLane<J> {}

pub(crate) struct RingQueue<J> {
    rings: Box<[AtomicPtr<Ring<J>>]>,
    /// Rings installed so far (a prefix of `rings`).
    registered: AtomicUsize,
    register_lock: Mutex<()>,
    capacity: usize,
    /// Producers beyond the table.
    inject: Inject<J>,
}

impl<J> RingQueue<J> {
    /// `lanes` rings of `capacity` jobs each, allocated as producers register.
    pub(crate) fn new(lanes: usize, capacity: usize) -> Self {
        Self {
            rings: (0..lanes.max(1))
                .map(|_| AtomicPtr::new(ptr::null_mut()))
                .collect(),
            registered: AtomicUsize::new(0),
            register_lock: Mutex::new(()),
            capacity,
            inject: Inject::new(),
        }
    }

    #[inline]
    fn ring(&self, i: usize) -> Option<&Ring<J>> {
        let p = self.rings[i].load(Acquire);
        // Safety: installed rings live until the queue drops.
        unsafe { p.as_ref() }
    }
}

impl<J: Send + 'static> JobQueue<J> for RingQueue<J> {
    type Lane = RingLane<J>;
    type Batch<'a> = std::iter::Once<J>;

    fn register(&self) -> RingLane<J> {
        let _guard = lock(&self.register_lock);
        let n = self.registered.load(Relaxed);
        // Reuse a released lane first. Acquire: its last producer's writes happen before ours.
        for i in 0..n {
            let ring = self.ring(i).expect("registered ring");
            if !ring.in_use.load(Acquire) {
                ring.in_use.store(true, Relaxed);
                return RingLane::Ring(ring);
            }
        }
        if n == self.rings.len() {
            return RingLane::Inject;
        }
        let ring = Box::new(Ring::new(self.capacity));
        ring.in_use.store(true, Relaxed);
        let ring = Box::into_raw(ring);
        self.rings[n].store(ring, Release);
        self.registered.store(n + 1, Release);
        RingLane::Ring(ring)
    }

    #[inline]
    unsafe fn push(&self, lane: &RingLane<J>, job: J) {
        match lane {
            // Safety: the caller is the lane's only producer; the ring lives as long as `self`.
            RingLane::Ring(ring) => unsafe { (**ring).push(job) },
            RingLane::Inject => self.inject.push(job),
        }
    }

    fn release(&self, lane: &RingLane<J>) {
        if let RingLane::Ring(ring) = lane {
            // Release: the next producer of this ring sees our `tail`.
            unsafe { (**ring).in_use.store(false, Release) };
        }
    }

    fn pop(&self, start: usize) -> Pop<std::iter::Once<J>> {
        let n = self.registered.load(Acquire);
        let mut busy = false;
        for i in 0..n {
            let Some(ring) = self.ring((start.wrapping_add(i)) % n) else {
                continue;
            };
            match ring.pop() {
                Pop::Taken(job) => return Pop::Taken(std::iter::once(job)),
                Pop::Busy => busy = true,
                Pop::Empty => {}
            }
        }
        if let Some(job) = self.inject.pop() {
            return Pop::Taken(std::iter::once(job));
        }
        if busy {
            Pop::Busy
        } else {
            Pop::Empty
        }
    }

    fn has_work(&self) -> bool {
        let n = self.registered.load(Acquire);
        (0..n).any(|i| self.ring(i).is_some_and(|r| r.len() != 0)) || self.inject.len() != 0
    }

    unsafe fn drain_lane(&self, lane: &RingLane<J>, f: &mut dyn FnMut(J)) {
        match lane {
            RingLane::Ring(ring) => {
                // Safety: the ring lives as long as `self`.
                let ring = unsafe { &**ring };
                loop {
                    match ring.pop() {
                        Pop::Taken(job) => f(job),
                        Pop::Busy => spin_hint(),
                        Pop::Empty => break,
                    }
                }
            }
            RingLane::Inject => {
                while let Some(job) = self.inject.pop() {
                    f(job);
                }
            }
        }
    }

    fn drain_all(&self, f: &mut dyn FnMut(J)) {
        loop {
            match self.pop(0) {
                Pop::Taken(batch) => batch.for_each(&mut *f),
                Pop::Busy => spin_hint(),
                Pop::Empty => break,
            }
        }
    }

    fn len(&self) -> usize {
        let n = self.registered.load(Acquire);
        (0..n)
            .filter_map(|i| self.ring(i))
            .map(Ring::len)
            .sum::<usize>()
            + self.inject.len()
    }
}

impl<J> Drop for RingQueue<J> {
    fn drop(&mut self) {
        for slot in self.rings.iter() {
            let p = slot.load(Acquire);
            if !p.is_null() {
                // Safety: installed by `register` with `Box::into_raw`, freed once, here.
                drop(unsafe { Box::from_raw(p) });
            }
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::{
        atomic::{AtomicUsize, Ordering::SeqCst},
        Arc,
    };

    use super::*;

    fn take<J: Send + 'static>(q: &RingQueue<J>) -> Option<J> {
        loop {
            match q.pop(0) {
                Pop::Taken(mut j) => return j.next(),
                Pop::Busy => spin_hint(),
                Pop::Empty => return None,
            }
        }
    }

    #[test]
    fn fifo_through_overflow_and_wrap() {
        let q = RingQueue::<u32>::new(1, 4);
        let lane = q.register();
        let (mut next_in, mut next_out) = (0, 0);
        // Several rounds, so indices wrap and the ring spills into the overflow and back.
        for round in 0..50u32 {
            for _ in 0..round % 11 {
                unsafe { q.push(&lane, next_in) };
                next_in += 1;
            }
            for _ in 0..(round % 7).min(q.len() as u32) {
                assert_eq!(take(&q), Some(next_out));
                next_out += 1;
            }
        }
        while let Some(j) = take(&q) {
            assert_eq!(j, next_out);
            next_out += 1;
        }
        assert_eq!(q.len(), 0);
    }

    #[test]
    fn lanes_are_reused_and_the_table_falls_back() {
        let q = RingQueue::<u32>::new(2, 4);
        let a = q.register();
        let _b = q.register();
        assert!(matches!(q.register(), RingLane::Inject));
        unsafe { q.push(&a, 1) };
        q.release(&a);
        let c = q.register();
        let (RingLane::Ring(pa), RingLane::Ring(pc)) = (&a, &c) else {
            panic!("expected rings");
        };
        assert_eq!(pa, pc, "a released lane is reused");
        // Jobs of the released producer stay queued, before the new producer's.
        unsafe { q.push(&c, 2) };
        assert_eq!(take(&q), Some(1));
        assert_eq!(take(&q), Some(2));
    }

    #[test]
    fn concurrent_stealers_take_each_job_once() {
        // Shorter under miri (an interpreter): the interleavings, not the volume, matter there.
        const JOBS: usize = if cfg!(miri) { 2_000 } else { 200_000 };
        const STEALERS: usize = 4;
        let q = Arc::new(RingQueue::<usize>::new(1, 64));
        let seen: Arc<Vec<AtomicUsize>> =
            Arc::new((0..JOBS).map(|_| AtomicUsize::new(0)).collect());
        let done = Arc::new(AtomicUsize::new(0));
        let stealers: Vec<_> = (0..STEALERS)
            .map(|_| {
                let (q, seen, done) = (q.clone(), seen.clone(), done.clone());
                std::thread::spawn(move || {
                    let mut last = None;
                    loop {
                        match q.pop(0).map(|mut b| b.next().unwrap()) {
                            Pop::Taken(j) => {
                                // One producer: each stealer sees its jobs in increasing order.
                                assert!(last.is_none_or(|l| l < j));
                                last = Some(j);
                                seen[j].fetch_add(1, SeqCst);
                                done.fetch_add(1, SeqCst);
                            }
                            Pop::Busy => spin_hint(),
                            Pop::Empty if done.load(SeqCst) == JOBS => return,
                            Pop::Empty => std::thread::yield_now(),
                        }
                    }
                })
            })
            .collect();
        let lane = q.register();
        for j in 0..JOBS {
            unsafe { q.push(&lane, j) };
        }
        for s in stealers {
            s.join().unwrap();
        }
        assert!(seen.iter().all(|c| c.load(SeqCst) == 1));
    }

    #[test]
    fn drop_releases_queued_jobs() {
        let counter = Arc::new(());
        let q = RingQueue::<Arc<()>>::new(1, 2);
        let lane = q.register();
        for _ in 0..5 {
            unsafe { q.push(&lane, counter.clone()) };
        }
        assert_eq!(Arc::strong_count(&counter), 6);
        drop(q);
        assert_eq!(Arc::strong_count(&counter), 1);
    }
}
