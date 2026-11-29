//! loom models of the blocking pool's lock-free parts: the ring's two-step steal, the fence
//! handshake between a producer and a worker leaving the searching count, and the wake protocol
//! (no lost wake-up, no job stranded at shutdown).
//!
//! RUSTFLAGS="--cfg loom" LOOM_MAX_PREEMPTIONS=2 CARGO_TARGET_DIR=target/loom \
//!     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release blocking::loom_tests

use std::sync::atomic::Ordering::{self, Acquire, Relaxed, Release, SeqCst};

use super::{
    pool::{Config, Job, PoolHandle, Shared},
    queue::{JobQueue, Pop, RingQueue},
    sync::{fence, thread, Arc, AtomicU64, AtomicUsize, Parker, Unparker},
};

struct TestJob {
    ran: Arc<AtomicUsize>,
    canceled: Arc<AtomicUsize>,
    notify: Option<Unparker>,
    mandatory: bool,
    finished: bool,
}

impl TestJob {
    fn new(
        ran: &Arc<AtomicUsize>,
        canceled: &Arc<AtomicUsize>,
        notify: &Parker,
        mandatory: bool,
    ) -> Self {
        Self {
            ran: ran.clone(),
            canceled: canceled.clone(),
            notify: Some(notify.unparker()),
            mandatory,
            finished: false,
        }
    }
}

impl Job for TestJob {
    fn run(mut self) {
        self.ran.fetch_add(1, SeqCst);
        self.finished = true;
        if let Some(t) = self.notify.take() {
            t.unpark();
        }
    }

    fn is_mandatory(&self) -> bool {
        self.mandatory
    }
}

impl Drop for TestJob {
    fn drop(&mut self) {
        if !self.finished {
            self.canceled.fetch_add(1, SeqCst);
            if let Some(t) = self.notify.take() {
                t.unpark();
            }
        }
    }
}

/// A fixed pool of `threads` workers on rings of 2 jobs, no keep-alive, no spin.
fn pool(threads: usize) -> PoolHandle<TestJob, RingQueue<TestJob>> {
    let config = Config {
        core_threads: threads,
        max_threads: threads,
        keep_alive: None,
        spin: std::time::Duration::ZERO,
        thread_name: "loom-blocking".into(),
        stack_size: None,
        on_start: None,
        on_stop: None,
    };
    Shared::start(RingQueue::new(2, 2), config).unwrap()
}

fn model(f: impl Fn() + Sync + Send + 'static) {
    let mut builder = loom::model::Builder::new();
    if builder.preemption_bound.is_none() {
        builder.preemption_bound = Some(2);
    }
    builder.check(f);
}

/// Every job is taken exactly once, through the overflow too, and a stealer sees a lane's jobs
/// in order.
#[test]
fn ring_steal_once() {
    model(|| {
        let q = Arc::new(RingQueue::<usize>::new(1, 2));
        let lane = q.register();
        let stealers: Vec<_> = (0..2)
            .map(|_| {
                let q = q.clone();
                thread::spawn(move || {
                    let mut got = Vec::new();
                    loop {
                        match q.pop(0).map(|mut b| b.next().unwrap()) {
                            Pop::Taken(j) => got.push(j),
                            Pop::Busy => thread::yield_now(),
                            Pop::Empty => {
                                assert!(got.windows(2).all(|w| w[0] < w[1]), "{got:?}");
                                return got;
                            }
                        }
                    }
                })
            })
            .collect();
        for j in 0..3 {
            unsafe { q.push(&lane, j) };
        }
        let mut all: Vec<usize> = stealers
            .into_iter()
            .flat_map(|s| s.join().unwrap())
            .collect();
        loop {
            match q.pop(0).map(|mut b| b.next().unwrap()) {
                Pop::Taken(j) => all.push(j),
                Pop::Busy => thread::yield_now(),
                Pop::Empty => break,
            }
        }
        all.sort_unstable();
        assert_eq!(all, [0, 1, 2]);
    });
}

/// The pool's handshake reduced to its core (`Shared::state_after_publish` against
/// `Shared::has_work_after_fence`): the last searcher leaves the searching count with a `SeqCst`
/// read-modify-write and fences, a producer publishes a job, fences and loads the count relaxed.
/// Either the producer sees nobody searching (and wakes a worker) or the worker sees the job.
fn handshake(producer_fence: Ordering, worker_fence: Ordering) {
    model(move || {
        let searching = Arc::new(AtomicU64::new(1));
        let job = Arc::new(AtomicUsize::new(0));
        let producer = {
            let (searching, job) = (searching.clone(), job.clone());
            thread::spawn(move || {
                job.store(1, Release);
                fence(producer_fence);
                searching.load(Relaxed) == 0
            })
        };
        searching.fetch_sub(1, SeqCst);
        fence(worker_fence);
        let worker_saw_job = job.load(Acquire) == 1;
        let producer_wakes = producer.join().unwrap();
        assert!(
            producer_wakes || worker_saw_job,
            "job left to a searcher that is gone"
        );
    });
}

#[test]
fn fence_handshake() {
    handshake(SeqCst, SeqCst);
}

/// The model catches a weaker producer fence (the job can be stranded).
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_producer_fence() {
    handshake(Acquire, SeqCst);
}

/// The model catches a worker that relies on its `SeqCst` read-modify-write alone.
#[test]
#[should_panic(expected = "job left to a searcher that is gone")]
fn fence_handshake_fails_with_acquire_worker_fence() {
    handshake(SeqCst, Acquire);
}

/// A job pushed while the only worker is starting, searching or parking gets run.
#[test]
fn no_lost_wakeup() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(1);
        handle.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) == 0 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_eq!((ran.load(SeqCst), canceled.load(SeqCst)), (1, 0));
    });
}

/// Two jobs, two workers: both run (the last searcher hands over to the next worker).
#[test]
fn two_workers_two_jobs() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let done = Parker::new();
        let handle = pool(2);
        handle.schedule(TestJob::new(&ran, &canceled, &done, false));
        handle.schedule(TestJob::new(&ran, &canceled, &done, false));
        while ran.load(SeqCst) < 2 {
            done.park(None);
        }
        assert!(handle.shared().shutdown(None));
        assert_eq!(canceled.load(SeqCst), 0);
    });
}

/// A push racing the shutdown: the job runs (pushed before, mandatory) or is canceled (pushed
/// after), and is never left in the queue.
#[test]
fn shutdown_races_push() {
    model(|| {
        let (ran, canceled) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let handle = pool(1);
        let producer = {
            let (handle, ran, canceled) = (handle.clone(), ran.clone(), canceled.clone());
            thread::spawn(move || {
                // Nobody waits on this one: the outcome is checked after the shutdown.
                let unused = Parker::new();
                handle.schedule(TestJob::new(&ran, &canceled, &unused, true));
            })
        };
        assert!(handle.shared().shutdown(None));
        producer.join().unwrap();
        // `handle` is alive: a job left queued would not have been dropped yet.
        assert_eq!(ran.load(SeqCst) + canceled.load(SeqCst), 1);
    });
}
