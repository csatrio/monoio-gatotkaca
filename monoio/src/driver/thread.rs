#[cfg(feature = "unstable")]
use std::sync::LazyLock;
use std::{
    io,
    task::{Context, Poll, Waker},
};

use adaptif_gatotkaca_utils::{
    crossbeam_utils::CachePadded, FastU64Map, GkReceiver, GkSender, GkTreiberChannel,
    GkTreiberChannelConfig,
};
#[cfg(not(feature = "unstable"))]
use once_cell::sync::Lazy as LazyLock;

// loom's types under `--cfg loom`, for the model tests in `thread::loom_tests`.
#[cfg(loom)]
use loom::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};
#[cfg(not(loom))]
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
};

use crate::driver::{
    gk_arena::ChannelArena,
    uring::waker::{DriverWaker, EventWaker},
};

/// The remote-waker queue of a runtime: a `GkTreiberChannel` of wakers of its tasks. Each
/// thread that wakes tasks of the runtime takes its own [`WakerSender`] from it (cached in its
/// `RemoteTargets`); the driver holds the [`WakerReceiver`], drains it with `try_recv`, and
/// publishes its [`DriverWaker`] (`poll_recv`) only before it sleeps. A send is one `Release`
/// compare-and-swap that reads no other shared state (utils 0.17); only the first send into an
/// outbox the driver marked parked before it slept fences and claims the waker.
pub(crate) type WakerQueue = GkTreiberChannel<Waker, DriverWaker, ChannelArena>;
pub(crate) type WakerSender = GkSender<Waker, DriverWaker, ChannelArena>;
pub(crate) type WakerReceiver = GkReceiver<Waker, DriverWaker, ChannelArena>;

/// Wakers one sending thread can have in flight to one runtime before it grows (32 bytes
/// each: 8 KiB per sending thread and runtime).
const WAKER_SLAB: usize = 256;
/// First segment of a runtime's waker arena; segments double, without a limit.
const WAKER_ARENA_INITIAL: usize = 64 << 10;

/// Create the remote-waker queue of a new runtime, woken through `eventfd`. Also returns a
/// sender the driver keeps: the channel then never runs out of senders, so `poll_recv` always
/// publishes the waker instead of reporting a disconnect.
pub(crate) fn waker_queue(
    eventfd: std::sync::Arc<EventWaker>,
) -> io::Result<(WakerQueue, WakerReceiver, WakerSender)> {
    let config = GkTreiberChannelConfig::DEFAULT
        .with_slab_nodes(WAKER_SLAB)
        .with_grow_nodes(WAKER_SLAB)
        .with_spin_polls(0)
        // FIFO, although wakers need no order: since utils 0.17 a `lifo` receiver that drained a
        // short chain spins (`Backoff::spin`, up to 64 hints) before its next take, so batches
        // build up for a dedicated receiver thread. Here the receiver is the driver's drain on
        // the runtime thread, where that spin is lost time: FIFO measured 6-29% more remote
        // wakes/s from 1 to 4 waking threads, 7-16% fewer from 7 (8 vCPUs; UTILS-0.17.md).
        .with_lifo(false);
    let arena = ChannelArena::new(WAKER_ARENA_INITIAL, usize::MAX);
    let err = |e| io::Error::new(io::ErrorKind::OutOfMemory, format!("waker queue: {e}"));
    let queue = WakerQueue::with_memory(config, arena).map_err(err)?;
    let receiver = queue
        .receiver_with_waker(DriverWaker(eventfd))
        .map_err(err)?;
    let keepalive = queue.sender().map_err(err)?;
    Ok((queue, receiver, keepalive))
}

/// The driver is about to sleep: mark it not awake, publish its waker to the queue and look
/// once more. Either a sender sees the published waker (and, `awake` being false, wakes the
/// driver) or this returns the waker it queued. `None`: nothing queued.
///
/// The task waker given to `poll_recv` must wake the driver too. While a sender is still inside
/// [`DriverWaker`]'s `unpark`, `poll_recv` can't publish the `DriverWaker`; it publishes a clone
/// of the task waker instead, and the next sender wakes only that (`adaptif-gatotkaca-utils`
/// 0.17.1 and later).
pub(crate) fn publish_driver_waker(
    receiver: &mut WakerReceiver,
    driver: &std::sync::Arc<EventWaker>,
) -> Option<Waker> {
    driver
        .awake
        .store(false, std::sync::atomic::Ordering::Release);
    // Pairs with the fence in `EventWaker` users (timer, Ctrl-C): either they see
    // `awake == false` and write the eventfd, or we see their change.
    std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst);
    // A waker left published while we are awake costs its claimer no write.
    let task = Waker::from(driver.clone());
    match receiver.poll_recv(&mut Context::from_waker(&task)) {
        Poll::Ready(Ok(waker)) => Some(waker),
        _ => None,
    }
}

// Remote-waker queue of each runtime, by thread id (ids are small and unique: no hashing
// needed).
static WAKER_SENDER: LazyLock<Registry<WakerQueue>> = LazyLock::new(Registry::new);

pub(crate) fn register_waker_sender(id: usize, sender: WakerQueue) {
    WAKER_SENDER.register(id, sender);
}

pub(crate) fn unregister_waker_sender(id: usize) {
    WAKER_SENDER.unregister(id);
}

pub(crate) fn get_waker_sender(id: usize) -> Option<WakerQueue> {
    WAKER_SENDER.get(id)
}

/// The registry of remote-waker queues ([`WAKER_SENDER`]).
pub(crate) fn waker_registry() -> &'static Registry<WakerQueue> {
    &WAKER_SENDER
}

/// Something of each live runtime, by runtime id, and a count of the runtimes unregistered so
/// far, for the [`TargetCache`]s that hold things of runtimes to sweep the dead ones.
///
/// Runtime ids are never reused (`utils::thread_id::gen_id`), and an id is registered before
/// anything of its runtime can be looked up: an id missing from the registry is a runtime that
/// was dropped, for good.
pub(crate) struct Registry<Q> {
    queues: Mutex<FastU64Map<Q>>,
    /// Runtimes unregistered so far, bumped under the lock by each `unregister`. On its own
    /// cache line: every remote wake loads it, and every lookup writes the mutex.
    gone: CachePadded<AtomicUsize>,
}

impl<Q> Registry<Q> {
    pub(crate) fn new() -> Self {
        Self {
            queues: Mutex::new(FastU64Map::new()),
            gone: CachePadded::new(AtomicUsize::new(0)),
        }
    }

    fn lock(&self) -> impl std::ops::DerefMut<Target = FastU64Map<Q>> + '_ {
        self.lock_if(true).expect("waited for the lock")
    }

    /// The lock; `wait = false`: `None` if it is taken, without waiting.
    fn lock_if(&self, wait: bool) -> Option<impl std::ops::DerefMut<Target = FastU64Map<Q>> + '_> {
        const POISONED: &str = "Unable to lock global map, which is unexpected";
        if wait {
            return Some(self.queues.lock().expect(POISONED));
        }
        match self.queues.try_lock() {
            Ok(queues) => Some(queues),
            Err(std::sync::TryLockError::WouldBlock) => None,
            Err(std::sync::TryLockError::Poisoned(_)) => panic!("{POISONED}"),
        }
    }

    pub(crate) fn register(&self, id: usize, queue: Q) {
        self.lock().insert(id as u64, queue);
    }

    pub(crate) fn unregister(&self, id: usize) {
        let mut queues = self.lock();
        queues.remove(&(id as u64));
        // Under the lock: a sweep that loaded this count (`TargetCache::sweep` loads it before
        // it locks) locks after this critical section, so it sees the id gone. Relaxed: the
        // mutex orders the two, and coherence keeps a sweep that locked earlier from loading it.
        self.gone.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn get(&self, id: usize) -> Option<Q>
    where
        Q: Clone,
    {
        self.lock().get(&(id as u64)).cloned()
    }

    /// Runtimes unregistered so far.
    fn gone(&self) -> usize {
        self.gone.load(Ordering::Relaxed)
    }
}

/// A thread's cache of things of other runtimes (its `RemoteTargets`), by runtime id, with the
/// last one used checked first. Entries of runtimes dropped since are swept out by
/// [`sweep`](Self::sweep), which the owner runs when [`stale`](Self::stale) says a runtime was
/// unregistered since the last sweep: one relaxed load, no lock, while none was.
pub(crate) struct TargetCache<T> {
    last: Option<(usize, T)>,
    map: FastU64Map<T>,
    /// `Registry::gone` when the last sweep started.
    seen_gone: usize,
}

impl<T> Default for TargetCache<T> {
    fn default() -> Self {
        Self {
            last: None,
            map: FastU64Map::new(),
            seen_gone: 0,
        }
    }
}

impl<T> TargetCache<T> {
    /// The entry of runtime `id`, made by `make` (`None`: that runtime is gone) if not cached.
    pub(crate) fn get_or_insert_with(
        &mut self,
        id: usize,
        make: impl FnOnce() -> Option<T>,
    ) -> Option<&mut T> {
        if !matches!(&self.last, Some((last, _)) if *last == id) {
            let target = match self.map.remove(&(id as u64)) {
                Some(t) => t,
                None => make()?,
            };
            if let Some((old, t)) = self.last.replace((id, target)) {
                self.map.insert(old as u64, t);
            }
        }
        self.last.as_mut().map(|(_, t)| t)
    }

    /// Take runtime `id`'s entry out (that runtime is gone). The caller drops it.
    pub(crate) fn evict(&mut self, id: usize) -> Option<T> {
        if matches!(&self.last, Some((last, _)) if *last == id) {
            self.last.take().map(|(_, t)| t)
        } else {
            self.map.remove(&(id as u64))
        }
    }

    /// A runtime was unregistered since the last sweep (some entry may be of a dead runtime).
    #[inline]
    pub(crate) fn stale<Q>(&self, registry: &Registry<Q>) -> bool {
        registry.gone() != self.seen_gone
    }

    /// Take out the entries of runtimes no longer in `registry` (dropped: ids are never
    /// reused), with one lock of it. The caller drops them, outside any borrow of the cache.
    /// An entry of a live runtime is never taken: its id is still registered.
    ///
    /// `wait = false` (a wake): if the registry is locked, nothing is taken and the cache stays
    /// stale, for the next wake or park to sweep; a wake never waits for the lock here.
    #[cold]
    pub(crate) fn sweep<Q>(&mut self, registry: &Registry<Q>, wait: bool) -> Vec<T> {
        // Loaded before the lock: an unregister after this load bumps the count again, and the
        // next `stale` check sweeps once more.
        let gone = registry.gone();
        let mut dead = Vec::new();
        if self.last.is_some() || !self.map.is_empty() {
            let Some(queues) = registry.lock_if(wait) else {
                return dead;
            };
            if matches!(&self.last, Some((id, _)) if !queues.contains_key(&(*id as u64))) {
                dead.extend(self.last.take().map(|(_, t)| t));
            }
            dead.extend(
                self.map
                    .extract_if(|id, _| !queues.contains_key(id))
                    .map(|(_, t)| t),
            );
        }
        self.seen_gone = gone;
        dead
    }

    /// Entries cached (the loom models).
    #[cfg(all(test, loom))]
    pub(crate) fn len(&self) -> usize {
        self.map.len() + usize::from(self.last.is_some())
    }
}

#[cfg(all(test, loom))]
mod loom_tests;

/// Run by miri (scripts/check/loom-miri.sh) and natively: the remote-waker queue's sleep
/// protocol, without a ring. The driver "sleeps" on the eventfd.
#[cfg(all(test, not(loom)))]
mod miri_tests {
    use std::{
        os::fd::{AsRawFd, FromRawFd},
        sync::{
            atomic::{AtomicUsize, Ordering},
            mpsc, Arc, Barrier,
        },
        task::Wake,
    };

    use super::*;
    use crate::utils::test_pause::{sleep_on, PAUSE};

    /// A task's waker, counting its wakes.
    #[derive(Default)]
    struct Counted(AtomicUsize);

    impl Wake for Counted {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Counted {
        fn count(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// A waker queue woken through an eventfd (no ring, no futex).
    fn driver() -> (Arc<EventWaker>, WakerQueue, WakerReceiver, WakerSender) {
        // SAFETY: no preconditions.
        let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC) };
        assert!(fd >= 0);
        // SAFETY: a fresh fd that nothing else owns.
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        let waker = Arc::new(EventWaker::new(file, None, false));
        let (queue, receiver, keepalive) = waker_queue(waker.clone()).unwrap();
        (waker, queue, receiver, keepalive)
    }

    fn awake(driver: &EventWaker) {
        driver.awake.store(true, Ordering::Release);
    }

    /// Sender A has woken the driver and is held inside `unpark`; the driver has taken A's waker
    /// and gone back to sleep.
    struct HeldWake {
        driver: Arc<EventWaker>,
        queue: WakerQueue,
        receiver: WakerReceiver,
        keepalive: WakerSender,
        woken: Arc<Counted>,
        resume: mpsc::Sender<()>,
        finish: mpsc::Sender<()>,
        a: std::thread::JoinHandle<()>,
    }

    fn held_wake() -> HeldWake {
        let (driver, queue, mut receiver, keepalive) = driver();
        let woken = Arc::new(Counted::default());
        assert!(publish_driver_waker(&mut receiver, &driver).is_none());
        let (reached_tx, reached) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        let (finish, finish_rx) = mpsc::channel::<()>();
        let mut sender = queue.sender().unwrap();
        let task = Waker::from(woken.clone());
        let a = std::thread::spawn(move || {
            PAUSE.with(|p| *p.borrow_mut() = Some((reached_tx, resume_rx)));
            assert!(sender.try_send(task).is_ok());
            finish_rx.recv().unwrap();
        });
        reached.recv().unwrap();
        sleep_on(driver.as_raw_fd());
        awake(&driver);
        receiver.try_recv().expect("A's waker").wake();
        assert!(receiver.try_recv().is_none());
        assert!(publish_driver_waker(&mut receiver, &driver).is_none());
        HeldWake {
            driver,
            queue,
            receiver,
            keepalive,
            woken,
            resume,
            finish,
            a,
        }
    }

    /// A wake that comes while an earlier sender is still inside `unpark` wakes the driver.
    #[test]
    fn wake_during_a_held_unpark_wakes_the_driver() {
        let HeldWake {
            driver,
            queue,
            mut receiver,
            keepalive,
            woken,
            resume,
            finish,
            a,
        } = held_wake();
        let mut sender = queue.sender().unwrap();
        let task = Waker::from(woken.clone());
        let (sent, sent_rx) = mpsc::channel();
        let (b_finish, b_finish_rx) = mpsc::channel::<()>();
        let b = std::thread::spawn(move || {
            assert!(sender.try_send(task).is_ok());
            sent.send(()).unwrap();
            b_finish_rx.recv().unwrap();
        });
        sent_rx.recv().unwrap();
        // B's wake, with A still held.
        sleep_on(driver.as_raw_fd());
        awake(&driver);
        receiver.try_recv().expect("B's waker").wake();
        assert_eq!(woken.count(), 2);
        resume.send(()).unwrap();
        finish.send(()).unwrap();
        b_finish.send(()).unwrap();
        a.join().unwrap();
        b.join().unwrap();
        drop(keepalive);
    }

    /// The receiver is dropped while the clone of the driver's task waker is published: the clone
    /// is dropped, so nothing keeps the `EventWaker` (and its eventfd) alive.
    #[test]
    fn receiver_dropped_with_the_task_waker_published() {
        let HeldWake {
            driver,
            queue,
            receiver,
            keepalive,
            resume,
            finish,
            a,
            ..
        } = held_wake();
        drop(receiver);
        resume.send(()).unwrap();
        finish.send(()).unwrap();
        a.join().unwrap();
        drop(keepalive);
        drop(queue);
        assert_eq!(Arc::strong_count(&driver), 1);
    }

    /// The driver's drain-publish-sleep loop (as in `inner_park`) against two waking threads, in
    /// whatever schedule miri's seed picks. A lost wakeup leaves every thread blocked.
    #[test]
    fn driver_is_woken_by_every_remote_waker() {
        const N: usize = 6;
        let (driver, queue, mut receiver, keepalive) = driver();
        let woken = Arc::new(Counted::default());
        let done = Arc::new(Barrier::new(3));
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let mut sender = queue.sender().unwrap();
                let (done, woken) = (done.clone(), woken.clone());
                std::thread::spawn(move || {
                    for _ in 0..N {
                        assert!(sender.try_send(Waker::from(woken.clone())).is_ok());
                        std::thread::yield_now();
                    }
                    done.wait();
                })
            })
            .collect();
        while woken.count() < 2 * N {
            let mut need_wait = true;
            while let Some(waker) = receiver.try_recv() {
                waker.wake();
                need_wait = false;
            }
            if need_wait {
                if let Some(waker) = publish_driver_waker(&mut receiver, &driver) {
                    waker.wake();
                    need_wait = false;
                }
            }
            if need_wait && woken.count() < 2 * N {
                sleep_on(driver.as_raw_fd());
            }
            awake(&driver);
        }
        done.wait();
        threads.into_iter().for_each(|t| t.join().unwrap());
        drop(keepalive);
    }
}
