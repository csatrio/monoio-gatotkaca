#[cfg(feature = "unstable")]
use std::sync::LazyLock;
use std::{io, task::Waker};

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
