#[cfg(feature = "unstable")]
use std::sync::LazyLock;
use std::{io, sync::Mutex, task::Waker};

use adaptif_gatotkaca_utils::{
    FastU64Map, GkReceiver, GkSender, GkTreiberChannel, GkTreiberChannelConfig,
};
#[cfg(not(feature = "unstable"))]
use once_cell::sync::Lazy as LazyLock;

use crate::driver::{
    gk_arena::ChannelArena,
    uring::waker::{DriverWaker, EventWaker},
};

/// The remote-waker queue of a runtime: a `GkTreiberChannel` of wakers of its tasks. Each
/// thread that wakes tasks of the runtime takes its own [`WakerSender`] from it (cached in its
/// `RemoteTargets`); the driver holds the [`WakerReceiver`], drains it with `try_recv`, and
/// publishes its [`DriverWaker`] (`poll_recv`) only before it sleeps. A send to a busy runtime
/// is one compare-and-swap and one load.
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
        // Wakers need no order (the driver wakes the whole batch at once), and skipping the
        // reverse is faster with two or more waking threads.
        .with_lifo(true);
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
static WAKER_SENDER: LazyLock<Mutex<FastU64Map<WakerQueue>>> =
    LazyLock::new(|| Mutex::new(FastU64Map::new()));

macro_rules! lock {
    ($x: ident) => {
        $x.lock()
            .expect("Unable to lock global map, which is unexpected")
    };
}

pub(crate) fn register_waker_sender(id: usize, sender: WakerQueue) {
    lock!(WAKER_SENDER).insert(id as u64, sender);
}

pub(crate) fn unregister_waker_sender(id: usize) {
    lock!(WAKER_SENDER).remove(&(id as u64));
}

pub(crate) fn get_waker_sender(id: usize) -> Option<WakerQueue> {
    lock!(WAKER_SENDER).get(&(id as u64)).cloned()
}
