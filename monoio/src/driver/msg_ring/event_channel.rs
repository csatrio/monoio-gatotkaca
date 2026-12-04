//! A channel from any thread into a runtime thread, without locks on the message path.
//!
//! - Messages go through a `GkTreiberChannel` (`adaptif-gatotkaca-utils`, FIFO per producer)
//!   on a [`ChannelArena`](crate::driver::gk_arena::ChannelArena): each sending thread pushes
//!   onto its own stack with one compare-and-swap, and the receiver takes one stack at a time
//!   with one swap. Each thread keeps one `GkSender` per channel in a thread-local cache, so an
//!   [`EventSender`] stays `Send + Sync + Clone`.
//! - Capacity: `queued` counts messages queued plus slots reserved by senders. A sending thread
//!   reserves up to [`CREDIT_CHUNK`] slots at once (one shared atomic per chunk, not per
//!   message); the receiver gives slots back in batches.
//! - Wakeups use the channel's own protocol: the receiver publishes a [`BellWaker`] (with its
//!   doorbell) before it sleeps, and the one sender that claims it rings once: `MSG_RING` from a
//!   ring thread (see `driver::doorbell`), an eventfd write otherwise. A burst of messages costs
//!   one wakeup. A sender rings only while the receiver's `waiting` flag is set (so a thread's
//!   sender that is dropped while the receiver is awake rings nothing), and the last
//!   `EventSender`'s drop wakes a waiting receiver. While a sender is still inside that ring, the
//!   channel can't have the `BellWaker` back: it publishes a clone of the waker the receiver
//!   passed to `poll_recv` and wakes only that (utils 0.17.1 and later), so that waker rings too
//!   (`BellContext`).
//! - A thread's cached sender holds its channel (and the channel's arena) until the thread
//!   exits or drops it: at its next send into another channel, when it drops the last
//!   `EventSender` or the receiver of any channel, or when [`drop_dead_senders`] runs (a
//!   multi-thread runtime's shutdown, once its workers are gone). Each drops every cached sender
//!   into a closed channel.

#[cfg(feature = "metrics")]
use std::sync::atomic::AtomicU64;
use std::{
    any::Any,
    cell::RefCell,
    fmt,
    future::{poll_fn, Future},
    io,
    marker::PhantomData,
    mem::ManuallyDrop,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
    time::Duration,
};

use adaptif_gatotkaca_utils::{
    crossbeam_utils::CachePadded, FastU64Map, GkAsyncWaker, GkReceiver, GkSender, GkTreiberChannel,
    GkTreiberChannelConfig, GkTreiberChannelError, GkTrySendError, GkWaker,
};

use super::super::{
    doorbell::{self, BellAddr, Doorbell},
    gk_arena::ChannelArena,
    raw::{self, opcode, types, RawOp},
};
use crate::utils::gk_rc::{gk_new, impl_gk_rc, GkRefCounted, GkSharedFd};

/// Create a channel from any thread to a runtime thread, with the default capacity (1024
/// slots, growing to 131,072). See [`EventChannelBuilder`].
pub fn event_channel<T: Send + 'static>() -> io::Result<(EventSender<T>, EventReceiver<T>)> {
    EventChannelBuilder::new().build()
}

/// Slots a sending thread reserves at once (fewer for a small `max_capacity`).
const CREDIT_CHUNK: usize = 64;
/// Message slots a sending thread allocates at once, at most.
const MAX_SLAB: usize = 256;

/// Settings of an [`event_channel`].
///
/// Each sending thread allocates message slots in slabs of `initial_capacity` (at most 256),
/// from mmap'd memory that is faulted in only when first used and stays until the channel is
/// gone. At most `max_capacity` messages are queued at once; then [`EventSender::send`] fails
/// with [`SendError::Full`] until the receiver catches up. A sending thread reserves up to 64
/// slots ahead (1/8 of `max_capacity` when that is smaller), so with many sending threads `Full`
/// can come that many slots per thread early.
#[derive(Debug, Clone, Copy)]
pub struct EventChannelBuilder {
    initial: u32,
    max: u32,
    mode: EventWakeMode,
}

/// How a thread without a ring wakes a sleeping receiver (for benchmarks; `Auto` picks the
/// best the kernel has). Senders on ring threads always queue a `MSG_RING` SQE.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EventWakeMode {
    /// `IORING_REGISTER_SEND_MSG_RING` (Linux 6.13+) into the receiver's ring; on a
    /// `DEFER_TASKRUN` receiver a futex wait (Linux 6.7+) instead; the eventfd on older
    /// kernels.
    #[default]
    Auto,
    /// Always the eventfd (the receiver keeps a read armed on it).
    Eventfd,
    /// The receiver keeps an `IORING_OP_FUTEX_WAIT` armed (Linux 6.7+); senders store and
    /// `FUTEX_WAKE`.
    Futex,
}

impl Default for EventChannelBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EventChannelBuilder {
    /// Default number of message slots per slab.
    pub const DEFAULT_INITIAL_CAPACITY: u32 = 1024;
    /// Default limit on queued messages: room for one in-flight message per connection at
    /// 100k connections, with headroom.
    pub const DEFAULT_MAX_CAPACITY: u32 = 131_072;

    /// The defaults: [`DEFAULT_INITIAL_CAPACITY`](Self::DEFAULT_INITIAL_CAPACITY) and
    /// [`DEFAULT_MAX_CAPACITY`](Self::DEFAULT_MAX_CAPACITY).
    pub fn new() -> Self {
        Self {
            initial: Self::DEFAULT_INITIAL_CAPACITY,
            max: Self::DEFAULT_MAX_CAPACITY,
            mode: EventWakeMode::Auto,
        }
    }

    /// Slots a sending thread allocates at once (at most 256 are used), and the smallest
    /// [`EventChannelStats::capacity`].
    pub fn initial_capacity(mut self, slots: u32) -> Self {
        self.initial = slots;
        self
    }

    /// The most messages that can be queued at once (at most 2^31).
    pub fn max_capacity(mut self, slots: u32) -> Self {
        self.max = slots;
        self
    }

    /// How threads without a ring wake the receiver (experimental, for benchmarks).
    #[doc(hidden)]
    pub fn wake_mode(mut self, mode: EventWakeMode) -> Self {
        self.mode = mode;
        self
    }

    /// Create the channel. Fails with `InvalidInput` for a zero, too large or inverted
    /// capacity, and with the OS error if the eventfd can't be created.
    pub fn build<T: Send + 'static>(self) -> io::Result<(EventSender<T>, EventReceiver<T>)> {
        if self.initial == 0 || self.max == 0 || self.max > 1 << 31 || self.initial > self.max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "event_channel: capacity must be 1 <= initial <= max <= 2^31",
            ));
        }
        let fd = crate::syscall!(eventfd@RAW(0, libc::EFD_CLOEXEC))?;
        let wake = gk_new(Wake {
            ref_count: AtomicU32::new(1),
            // SAFETY: `fd` is a fresh fd we own.
            efd: GkSharedFd::new(unsafe { OwnedFd::from_raw_fd(fd) }),
            waiting: CachePadded::new(AtomicBool::new(false)),
            mode: self.mode,
            use_futex: AtomicBool::new(self.mode == EventWakeMode::Futex),
            futex: AtomicU32::new(0),
            #[cfg(feature = "metrics")]
            counters: Counters::default(),
        });
        let slab = (self.initial as usize).min(MAX_SLAB);
        let config = GkTreiberChannelConfig::DEFAULT
            .with_slab_nodes(slab)
            .with_grow_nodes(slab)
            .with_spin_polls(0);
        // The arena maps lazily; `queued` enforces the capacity, so no byte limit here.
        let arena = ChannelArena::new(slab * 32, usize::MAX);
        let err = |e: GkTreiberChannelError| {
            io::Error::new(io::ErrorKind::OutOfMemory, format!("event_channel: {e}"))
        };
        let chan = GkTreiberChannel::with_memory(config, arena.clone()).map_err(err)?;
        let rx = chan
            .receiver_with_waker(BellWaker {
                bell: None,
                wake: wake.clone(),
            })
            .map_err(err)?;
        let keepalive = chan.sender().map_err(err)?;
        let max = self.max as usize;
        let shared = gk_new(Shared {
            ref_count: AtomicU32::new(1),
            chan,
            id: NEXT_ID.fetch_add(1, Ordering::Relaxed),
            max,
            chunk: CREDIT_CHUNK.min(max / 8).max(1),
            queued: CachePadded::new(Queued {
                count: AtomicUsize::new(0),
                high_water: AtomicU32::new(self.initial),
            }),
            senders: AtomicUsize::new(1),
            receiver_alive: AtomicBool::new(true),
            wake,
            close_bell: Mutex::new(None),
            _arena: arena,
        });
        let receiver = EventReceiver {
            shared: shared.clone(),
            rx,
            _keepalive: keepalive,
            taken: 0,
            read: None,
            buf: Some(Box::new([0; 8])),
            bell: None,
            bell_addr: None,
            _not_send: PhantomData,
        };
        Ok((EventSender { shared }, receiver))
    }
}

#[cfg(feature = "metrics")]
#[derive(Default)]
struct Counters {
    eventfd_wakeups: AtomicU64,
    ring_wakeups: AtomicU64,
    full: AtomicU64,
}

/// What a wakeup needs, shared by the channel's waker and the senders.
pub(crate) struct Wake {
    ref_count: AtomicU32,
    /// Blocking (no EFD_NONBLOCK): io_uring would answer EAGAIN on a non-blocking eventfd
    /// instead of waiting. A write blocks only when the counter would overflow, which 1 per
    /// wait never reaches.
    efd: GkRefCounted<GkSharedFd>,
    /// The receiver is going to sleep or asleep. Set before it publishes its waker; cleared by
    /// the sender that rings it, or by the receiver when it returns. A wakeup while it is clear
    /// is skipped: the receiver is awake or already rung, and looks again before it sleeps.
    waiting: CachePadded<AtomicBool>,
    mode: EventWakeMode,
    /// The receiver waits on `futex` rather than the eventfd. Chosen by the receiver when it
    /// binds to a ring with no wait armed, before it sets `waiting`.
    use_futex: AtomicBool,
    /// The word the receiver's `FUTEX_WAIT` waits on while it is 0. A sender stores 1 and wakes
    /// it; the receiver stores 0 when the wait completes, before it sets `waiting` again.
    futex: AtomicU32,
    #[cfg(feature = "metrics")]
    counters: Counters,
}

impl_gk_rc!(Wake);

impl Wake {
    /// Ring if the receiver waits, clearing `waiting`: of the wakeups until the receiver
    /// waits again, only the first rings. SeqCst: pairs with the receiver setting `waiting`
    /// before it publishes its waker (or before it checks `senders`).
    fn ring_if_waiting(this: &GkRefCounted<Self>, bell: Option<&BellAddr>) {
        if this.waiting.load(Ordering::SeqCst) && this.waiting.swap(false, Ordering::SeqCst) {
            Self::ring(this, bell);
        }
    }

    /// Ring `bell` from the current ring thread, else (mode `Auto`) post it into the
    /// receiver's ring, else the fallback (eventfd or futex).
    fn ring(this: &GkRefCounted<Self>, bell: Option<&BellAddr>) {
        if let Some(addr) = bell {
            if doorbell::ring_from_current(addr, this)
                || (this.mode == EventWakeMode::Auto && doorbell::ring_remote(addr))
            {
                metric!(this.counters.ring_wakeups.fetch_add(1, Ordering::Relaxed));
                return;
            }
        }
        this.signal_fallback();
    }

    /// Wake the receiver's armed wait: an eventfd write, or (mode `Futex`) a futex wake.
    pub(crate) fn signal_fallback(&self) {
        if self.use_futex.load(Ordering::Relaxed) {
            self.futex.store(1, Ordering::Release);
            // SAFETY: a futex wake on a live `u32` of this process.
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.futex.as_ptr(),
                    libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                    1,
                )
            };
        } else {
            doorbell::write_eventfd(&self.efd);
        }
        metric!(self
            .counters
            .eventfd_wakeups
            .fetch_add(1, Ordering::Relaxed));
    }
}

/// The receiver's waker in the channel: published before the receiver sleeps, claimed and
/// rung by the first sender after that (unless an earlier sender is still ringing, see
/// [`BellContext`]).
struct BellWaker {
    /// The receiver's doorbell, taken from the publishing `Context` (see [`bell_context`]).
    bell: Option<BellAddr>,
    wake: GkRefCounted<Wake>,
}

impl GkWaker for BellWaker {
    fn prepare(&mut self) {}

    /// Never used: the receiver does not block on the channel.
    fn park(&self, timeout: Option<Duration>) {
        let step = Duration::from_micros(200);
        std::thread::sleep(timeout.map_or(step, |t| t.min(step)));
    }

    /// Also called when a thread's sender into the channel is dropped: skipped unless the
    /// receiver waits.
    fn unpark(&self) {
        Wake::ring_if_waiting(&self.wake, self.bell.as_ref());
        #[cfg(test)]
        crate::utils::test_pause::after_ring();
    }
}

impl GkAsyncWaker for BellWaker {
    /// Called by `poll_recv` before it publishes: take the doorbell the receiver put in the
    /// waker (exclusive access; the publish orders it before any sender's `unpark`).
    fn register(&mut self, waker: &Waker) {
        if waker.vtable() == &BELL_VTABLE {
            // SAFETY: a waker with this vtable points at the `BellContext` of the running
            // `poll_recv` call (see `with_bell_context`; its clones have another vtable).
            let ctx = unsafe { &*(waker.data() as *const BellContext<'_>) };
            self.bell.clone_from(ctx.bell);
        }
    }
}

/// What the receiver's `poll_recv` gets as its task waker: its doorbell, for
/// [`BellWaker::register`], and what it takes to ring it.
///
/// The waker must really wake. While a sender is still inside [`BellWaker::unpark`], `poll_recv`
/// can't publish the `BellWaker`; it publishes a clone of this waker instead, and the next sender
/// wakes that clone without calling `register` or `unpark` (`adaptif-gatotkaca-utils` 0.17.1 and
/// later). A clone owns what it needs ([`OwnedBell`]) and is made only on that path.
struct BellContext<'a> {
    bell: &'a Option<BellAddr>,
    wake: &'a GkRefCounted<Wake>,
}

impl BellContext<'_> {
    fn ring(&self) {
        Wake::ring_if_waiting(self.wake, self.bell.as_ref());
    }
}

/// A clone of the [`BellContext`] waker.
struct OwnedBell {
    bell: Option<BellAddr>,
    wake: GkRefCounted<Wake>,
}

impl std::task::Wake for OwnedBell {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        Wake::ring_if_waiting(&self.wake, self.bell.as_ref());
    }
}

/// The vtable of the borrowed waker: `data` points at a [`BellContext`]. Nothing to drop.
static BELL_VTABLE: RawWakerVTable = RawWakerVTable::new(bell_clone, bell_wake, bell_wake, |_| {});

/// # Safety
/// `data` must point at a live [`BellContext`].
unsafe fn bell_clone(data: *const ()) -> RawWaker {
    // SAFETY: the caller's contract.
    let ctx = unsafe { &*(data as *const BellContext<'_>) };
    let owned = ManuallyDrop::new(Waker::from(Arc::new(OwnedBell {
        bell: ctx.bell.clone(),
        wake: ctx.wake.clone(),
    })));
    // The reference `owned` holds moves into the returned waker.
    RawWaker::new(owned.data(), owned.vtable())
}

/// # Safety
/// `data` must point at a live [`BellContext`].
unsafe fn bell_wake(data: *const ()) {
    // SAFETY: the caller's contract.
    unsafe { &*(data as *const BellContext<'_>) }.ring();
}

/// Run `f` with a `Context` whose waker is `ctx`.
fn with_bell_context<R>(ctx: &BellContext<'_>, f: impl FnOnce(&mut Context<'_>) -> R) -> R {
    let raw = RawWaker::new(ctx as *const BellContext<'_> as *const (), &BELL_VTABLE);
    // SAFETY: the waker stays in this function and `f` only gets it by reference, so it is not
    // used after `ctx`'s borrow ends; what outlives the call is a clone, which borrows nothing.
    // Its functions are thread-safe: `BellContext` only holds shared references to `Sync` data.
    let waker = unsafe { Waker::from_raw(raw) };
    f(&mut Context::from_waker(&waker))
}

type Chan<T> = GkTreiberChannel<T, BellWaker, ChannelArena>;
type ChanSender<T> = GkSender<T, BellWaker, ChannelArena>;
type ChanReceiver<T> = GkReceiver<T, BellWaker, ChannelArena>;

/// Channel ids, for the per-thread sender cache.
static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

struct Shared<T: Send + 'static> {
    ref_count: AtomicU32,
    chan: Chan<T>,
    id: u64,
    max: usize,
    /// Slots a sending thread reserves at once.
    chunk: usize,
    /// Written per chunk by senders and the receiver: its own cache line, away from what
    /// senders read on every send.
    queued: CachePadded<Queued>,
    /// `EventSender` handles (the channel's own senders are per thread and cached).
    senders: AtomicUsize,
    receiver_alive: AtomicBool,
    wake: GkRefCounted<Wake>,
    /// The receiver's doorbell for the last sender's drop. Locked when the receiver binds a
    /// new doorbell and by the last sender's drop only.
    close_bell: Mutex<Option<BellAddr>>,
    /// The channel's arena, held here too: the channel's own handles to it live in the arena's
    /// memory, which LeakSanitizer does not scan (see `gk_arena`).
    _arena: ChannelArena,
}

struct Queued {
    /// Messages queued plus slots reserved by senders.
    count: AtomicUsize,
    /// `max(initial_capacity, the highest count so far)`.
    high_water: AtomicU32,
}

impl_gk_rc!(<T> Shared<T>);

impl<T: Send + 'static> Shared<T> {
    /// Reserve up to `chunk` slots; `0` when the channel is full.
    fn reserve(&self) -> usize {
        let queued = &self.queued.count;
        let mut q = queued.load(Ordering::Relaxed);
        loop {
            let n = self.chunk.min(self.max - q.min(self.max));
            if n == 0 {
                return 0;
            }
            match queued.compare_exchange_weak(q, q + n, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => {
                    let hw = &self.queued.high_water;
                    if hw.load(Ordering::Relaxed) < (q + n) as u32 {
                        hw.fetch_max((q + n) as u32, Ordering::Relaxed);
                    }
                    return n;
                }
                Err(now) => q = now,
            }
        }
    }

    fn is_dead(&self) -> bool {
        !self.receiver_alive.load(Ordering::Relaxed) || self.senders.load(Ordering::Relaxed) == 0
    }
}

/// A sending thread's own sender into one channel, with the slots it reserved.
struct Cached<T: Send + 'static> {
    tx: ChanSender<T>,
    credits: usize,
    shared: GkRefCounted<Shared<T>>,
}

impl<T: Send + 'static> Drop for Cached<T> {
    fn drop(&mut self) {
        if self.credits != 0 {
            self.shared
                .queued
                .count
                .fetch_sub(self.credits, Ordering::Relaxed);
        }
    }
}

trait AnyCached {
    /// The channel can't be sent to any more (receiver or every `EventSender` gone).
    fn is_dead(&self) -> bool;
    fn as_any(&mut self) -> &mut dyn Any;
}

impl<T: Send + 'static> AnyCached for Cached<T> {
    fn is_dead(&self) -> bool {
        self.shared.is_dead()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }
}

thread_local! {
    /// This thread's senders, by channel id.
    static SENDERS: RefCell<FastU64Map<Box<dyn AnyCached>>> = RefCell::new(FastU64Map::new());
}

/// Take this thread's cached senders into closed channels out of `cache`.
fn take_dead(cache: &mut FastU64Map<Box<dyn AnyCached>>) -> Vec<Box<dyn AnyCached>> {
    let dead: Vec<u64> = cache
        .iter()
        .filter(|(_, c)| c.is_dead())
        .map(|(&id, _)| id)
        .collect();
    dead.iter().filter_map(|id| cache.remove(id)).collect()
}

/// Drop this thread's cached senders into closed channels (receiver or every `EventSender`
/// gone). Each holds its channel's `Shared` and arena. Does nothing while the cache is borrowed
/// (a cached sender's drop that drops a message whose `Drop` gets here) or torn down.
pub(crate) fn drop_dead_senders() {
    let dead = SENDERS
        .try_with(|cache| {
            cache
                .try_borrow_mut()
                .map(|mut cache| take_dead(&mut cache))
                .unwrap_or_default()
        })
        .unwrap_or_default();
    // Outside the borrow: dropping a sender may drop messages, whose `Drop` may send.
    drop(dead);
}

/// What a send did with the value.
enum Sent<T> {
    Ok,
    Full(T),
    Closed(T),
}

/// Send through `c`, reserving slots if it has none.
fn send_with<T: Send + 'static>(c: &mut Cached<T>, value: T) -> Sent<T> {
    if c.credits == 0 {
        c.credits = c.shared.reserve();
        if c.credits == 0 {
            return Sent::Full(value);
        }
    }
    match c.tx.try_send(value) {
        Ok(()) => {
            c.credits -= 1;
            Sent::Ok
        }
        // Only when the arena can't map more memory.
        Err(GkTrySendError::Full(v)) => Sent::Full(v),
        Err(GkTrySendError::Closed(v)) => Sent::Closed(v),
    }
}

/// Why [`EventSender::send`] failed. Holds the message.
#[derive(PartialEq, Eq, Clone, Copy)]
pub enum SendError<T> {
    /// `max_capacity` messages are queued; try again once the receiver caught up.
    Full(T),
    /// The receiver was dropped.
    Disconnected(T),
}

impl<T> SendError<T> {
    /// The message that wasn't sent.
    pub fn into_inner(self) -> T {
        match self {
            Self::Full(v) | Self::Disconnected(v) => v,
        }
    }
}

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("Full(..)"),
            Self::Disconnected(_) => f.write_str("Disconnected(..)"),
        }
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("event channel is full"),
            Self::Disconnected(_) => f.write_str("event channel receiver was dropped"),
        }
    }
}

impl<T> std::error::Error for SendError<T> {}

/// The sending half of an [`event_channel`]: `Send + Sync + Clone`, usable from any thread.
pub struct EventSender<T: Send + 'static> {
    shared: GkRefCounted<Shared<T>>,
}

impl<T: Send + 'static> EventSender<T> {
    /// Queue `value` and wake the receiver if it waits. Never blocks and takes no lock.
    ///
    /// Messages from one thread arrive in the order they were sent (also across clones of the
    /// sender); messages from different threads are not ordered. The first send from a thread
    /// creates that thread's sender into this channel (a slab of slots); it is kept until the
    /// thread exits or, once the channel is closed, until the thread drops it (see the module
    /// doc: its next send into another channel, a last `EventSender` or receiver drop, or
    /// `drop_dead_senders`).
    ///
    /// From a ring thread the wakeup is a `MSG_RING` submitted with that ring's next tick;
    /// from any other thread it is an eventfd write.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let shared = &self.shared;
        if !shared.receiver_alive.load(Ordering::Acquire) {
            return Err(SendError::Disconnected(value));
        }
        let mut value = Some(value);
        let mut evicted: Vec<Box<dyn AnyCached>> = Vec::new();
        let sent = SENDERS
            .try_with(|cache| {
                let Ok(mut cache) = cache.try_borrow_mut() else {
                    return None;
                };
                if !cache.contains_key(&shared.id) {
                    let tx = shared.chan.sender().ok()?;
                    // Senders into closed channels go now (dropped below, outside the borrow:
                    // dropping one may drop messages, whose `Drop` may send).
                    evicted.extend(take_dead(&mut cache));
                    cache.insert(
                        shared.id,
                        Box::new(Cached {
                            tx,
                            credits: 0,
                            shared: shared.clone(),
                        }),
                    );
                }
                let entry = cache.get_mut(&shared.id)?;
                let c = entry.as_any().downcast_mut::<Cached<T>>()?;
                let sent = send_with(c, value.take()?);
                if matches!(sent, Sent::Closed(_)) {
                    evicted.extend(cache.remove(&shared.id));
                }
                Some(sent)
            })
            .ok()
            .flatten();
        drop(evicted);
        let sent = match sent {
            Some(sent) => sent,
            // No cache (thread exiting, or a send from inside a cached sender's drop): a
            // sender of its own for this one message.
            None => {
                let value = value.take().expect("value not sent");
                match shared.chan.sender() {
                    Ok(tx) => send_with(
                        &mut Cached {
                            tx,
                            credits: 0,
                            shared: shared.clone(),
                        },
                        value,
                    ),
                    Err(e) if e == GkTreiberChannelError::CLOSED => Sent::Closed(value),
                    Err(_) => Sent::Full(value),
                }
            }
        };
        match sent {
            Sent::Ok => Ok(()),
            Sent::Full(v) => {
                metric!(shared.wake.counters.full.fetch_add(1, Ordering::Relaxed));
                Err(SendError::Full(v))
            }
            Sent::Closed(v) => Err(SendError::Disconnected(v)),
        }
    }

    /// Whether the receiver was dropped.
    pub fn is_closed(&self) -> bool {
        !self.shared.receiver_alive.load(Ordering::Acquire)
    }

    /// The channel's arena.
    #[cfg(test)]
    fn arena(&self) -> ChannelArena {
        self.shared.chan.memory().clone()
    }
}

impl<T: Send + 'static> Clone for EventSender<T> {
    fn clone(&self) -> Self {
        self.shared.senders.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T: Send + 'static> Drop for EventSender<T> {
    fn drop(&mut self) {
        // The last sender wakes a waiting receiver, so it can return `None`. SeqCst on both
        // sides: either we see `waiting`, or the receiver sees `senders == 0` after setting it.
        let last = self.shared.senders.fetch_sub(1, Ordering::SeqCst) == 1;
        if last && self.shared.wake.waiting.load(Ordering::SeqCst) {
            // Rung at most once (`ring_if_waiting` clears the flag).
            let bell = self
                .shared
                .close_bell
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            Wake::ring_if_waiting(&self.shared.wake, bell.as_ref());
        }
        if last {
            // The channel is closed: this thread's cached sender into it goes now.
            drop_dead_senders();
        }
    }
}

impl<T: Send + 'static> fmt::Debug for EventSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSender").finish_non_exhaustive()
    }
}

type EventRead = RawOp<(Box<[u8; 8]>, GkRefCounted<Wake>)>;

/// State and counters of an [`event_channel`]. The counters (all fields but `capacity`) need
/// the `metrics` feature.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EventChannelStats {
    /// Wakeups by eventfd write (senders off a ring thread, or a failed `MSG_RING`).
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub eventfd_wakeups: u64,
    /// Wakeups by `MSG_RING` from a ring thread, or rung directly on the receiver's ring.
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub ring_wakeups: u64,
    /// Sends that failed with [`SendError::Full`].
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub full: u64,
    /// The most messages queued (or reserved by senders) at once so far, at least
    /// `initial_capacity`.
    pub capacity: u32,
}

/// The receiving half of an [`event_channel`]. `!Send`: it lives on a runtime thread.
pub struct EventReceiver<T: Send + 'static> {
    shared: GkRefCounted<Shared<T>>,
    rx: ChanReceiver<T>,
    /// Keeps the channel's sender count above zero, so `poll_recv` always publishes the waker
    /// (closing is tracked by `EventSender`s).
    _keepalive: ChanSender<T>,
    /// Messages received since slots were last given back.
    taken: usize,
    /// The armed eventfd read. Kept across dropped `recv` futures, so a wakeup is never lost.
    read: Option<EventRead>,
    buf: Option<Box<[u8; 8]>>,
    bell: Option<Doorbell>,
    /// `bell`'s address, handed to the channel's waker when it is published.
    bell_addr: Option<BellAddr>,
    _not_send: PhantomData<*mut ()>,
}

impl<T: Send + 'static> EventReceiver<T> {
    /// The next message, waiting for one if the queue is empty. `None` once every sender was
    /// dropped and the queue is empty.
    ///
    /// Cancel safe: dropping the future loses no message, and the wakeup stays armed for the
    /// next call.
    ///
    /// # Panics
    /// Panics if called outside of a monoio runtime, or if the eventfd read fails (it cannot,
    /// short of fd exhaustion of the ring).
    pub async fn recv(&mut self) -> Option<T> {
        loop {
            self.bind_bell();
            match self.take(true) {
                Ok(next) => return next,
                Err(()) => self.wait().await,
            }
        }
    }

    /// The next message if one is queued, without waiting. `None` also when the queue is empty
    /// but senders are left.
    pub fn try_recv(&mut self) -> Option<T> {
        self.take(false).ok().flatten()
    }

    /// Not waiting any more. Only the receiver writes the flag: look before writing, so the
    /// line stays shared while it is clear.
    fn awake(&self) {
        let waiting = &self.shared.wake.waiting;
        if waiting.load(Ordering::Relaxed) {
            waiting.store(false, Ordering::Relaxed);
        }
    }

    fn got(&mut self, value: T) -> Option<T> {
        self.awake();
        self.taken += 1;
        if self.taken >= self.shared.chunk {
            self.give_back();
        }
        Some(value)
    }

    /// Return the slots of received messages.
    fn give_back(&mut self) {
        if self.taken != 0 {
            self.shared
                .queued
                .count
                .fetch_sub(self.taken, Ordering::Relaxed);
            self.taken = 0;
        }
    }

    /// `Ok(Some)` a message, `Ok(None)` closed, `Err` empty (the waker published if `arm`).
    fn take(&mut self, arm: bool) -> Result<Option<T>, ()> {
        loop {
            if let Some(value) = self.rx.try_recv() {
                return Ok(self.got(value));
            }
            self.give_back();
            if self.shared.senders.load(Ordering::Acquire) == 0 {
                // Every send happened before the last sender's drop: one more look sees it.
                return Ok(match self.rx.try_recv() {
                    Some(value) => self.got(value),
                    None => {
                        self.awake();
                        None
                    }
                });
            }
            if !arm {
                return Err(());
            }
            // Waiting from here on (before the publish, so whoever claims the waker sees it),
            // then publish the waker (with our doorbell) and look once more: a sender either
            // claims it and rings, or we get its message here.
            self.shared.wake.waiting.store(true, Ordering::SeqCst);
            let ctx = BellContext {
                bell: &self.bell_addr,
                wake: &self.shared.wake,
            };
            let rx = &mut self.rx;
            match with_bell_context(&ctx, |cx| rx.poll_recv(cx)) {
                Poll::Ready(Ok(value)) => return Ok(self.got(value)),
                // Not with `_keepalive` alive.
                Poll::Ready(Err(_)) => {
                    self.awake();
                    return Ok(None);
                }
                Poll::Pending => {}
            }
            // Pairs with the last sender's drop: either it sees `waiting` and rings, or we see
            // `senders == 0` and look again.
            if self.shared.senders.load(Ordering::SeqCst) == 0 {
                continue;
            }
            return Err(());
        }
    }

    /// Bind the bell to the current ring (again, if the receiver moved to another runtime).
    fn bind_bell(&mut self) {
        if self.bell.as_ref().is_some_and(Doorbell::is_current) {
            return;
        }
        self.bell = None;
        self.bell_addr = None;
        if let Ok(bell) = Doorbell::register() {
            self.bell_addr = Some(bell.addr().clone());
            self.bell = Some(bell);
        }
        // How senders without a ring wake us; switched only while no wait is armed.
        if self.read.is_none() {
            let wake = &self.shared.wake;
            let futex = match wake.mode {
                EventWakeMode::Futex => true,
                EventWakeMode::Eventfd => false,
                EventWakeMode::Auto => {
                    self.bell_addr.as_ref().is_some_and(BellAddr::is_defer)
                        && crate::driver::kernel::has_futex_wait()
                }
            };
            wake.use_futex.store(futex, Ordering::Relaxed);
        }
        // Without a ring handle, senders fall back to the eventfd.
        *self
            .shared
            .close_bell
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = self.bell_addr.clone();
    }

    async fn wait(&mut self) {
        if self.read.is_none() {
            let buf = self.buf.take().unwrap_or_else(|| Box::new([0; 8]));
            let wake = self.shared.wake.clone();
            let mut data = (buf, wake);
            let sqe = if data.1.use_futex.load(Ordering::Relaxed) {
                // FUTEX2_SIZE_U32 | FUTEX2_PRIVATE
                const FLAGS: u32 = 0x02 | 128;
                opcode::FutexWait::new(data.1.futex.as_ptr(), 0, u32::MAX as u64, FLAGS).build()
            } else {
                opcode::Read::new(types::Fd(data.1.efd.as_raw_fd()), data.0.as_mut_ptr(), 8).build()
            };
            // SAFETY: the SQE points into the boxed buffer or the futex word, both owned by
            // `data`, which also keeps the eventfd open; both ops are single-shot, no fd.
            let op = unsafe { raw::submit(sqe, data) }.expect("event_channel: submit read");
            self.read = Some(op);
        }
        poll_fn(|cx| {
            if let Some(bell) = &self.bell {
                if bell.poll(cx).is_ready() {
                    // The eventfd read stays armed for the next wait.
                    return Poll::Ready(());
                }
            }
            let op = self.read.as_mut().expect("armed read");
            let (cqe, (buf, wake)) = std::task::ready!(std::pin::Pin::new(op).poll(cx));
            self.read = None;
            self.buf = Some(buf);
            // Before `waiting` is set again: a sender that rings after that stores 1 later,
            // and the next wait sees it (EAGAIN) instead of sleeping.
            wake.futex.store(0, Ordering::Relaxed);
            match cqe.res() {
                r if r >= 0 => {}
                r if r == -libc::EINTR || r == -libc::EAGAIN || r == -libc::ECANCELED => {}
                r => panic!(
                    "event_channel: wait failed: {}",
                    io::Error::from_raw_os_error(-r)
                ),
            }
            Poll::Ready(())
        })
        .await
    }

    /// Wakeups so far (eventfd plus ring): one per wait that a message (or the last sender's
    /// drop) ended. A measure of how well messages are batched. Needs the `metrics` feature.
    #[cfg(feature = "metrics")]
    #[cfg_attr(docsrs, doc(cfg(feature = "metrics")))]
    pub fn wakeups(&self) -> u64 {
        let s = self.stats();
        s.eventfd_wakeups + s.ring_wakeups
    }

    /// The state (and, with the `metrics` feature, the counters) of this channel.
    pub fn stats(&self) -> EventChannelStats {
        #[cfg(feature = "metrics")]
        let c = &self.shared.wake.counters;
        EventChannelStats {
            #[cfg(feature = "metrics")]
            eventfd_wakeups: c.eventfd_wakeups.load(Ordering::Relaxed),
            #[cfg(feature = "metrics")]
            ring_wakeups: c.ring_wakeups.load(Ordering::Relaxed),
            #[cfg(feature = "metrics")]
            full: c.full.load(Ordering::Relaxed),
            capacity: self.shared.queued.high_water.load(Ordering::Relaxed),
        }
    }

    /// Whether every sender was dropped (messages may still be queued).
    pub fn is_closed(&self) -> bool {
        self.shared.senders.load(Ordering::Acquire) == 0
    }
}

impl<T: Send + 'static> Drop for EventReceiver<T> {
    fn drop(&mut self) {
        self.shared.receiver_alive.store(false, Ordering::Release);
        self.shared.wake.waiting.store(false, Ordering::Relaxed);
        *self
            .shared
            .close_bell
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        // `rx` drops the queued messages; senders get `Closed` from now on.
        // Complete the armed wait now, rather than leaving it in the ring (or cancelling it).
        if self.read.is_some() {
            self.shared.wake.signal_fallback();
        }
        // The channel is closed: this thread's cached sender into it goes now.
        drop_dead_senders();
    }
}

impl<T: Send + 'static> fmt::Debug for EventReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventReceiver")
            .field("armed", &self.read.is_some())
            .finish_non_exhaustive()
    }
}

/// Run by miri (scripts/check/loom-miri.sh), which reports leaks; no ring (the eventfd only).
#[cfg(test)]
mod miri_tests {
    use std::sync::{mpsc, Barrier};

    use super::*;
    use crate::utils::test_pause::{sleep_on, PAUSE};

    /// A channel without a ring whose receiver "sleeps" on the eventfd, and its sender A, which
    /// has rung the receiver and is held inside `unpark`; the receiver has taken A's message and
    /// gone back to sleep, so with the waker it gave `poll_recv`.
    struct HeldRing {
        tx: EventSender<u32>,
        rx: EventReceiver<u32>,
        fd: std::os::fd::RawFd,
        resume: mpsc::Sender<()>,
        finish: mpsc::Sender<()>,
        a: std::thread::JoinHandle<()>,
    }

    fn held_ring() -> HeldRing {
        let (tx, mut rx) = EventChannelBuilder::new().build::<u32>().unwrap();
        let fd = rx.shared.wake.efd.as_raw_fd();
        assert!(rx.take(true).is_err(), "armed");
        let (reached_tx, reached) = mpsc::channel();
        let (resume, resume_rx) = mpsc::channel();
        let (finish, finish_rx) = mpsc::channel::<()>();
        let a_tx = tx.clone();
        let a = std::thread::spawn(move || {
            PAUSE.with(|p| *p.borrow_mut() = Some((reached_tx, resume_rx)));
            a_tx.send(1).unwrap();
            // Keeps this thread's cached sender: its drop would wake too.
            finish_rx.recv().unwrap();
        });
        reached.recv().unwrap();
        sleep_on(fd);
        assert!(matches!(rx.take(true), Ok(Some(1))));
        assert!(rx.take(true).is_err(), "armed again, A still inside unpark");
        HeldRing {
            tx,
            rx,
            fd,
            resume,
            finish,
            a,
        }
    }

    /// A sender that comes while an earlier one is still inside `unpark` wakes the receiver.
    #[test]
    fn send_during_a_held_unpark_wakes_the_receiver() {
        let HeldRing {
            tx,
            mut rx,
            fd,
            resume,
            finish,
            a,
        } = held_ring();
        let b_tx = tx.clone();
        let (sent, sent_rx) = mpsc::channel();
        let (b_finish, b_finish_rx) = mpsc::channel::<()>();
        let b = std::thread::spawn(move || {
            b_tx.send(2).unwrap();
            sent.send(()).unwrap();
            b_finish_rx.recv().unwrap();
        });
        sent_rx.recv().unwrap();
        // B's ring, with A still held.
        sleep_on(fd);
        assert!(matches!(rx.take(true), Ok(Some(2))));
        resume.send(()).unwrap();
        finish.send(()).unwrap();
        b_finish.send(()).unwrap();
        a.join().unwrap();
        b.join().unwrap();
        drop(tx);
    }

    /// The receiver is dropped while the clone of its task waker is published: the clone and what
    /// it holds are freed (miri fails the test on a leak), and the arena is let go.
    #[test]
    fn receiver_dropped_with_the_task_waker_published() {
        let HeldRing {
            tx,
            rx,
            resume,
            finish,
            a,
            ..
        } = held_ring();
        let arena = tx.arena();
        drop(rx);
        resume.send(()).unwrap();
        finish.send(()).unwrap();
        a.join().unwrap();
        drop(tx);
        assert_eq!(arena.ref_count(), 1, "the arena is still held");
    }

    /// The receiver protocol (`take(true)`, then sleep) against two sending threads, in whatever
    /// schedule miri's seed picks. A lost wakeup leaves every thread blocked.
    #[test]
    fn receiver_is_woken_by_every_burst() {
        const N: u32 = 6;
        let (tx, mut rx) = EventChannelBuilder::new().build::<u32>().unwrap();
        let fd = rx.shared.wake.efd.as_raw_fd();
        // The senders stay until the receiver has everything: dropping a thread's cached sender
        // wakes too, which would hide a lost wakeup.
        let done = Arc::new(Barrier::new(3));
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let tx = tx.clone();
                let done = done.clone();
                std::thread::spawn(move || {
                    for i in 0..N {
                        tx.send(i).unwrap();
                        std::thread::yield_now();
                    }
                    done.wait();
                })
            })
            .collect();
        let mut got = 0;
        while got < 2 * N {
            match rx.take(true) {
                Ok(Some(_)) => got += 1,
                Ok(None) => panic!("closed with senders alive"),
                Err(()) => sleep_on(fd),
            }
        }
        done.wait();
        threads.into_iter().for_each(|t| t.join().unwrap());
        drop(tx);
    }

    /// A send caches this thread's sender into the channel; once the channel is closed (both
    /// orders of dropping the last `EventSender` and the receiver) that sender goes, so nothing
    /// but the test's own handle holds the arena (#1461).
    #[test]
    fn closed_channel_releases_cached_sender() {
        for receiver_first in [true, false] {
            let (tx, rx) = EventChannelBuilder::new().build::<u32>().unwrap();
            let arena = tx.arena();
            tx.send(1).unwrap();
            assert!(SENDERS.with(|c| c.borrow().contains_key(&tx.shared.id)));
            if receiver_first {
                drop(rx);
                drop(tx);
            } else {
                drop(tx);
                drop(rx);
            }
            assert_eq!(
                arena.ref_count(),
                1,
                "receiver first: {receiver_first}: the arena is still held"
            );
        }
    }
}
