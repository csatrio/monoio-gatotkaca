// Currently, rust warns when an unsafe fn contains an unsafe {} block. However,
// in the future, this will change to the reverse. For now, suppress this
// warning and generally stick with being explicit about unsafety.
#![allow(unused_unsafe)]

//! Time driver

mod entry;
pub(crate) use self::entry::TimerEntry;
use self::entry::{EntryList, TimerHandle, TimerShared};

mod handle;
pub(crate) use self::handle::Handle;

mod wheel;

pub(super) mod sleep;

#[cfg(all(test, feature = "sync"))]
mod thread_tests;

#[cfg(all(test, feature = "sync", loom))]
mod loom_tests;

use std::{
    fmt, io,
    ptr::NonNull,
    sync::{atomic::Ordering::Relaxed, Arc, OnceLock},
    task::Waker,
};

// loom atomics under `--cfg loom` (`loom_tests`), like the entries' state words.
#[cfg(loom)]
use loom::sync::atomic::{AtomicBool, AtomicU64};
#[cfg(not(loom))]
use std::sync::atomic::{AtomicBool, AtomicU64};

use crate::{
    driver::{ring::RingId, Driver},
    time::{Clock, Duration, Instant},
    utils::spin_lock::SpinLock,
};

/// Time implementation that drives [`Sleep`][sleep], [`Interval`][interval],
/// and [`Timeout`][timeout].
///
/// A `Driver` instance tracks the state necessary for managing time and
/// notifying the [`Sleep`][sleep] instances once their deadlines are reached.
///
/// It is expected that a single instance manages many individual
/// [`Sleep`][sleep] instances. Like the runtime it belongs to, it runs on one
/// thread; with the `sync` feature, timers of other threads may unlink themselves
/// from its wheel (see `entry.rs`, "Threads").
///
/// After creating the `Driver` instance, the caller must repeatedly call `park`
/// or `park_timeout`. The time driver will perform no work unless `park` or
/// `park_timeout` is called repeatedly.
///
/// The driver has a resolution of one millisecond. Any unit of time that falls
/// between milliseconds are rounded up to the next millisecond.
///
/// # Implementation
///
/// The time driver is based on the [paper by Varghese and Lauck][paper].
///
/// A hashed timing wheel is a vector of slots, where each slot handles a time
/// slice. As time progresses, the timer walks over the slot for the current
/// instant, and processes each entry for that slot. When the timer reaches the
/// end of the wheel, it starts again at the beginning.
///
/// The implementation maintains six wheels arranged in a set of levels. As the
/// levels go up, the slots of the associated wheel represent larger intervals
/// of time. At each level, the wheel has 64 slots. Each slot covers a range of
/// time equal to the wheel at the lower level. At level zero, each slot
/// represents one millisecond of time.
///
/// The wheels are:
///
/// * Level 0: 64 x 1 millisecond slots.
/// * Level 1: 64 x 64 millisecond slots.
/// * Level 2: 64 x ~4 second slots.
/// * Level 3: 64 x ~4 minute slots.
/// * Level 4: 64 x ~4 hour slots.
/// * Level 5: 64 x ~12 day slots.
///
/// When the timer processes entries at level zero, it will notify all the
/// `Sleep` instances as their deadlines have been reached. For all higher
/// levels, all entries will be redistributed across the wheel at the next level
/// down. Eventually, as time progresses, entries with [`Sleep`][sleep]
/// instances will either be canceled (dropped) or their associated entries will
/// reach level zero and be notified.
///
/// The wheel only moves when a timer is due: the driver keeps the earliest
/// tick at which anything can happen (`next_wake`) and, per park and per
/// cold-path submit, compares the clock against it. Without a registered
/// timer it does not read the clock at all.
///
/// [paper]: http://www.cs.columbia.edu/~nahum/w6998/papers/ton97-timing-wheels.pdf
/// [sleep]: crate::time::Sleep
/// [timeout]: crate::time::Timeout
/// [interval]: crate::time::Interval
#[derive(Debug)]
pub struct TimeDriver<D: 'static> {
    /// Shared state
    pub(crate) handle: Handle,

    /// Parker to delegate to
    park: D,
}

/// The longest time a coarse deadline can be set ahead: about 30 years, like
/// `Instant::far_future`.
const MAX_TICKS_AHEAD: u64 = 86400 * 365 * 30 * 1000;

/// The number of ticks (milliseconds) that cover `d`, rounded up, at most `MAX_TICKS_AHEAD`.
/// For `TimerEntry::{new_coarse, reset_coarse}`.
#[inline]
pub(crate) fn duration_to_ticks(d: Duration) -> u64 {
    let ms = d
        .as_secs()
        .saturating_mul(1000)
        .saturating_add(d.subsec_nanos().div_ceil(1_000_000) as u64);
    ms.min(MAX_TICKS_AHEAD)
}

/// `(inserts, removes)` the owners of timers caused in this thread's wheels, see `wheel::OPS`.
#[cfg(test)]
pub(crate) fn wheel_ops() -> (u64, u64) {
    wheel::OPS.with(|ops| ops.get())
}

/// The start of tick 0, one for the process: every wheel counts ticks (milliseconds) from it,
/// so a timer keeps its expiration when it moves to another runtime's wheel.
///
/// Always a real instant (never a paused clock's): `Clock::new` takes it before its own base, so
/// virtual time, which only moves forward from a base, is never before it.
pub(crate) fn epoch() -> Instant {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    *EPOCH.get_or_init(|| Instant::from_std(std::time::Instant::now()))
}

/// The tick a timer for the instant `t` expires at: `t` rounded up to the end of its
/// millisecond.
#[inline]
pub(crate) fn deadline_to_tick(t: Instant) -> u64 {
    instant_to_ticks(t).1
}

/// The tick of the instant `t`, rounded down and rounded up, with one subtraction. An instant
/// before the epoch is tick 0; one that is more milliseconds away than a `u64` holds is the
/// last tick.
#[inline]
fn instant_to_ticks(t: Instant) -> (u64, u64) {
    let dur: Duration = t
        .checked_duration_since(epoch())
        .unwrap_or_else(|| Duration::from_secs(0));
    let ms = dur
        .as_secs()
        .saturating_mul(1000)
        .saturating_add(dur.subsec_millis() as u64);
    // A started millisecond counts for the deadline tick.
    let partial = dur.subsec_nanos() > dur.subsec_millis() * 1_000_000;

    (ms, ms.saturating_add(partial as u64))
}

/// A structure which handles conversion from Instants to u64 timestamps.
#[derive(Debug, Clone)]
struct ClockTime {
    clock: super::clock::Clock,
}

impl ClockTime {
    pub(self) fn new(clock: Clock) -> Self {
        Self { clock }
    }

    pub(self) fn tick_to_duration(&self, t: u64) -> Duration {
        Duration::from_millis(t)
    }

    pub(self) fn now(&self) -> u64 {
        instant_to_ticks(self.clock.now()).0
    }
}

/// The coarse clock behind [`Instant::recent`], one per thread: the latest clock value a timer
/// driver or `recent()` read on this thread. Every timer-enabled runtime on the thread marks it
/// stale once per park and once per cold-path submit, so a fresh value lags the real clock by
/// less than one round of tasks. Only meaningful on a thread that runs a timer-enabled runtime
/// (elsewhere `Instant::recent` is `Instant::now`).
pub(crate) mod coarse {
    use std::cell::Cell;

    use crate::time::Instant;

    struct Coarse {
        /// `deadline_to_tick(now)`, at least 1; 0 marks `now` as stale.
        tick: Cell<u64>,
        /// The clock value; `Some` while `tick` is not 0.
        now: Cell<Option<Instant>>,
    }

    thread_local! {
        static COARSE: Coarse = const {
            Coarse {
                tick: Cell::new(0),
                now: Cell::new(None),
            }
        };
    }

    /// Reads the clock and keeps the value as the coarse clock. Returns its tick rounded down
    /// (as the wheel wants it).
    fn read_into(c: &Coarse) -> u64 {
        let now = super::super::clock::now();
        let (tick, deadline_tick) = super::instant_to_ticks(now);
        c.now.set(Some(now));
        c.tick.set(deadline_tick.max(1));
        tick
    }

    /// Reads the clock (see `read_into`).
    pub(super) fn read_clock() -> u64 {
        COARSE.with(read_into)
    }

    /// One store; the next `recent()` (or the driver, if a timer is pending) reads the clock.
    #[inline]
    pub(crate) fn mark_stale() {
        let _ = COARSE.try_with(|c| c.tick.set(0));
    }

    /// `deadline_to_tick(recent())`: the coarse clock as a tick, rounded up. At least 1.
    #[inline]
    pub(crate) fn recent_tick() -> u64 {
        COARSE.with(|c| match c.tick.get() {
            0 => {
                read_into(c);
                c.tick.get()
            }
            tick => tick,
        })
    }

    /// The coarse clock, see [`Instant::recent`].
    #[inline]
    pub(crate) fn recent() -> Instant {
        COARSE.with(|c| {
            if c.tick.get() == 0 {
                read_into(c);
            }
            c.now.get().expect("read above")
        })
    }
}

/// Timer state shared between the `TimeDriver` and every `Handle` (one per timer entry).
struct Inner {
    /// Timing backend in use.
    time_source: ClockTime,

    /// The ring (runtime id) whose thread runs this wheel.
    ring: RingId,

    /// A tick that is not later than the expiration of any registered timer, or 0 without one.
    ///
    /// It is a lower bound, not the exact minimum: registering a timer lowers it, removing one
    /// leaves it alone, and it is exact again after each `process_at_time`. The driver reads the
    /// clock and looks at the wheel only when this tick is reached, so a park or a cold-path
    /// submit with nothing due costs one load (no timer) or one clock read (timers pending).
    /// Written only under the wheel's lock; read by the driver without it (a timer another
    /// thread registers earlier wakes the driver, see `Handle::wake_ring`).
    next_wake: AtomicU64,

    /// Timer wheel. Locked for every change of its lists, see `entry.rs`, "Threads".
    wheel: SpinLock<wheel::Wheel>,

    /// The `TimeDriver` is gone: nothing advances this wheel any more.
    gone: AtomicBool,

    /// `Handle::wake_ring` calls, for the loom models (no runtime to wake there).
    #[cfg(loom)]
    ring_wakes: loom::sync::atomic::AtomicUsize,
}

// ===== impl Driver =====

impl<D> TimeDriver<D>
where
    D: Driver + 'static,
{
    /// The wrapped driver, e.g. the `IoUringDriver` to reach its raw ring.
    pub fn inner(&self) -> &D {
        &self.park
    }

    /// Creates a new `Driver` instance that uses `park` to block the current
    /// thread and `time_source` to get the current time and convert to ticks.
    ///
    /// Specifying the source of time is useful when testing.
    pub(crate) fn new(park: D, clock: Clock, ring: RingId) -> TimeDriver<D> {
        let inner = Inner::new(ClockTime::new(clock), ring);

        TimeDriver {
            handle: Handle::new(Arc::new(inner)),
            park,
        }
    }

    fn park_internal(&self, limit: Option<Duration>) -> io::Result<()> {
        let inner = self.handle.get();

        let res = match inner.next_wake.load(Relaxed) {
            // No timer is registered: nothing to wake up for.
            0 => {
                if let Some(duration) = limit {
                    self.park.park_timeout(duration)
                } else {
                    self.park.park()
                }
            }
            // `when` may be earlier than the earliest timer (see `Inner::next_wake`). The wake-up
            // is then early once: `process_at_time` makes the bound exact.
            when => {
                // Not kept for `recent()`: the value is stale as soon as the wait returns.
                let now = inner.time_source.now();
                // Note that we effectively round up to 1ms here - this avoids
                // very short-duration microsecond-resolution sleeps that the OS
                // might treat as zero-length.
                let mut duration = inner.time_source.tick_to_duration(when.saturating_sub(now));

                if duration > Duration::from_millis(0) {
                    if let Some(limit) = limit {
                        duration = std::cmp::min(limit, duration);
                    }

                    #[cfg(feature = "test-util")]
                    if inner.time_source.clock.can_auto_advance() {
                        return self.park_auto_advance(duration);
                    }

                    self.park.park_timeout(duration)
                } else {
                    self.park.park_timeout(Duration::from_secs(0))
                }
            }
        };

        // Time passed in the wait. Then fire the timers that are due (also after a failed wait).
        coarse::mark_stale();
        self.handle.process_if_due();

        res
    }

    /// The clock is paused and a timer is `duration` away: instead of sleeping, jump to it, but
    /// only when nothing can run. Completed IO and remote wakes are reaped first (a park that
    /// does not wait); if they, or anything else, made a task or the `block_on` future runnable,
    /// the clock stays where it is and the round runs (stricter than tokio, which only checks
    /// the driver's own wake-ups).
    #[cfg(feature = "test-util")]
    #[cold]
    fn park_auto_advance(&self, duration: Duration) -> io::Result<()> {
        let res = self.park.park_timeout(Duration::ZERO);
        let runnable = crate::task::waker_fn::poll_pending()
            || crate::runtime::CURRENT.try_with(|ctx| ctx.is_some_and(|c| !c.tasks.is_empty()));
        let clock = &self.handle.get().time_source.clock;
        // The wait reaped IO: a `spawn_blocking` may have started or the clock resumed.
        if !runnable && clock.can_auto_advance() {
            let _ = clock.advance(duration);
        }
        coarse::mark_stale();
        self.handle.process_if_due();
        res
    }
}

impl Handle {
    /// After the clock moved (`time::advance`): fire every timer due by the new time, in
    /// deadline order, and move the wheel to it (a timer registered later with an earlier
    /// deadline then fires at once).
    #[cfg(feature = "test-util")]
    pub(crate) fn fire_at_now(&self) {
        coarse::mark_stale();
        let now = coarse::read_clock();
        self.process_at_time(now);
    }

    /// Fire due timers, cheaply: no clock read without pending timers, no wheel poll before the
    /// earliest deadline (`next_wake` is never later than it).
    pub(self) fn process_if_due(&self) {
        let next = self.get().next_wake.load(Relaxed);
        if next == 0 {
            return;
        }
        let now = coarse::read_clock();
        if now >= next {
            self.process_at_time(now);
        }
    }

    /// Advances the wheel to `now`, fires what is due and makes `next_wake` exact.
    ///
    /// One entry per lock: each is fired under the wheel's lock, and its waker is woken (or
    /// dropped) after the lock is released, before the next entry is fired. A wake may run code
    /// that creates, resets or drops timers, also ones that wait on the wheel's pending list in
    /// this pass (a disarm then still keeps them from firing).
    #[cold]
    pub(self) fn process_at_time(&self, now: u64) {
        let inner = self.get();
        loop {
            let fired = {
                let mut wheel = inner.wheel.lock();
                // Time went backwards! This normally shouldn't happen as the Rust language
                // guarantees that an Instant is monotonic, but can happen when running Linux in
                // a VM on a Windows host due to std incorrectly trusting the hardware clock to be
                // monotonic (tokio issue 3619).
                let now = now.max(wheel.elapsed());
                match wheel.poll(now) {
                    // SAFETY: popped from the pending list, under the lock.
                    Some(entry) => unsafe { entry.fire() },
                    None => {
                        let next = wheel.poll_at();
                        inner.next_wake.store(next.map_or(0, |t| t.max(1)), Relaxed);
                        break;
                    }
                }
            };
            if let (Some(waker), wake) = fired {
                if wake {
                    waker.wake();
                }
                // Else a disarmed `Deadline` left the wheel: its waker is dropped here.
            }
        }
    }

    /// Unlinks a registered timer from the wheel. No waker is invoked.
    ///
    /// SAFETY: `entry` must be registered with this driver (`TimerShared::is_registered`), and
    /// stay so until the lock is taken (its owner is local, or the caller checked under it).
    pub(self) unsafe fn remove(&self, entry: NonNull<TimerShared>) {
        unsafe { self.get().wheel.lock().remove(entry) };
    }

    /// Removes and re-adds an entry to the wheel. `wheel`: this handle's wheel if the caller
    /// holds its lock, else `None` (it is locked here).
    ///
    /// Returns the waker to wake once the lock is released (the tick has passed: the entry fired
    /// at once), and whether this moved `next_wake` earlier.
    ///
    /// SAFETY: The timer must be either unregistered, or registered with this
    /// driver, and the caller must hold the exclusive reference to its `TimerEntry`.
    pub(self) unsafe fn reregister(
        &self,
        wheel: Option<&mut wheel::Wheel>,
        new_tick: u64,
        entry: NonNull<TimerShared>,
    ) -> (Option<Waker>, bool) {
        let inner = self.get();
        let mut guard = None;
        let wheel = match wheel {
            Some(wheel) => wheel,
            None => &mut **guard.insert(inner.wheel.lock()),
        };
        unsafe {
            if entry.as_ref().is_registered() {
                wheel.remove(entry);
            }

            // Now that the entry is in no list, mint a handle to reinsert it.
            let entry = entry.as_ref().handle();

            entry.set_expiration(new_tick);

            match wheel.insert(entry) {
                Ok(_) => {
                    // Keep `next_wake` no later than any registered timer, so
                    // `process_if_due` never skips a due one.
                    let tick = new_tick.max(1);
                    let wake = inner.next_wake.load(Relaxed);
                    if wake == 0 || tick < wake {
                        inner.next_wake.store(tick, Relaxed);
                        (None, true)
                    } else {
                        (None, false)
                    }
                }
                // The timer fired as a result of the reregistration. The caller wakes the waker:
                // this is needed because we might reset _after_ a poll, and otherwise the task
                // won't be awoken to poll again.
                Err((entry, super::error::InsertError::Elapsed)) => (entry.fire().0, false),
            }
        }
    }
}

impl<D: 'static> Drop for TimeDriver<D> {
    /// Runs before the wrapped driver (`park`) drops, so the IO driver is still there for what
    /// the tasks dropped here own. See `Handle::shutdown`.
    fn drop(&mut self) {
        self.handle.shutdown();
    }
}

impl Handle {
    /// The driver's drop: the wheel's runtime is gone.
    ///
    /// Every entry still registered here gives up its waker, which is woken with this runtime's
    /// wakes dropped (`task::drop_wakes_of`, as in the IO driver's drain): a task parked only on
    /// a timer is held by nothing else, so its last reference goes and with it the task's
    /// future, its `Sleep`s and what it owns (issue #63: before, the entry kept the waker, the
    /// waker the task, the task the entry). A waker of another runtime's task is woken as
    /// usual: polled again, its timer moves to that runtime's wheel or panics (see `entry.rs`,
    /// "Threads"), it does not wait forever.
    ///
    /// The entries stay registered at their ticks (only their wakers are taken), so a `Sleep`
    /// or an armed `Deadline` that moves to another runtime later still fires there on time.
    /// `gone` is set under the wheel's lock: an owner polling in place on another thread
    /// re-checks it under the same lock, so it cannot store a waker after this sweep.
    pub(self) fn shutdown(&self) {
        let inner = self.get();
        let wakers = {
            let mut wheel = inner.wheel.lock();
            inner.gone.store(true, Relaxed);
            let mut wakers = Vec::new();
            wheel.for_each_entry(|entry| {
                // SAFETY: linked into this wheel, which is locked. No owner is local: an owner
                // is local only inside this runtime's `block_on` (its ring is current there),
                // and the runtime is being dropped (the loom models' wheels have no runtime).
                if let Some(waker) = unsafe { entry.take_waker() } {
                    wakers.push(waker);
                }
            });
            wakers
        };
        // No lock or borrow is held: a task dropped here drops its `TimerEntry`, which unlinks
        // itself from this wheel under its lock. The deferred task drops run at the end of the
        // scope.
        crate::task::drop_wakes_of(inner.ring, || wakers.into_iter().for_each(Waker::wake));
    }
}

impl<D> Driver for TimeDriver<D>
where
    D: Driver + 'static,
{
    fn with<R>(&self, f: impl FnOnce() -> R) -> R {
        self.park.with(f)
    }

    fn submit(&self) -> io::Result<()> {
        let res = self.park.submit();
        // A round of tasks ended: the coarse clock is read again by whoever needs it first.
        coarse::mark_stale();
        // The runtime takes this path instead of `park` when ready tasks remain after a round (for
        // example with `task_budget`), and under saturation it may never park. Fire due timers here
        // too, or they would wait until the ready queue empties.
        self.handle.process_if_due();
        res
    }

    fn park(&self) -> io::Result<()> {
        self.park_internal(None)
    }

    #[cfg(feature = "sync")]
    type Unpark = D::Unpark;

    fn park_timeout(&self, duration: Duration) -> io::Result<()> {
        self.park_internal(Some(duration))
    }

    #[cfg(feature = "sync")]
    fn unpark(&self) -> Self::Unpark {
        self.park.unpark()
    }

    fn finish_marked_ops(&self) {
        self.park.finish_marked_ops()
    }
}

impl<D: std::os::unix::io::AsRawFd> std::os::unix::io::AsRawFd for TimeDriver<D> {
    fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
        self.park.as_raw_fd()
    }
}

// ===== impl Inner =====

impl Inner {
    pub(self) fn new(time_source: ClockTime, ring: RingId) -> Self {
        let elapsed = time_source.now();
        Inner {
            time_source,
            ring,
            next_wake: AtomicU64::new(0),
            wheel: SpinLock::new(wheel::Wheel::new(elapsed)),
            gone: AtomicBool::new(false),
            #[cfg(loom)]
            ring_wakes: loom::sync::atomic::AtomicUsize::new(0),
        }
    }
}

#[cfg(all(test, feature = "sync", loom))]
impl Handle {
    /// A wheel without a driver or runtime, at the tick `elapsed`, for the loom models: they run
    /// it with `process_at_time` themselves. `ring` must not be the current thread's (none, on a
    /// model thread), so every entry takes the foreign-thread path.
    pub(super) fn for_model(ring: RingId, elapsed: u64) -> Handle {
        Handle::new(Arc::new(Inner {
            time_source: ClockTime::new(Clock::new(crate::time::clock::ClockConfig::default())),
            ring,
            next_wake: AtomicU64::new(0),
            wheel: SpinLock::new(wheel::Wheel::new(elapsed)),
            gone: AtomicBool::new(false),
            ring_wakes: loom::sync::atomic::AtomicUsize::new(0),
        }))
    }
}

impl fmt::Debug for Inner {
    fn fmt(&self, fmt: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt.debug_struct("Inner").finish()
    }
}
