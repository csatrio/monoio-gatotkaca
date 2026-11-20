//! Timer state structures.
//!
//! This module contains the heart of the intrusive timer implementation.
//!
//! # Ground rules
//!
//! A timer is a [`TimerShared`] that lives inside its owner's [`TimerEntry`] (which is inside a
//! `Sleep` or a `Deadline`). While it is registered, a wheel links it into one of its lists
//! through a raw pointer, so the entry must stay pinned and must be unlinked before it goes
//! away.
//!
//! # Threads
//!
//! Every timer-enabled runtime has its own wheel, run by the runtime's thread, behind a lock.
//! With the `sync` feature a timer may move to another thread (tokio's `Sleep` is `Send`); the
//! rules that keep that sound, and the single-thread case free of atomic read-modify-writes
//! except for the lock itself:
//!
//! - The wheel's lists, and the `pointers` and `cached_when` of the entries in them, change
//!   only under the wheel's lock. The wheel fires entries under it (state and waker taken) and
//!   wakes them after releasing it. No waker is woken or dropped under the lock (either may run
//!   any code, timers included); the only foreign call there is a waker clone, when the owner
//!   polls in place.
//! - The owner (`Pin<&mut TimerEntry>`) reads and writes the state and the waker without the
//!   lock while the entry's wheel is the current runtime's ("local"): that wheel runs on this
//!   thread, so it never runs at the same time. Inserting and removing still lock, since other
//!   threads may unlink their own entries from this wheel at any moment.
//! - On another thread, the owner first moves the entry to the current runtime's wheel
//!   ([`TimerEntry::localize`]: unlink from the old wheel under its lock, register on the new
//!   one), so a `Sleep` polled on runtime B (with the timer enabled) is fired by B, also after A
//!   is gone. On a thread without a timer-enabled runtime the owner works on the old wheel in
//!   place, under its lock, and wakes that runtime when it moved the wheel's next deadline
//!   earlier; the timer then fires when that runtime runs (as with tokio's current-thread
//!   runtime outside `block_on`), and polling or resetting it there panics once that runtime is
//!   gone (as tokio's timers do after a shutdown) instead of waiting forever. `disarm` always
//!   works in place (nothing to move for a timer that will not fire).
//! - Dropped on another thread, the entry is unlinked under its wheel's lock.
//! - `&TimerEntry` methods only load the state, an atomic.
//!
//! Ticks are milliseconds since one process-wide epoch, so every wheel reads them the same and
//! an entry keeps its expiration when it moves.
//!
//! # State field
//!
//! `state` holds either the tick at which the timer expires (its *true* expiration), or one of
//! the flag values below: never registered, on the wheel's pending list, or fired.
//!
//! # Cached vs true expiration
//!
//! `cached_when` is the tick of the wheel slot the entry is linked into (the wheel needs it to
//! find the list when the entry is removed). The *true* expiration in `state` may be any tick
//! that is not earlier than it:
//!
//! - Moving a registered timer to a tick `>= cached_when` is one store (`move_expiration`). The
//!   entry stays where it is. When the driver reaches the slot, it compares against the true
//!   expiration and puts the entry into the slot it now belongs to (`mark_pending` fails with
//!   the new tick).
//! - Only a tick before `cached_when` needs the wheel at once: remove and insert.
//!
//! # Disarmed entries (`Deadline`)
//!
//! A [`Deadline`](crate::time::Deadline) that is disarmed while registered gets the true
//! expiration `STATE_NEVER`, again one store. If it is armed again before the wheel reaches its
//! slot, that is a third store. Otherwise the wheel finds `STATE_NEVER` in the slot, puts the
//! entry on the pending list as `STATE_PENDING_SILENT`, and the driver deregisters it without
//! waking anybody (its state becomes `STATE_INIT`, "not registered, not fired").

use std::{
    cell::UnsafeCell,
    fmt,
    marker::PhantomPinned,
    pin::Pin,
    ptr::NonNull,
    sync::atomic::Ordering::Relaxed,
    task::{Context, Poll, Waker},
};

// Under loom (`time::driver::loom_tests`) the state words are loom atomics and the waker and
// list links loom-checked cells, so the model sees every access the owner and the wheel make.
#[cfg(loom)]
use loom::sync::atomic::AtomicU64;
#[cfg(not(loom))]
use std::sync::atomic::AtomicU64;

use super::{coarse, wheel::Wheel, Handle};
use crate::{
    time::Instant,
    utils::{cell, linked_list},
};

/// Not in the wheel, and fired: a `Sleep` that completed, a `Deadline` that expired while armed.
const STATE_DEREGISTERED: u64 = u64::MAX;
/// Not in the wheel, and not fired: a `Sleep` before its first poll, a disarmed `Deadline`.
const STATE_INIT: u64 = u64::MAX - 1;
/// On the wheel's pending list: it fires in the driver's current pass.
const STATE_PENDING_FIRE: u64 = u64::MAX - 2;
/// On the wheel's pending list, disarmed: the driver's current pass deregisters it silently.
const STATE_PENDING_SILENT: u64 = u64::MAX - 3;
/// Every state below this value is an expiration tick.
const STATE_MIN_VALUE: u64 = STATE_PENDING_SILENT;
/// The expiration tick of a registered, disarmed entry: later than every real tick.
const STATE_NEVER: u64 = u64::MAX - 4;
/// The latest tick a timer can be set to.
pub(super) const MAX_TICK: u64 = STATE_NEVER - 1;

/// A timer entry.
///
/// This is the handle to a timer that is controlled by the requester of the
/// timer. As this participates in intrusive data structures, it must be pinned
/// before polling.
#[derive(Debug)]
pub(crate) struct TimerEntry {
    /// The wheel the entry is registered with (or was last, or was made for). The reference
    /// keeps the wheel alive for as long as the entry may be linked into it, also when the
    /// entry outlives the runtime.
    driver: Handle,
    /// The state the wheel sees. It is part of an intrusive linked list, so the wheel holds
    /// pointers to it while this entry is registered.
    inner: UnsafeCell<TimerShared>,
    /// Ensure the type is !Unpin
    _m: PhantomPinned,
}

// SAFETY: see "Threads" in the module docs. Another thread reaches the shared state either as
// the owner (`Pin<&mut Self>`, which moves the entry to its own wheel or holds the wheel's
// lock) or through `&self`, which only loads atomics. Without `sync` timers stay on their
// thread (wakers may not cross threads there).
#[cfg(feature = "sync")]
unsafe impl Send for TimerEntry {}
#[cfg(feature = "sync")]
unsafe impl Sync for TimerEntry {}

/// An TimerHandle is the (non-enforced) "unique" pointer from the driver to the
/// timer entry. Generally, at most one TimerHandle exists for a timer at a time
/// (enforced by the timer state machine).
///
/// SAFETY: An TimerHandle is essentially a raw pointer, and the usual caveats
/// of pointer safety apply. In particular, TimerHandle does not itself enforce
/// that the timer does still exist; however, normally an TimerHandle is created
/// immediately before registering the timer, and is consumed when firing the
/// timer, to help minimize mistakes. Still, because TimerHandle cannot enforce
/// memory safety, all operations are unsafe.
#[derive(Debug)]
pub(crate) struct TimerHandle {
    inner: NonNull<TimerShared>,
}

pub(super) type EntryList = crate::utils::linked_list::LinkedList<TimerShared, TimerShared>;

/// The state of a timer, shared between its owner (`TimerEntry`) and the wheel.
///
/// 48 bytes, alignment 8: everything `poll`, `fire` and the wheel touch is within one cache
/// line's worth of memory. The atomics are only ever loaded and stored (no read-modify-write):
/// who may write when is decided by the rules in the module docs, the atomics only make the
/// `&self` reads from other threads well defined.
pub(crate) struct TimerShared {
    /// The true expiration tick, or one of the `STATE_*` flags. Written by the owner (register,
    /// lazy reset) and by the wheel (pending, fired).
    state: AtomicU64,

    /// The tick of the wheel slot this entry is linked into (`u64::MAX`: the pending list). Valid
    /// only while registered; owned by the wheel. Before the first registration of a coarse
    /// timer it carries the tick to register at (0: none).
    cached_when: AtomicU64,

    /// A link within the doubly-linked list of timers on a particular level and
    /// slot. Valid only while registered. Only touched under the wheel's lock.
    pointers: cell::UnsafeCell<linked_list::Pointers<TimerShared>>,

    /// The waker of the task that last got `Pending` from this timer.
    waker: cell::UnsafeCell<Option<Waker>>,

    _p: PhantomPinned,
}

impl fmt::Debug for TimerShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerShared")
            .field("state", &self.state())
            .field("cached_when", &self.cached_when())
            .finish()
    }
}

impl TimerShared {
    fn new(state: u64) -> Self {
        Self {
            state: AtomicU64::new(state),
            cached_when: AtomicU64::new(0),
            pointers: cell::UnsafeCell::new(linked_list::Pointers::new()),
            waker: cell::UnsafeCell::new(None),
            _p: PhantomPinned,
        }
    }

    #[inline]
    fn state(&self) -> u64 {
        self.state.load(Relaxed)
    }

    #[inline]
    fn set_state(&self, state: u64) {
        self.state.store(state, Relaxed);
    }

    /// Gets the cached time-of-expiration value
    #[inline]
    pub(super) fn cached_when(&self) -> u64 {
        self.cached_when.load(Relaxed)
    }

    #[inline]
    fn set_cached_when(&self, tick: u64) {
        self.cached_when.store(tick, Relaxed);
    }

    /// Gets the true time-of-expiration value, and copies it into the cached
    /// time-of-expiration value.
    ///
    /// SAFETY: Must be called when this entry is not in any timer wheel lists, with the wheel
    /// locked.
    pub(super) unsafe fn sync_when(&self) -> u64 {
        let true_when = self.true_when();

        self.set_cached_when(true_when);

        true_when
    }

    /// Returns the true time-of-expiration value. Only for an entry whose state is a tick.
    pub(super) fn true_when(&self) -> u64 {
        let state = self.state();
        debug_assert!(state < STATE_MIN_VALUE, "timer is not scheduled");
        state
    }

    /// Sets the true time-of-expiration value, even if it is less than the
    /// current expiration or the timer is deregistered.
    ///
    /// SAFETY: Must only be called with the entry not in the timer wheel, with the wheel locked.
    pub(super) unsafe fn set_expiration(&self, t: u64) {
        debug_assert!(t < STATE_MIN_VALUE);
        self.set_state(t);
        self.set_cached_when(t);
    }

    /// Moves the true time-of-expiration to `t` if the entry can stay in its wheel slot: it is
    /// in one, and `t` is not before the slot's tick.
    ///
    /// Returns `false` without changing anything otherwise (not registered, on the pending list,
    /// or `t` is earlier than the slot). The entry must be re-registered then.
    ///
    /// Owner only: local, or with the wheel locked.
    #[inline]
    fn move_expiration(&self, t: u64) -> bool {
        debug_assert!(t <= MAX_TICK);
        if self.state() >= STATE_MIN_VALUE || t < self.cached_when() {
            return false;
        }
        self.set_state(t);
        true
    }

    /// Disarms the entry: it will not fire, and nobody is woken, until its expiration is set
    /// again. Owner only: local, or with the wheel locked.
    #[inline]
    fn disarm(&self) {
        let state = self.state();
        if state < STATE_MIN_VALUE {
            // In a wheel slot. It stays there (`STATE_NEVER` is later than the slot's tick).
            self.set_state(STATE_NEVER);
        } else if state == STATE_DEREGISTERED {
            // Expired: forget that.
            self.set_state(STATE_INIT);
        } else if state == STATE_PENDING_FIRE {
            // From a waker that runs inside the driver's pass, or from the owner on another
            // thread while the wheel's pass is between two batches.
            self.set_state(STATE_PENDING_SILENT);
        }
    }

    /// Whether a fire would be reported: the entry is scheduled (or about to fire) and not
    /// disarmed, or it already fired.
    fn is_armed(&self) -> bool {
        let state = self.state();
        state < STATE_NEVER || state == STATE_PENDING_FIRE || state == STATE_DEREGISTERED
    }

    /// Returns a TimerHandle for this timer.
    pub(super) fn handle(&self) -> TimerHandle {
        TimerHandle {
            inner: NonNull::from(self),
        }
    }

    /// Whether the entry is linked into the wheel (a slot or the pending list).
    pub(super) fn is_registered(&self) -> bool {
        self.state() <= STATE_PENDING_FIRE
    }

    /// `Ready` once the timer fired. Otherwise remembers the waker for `fire`, unless the entry
    /// is disarmed: nothing will fire then. Returns the waker it replaced, to be dropped by the
    /// caller after it released the wheel's lock (dropping a waker may run any code).
    ///
    /// Owner only: local, or with the wheel locked.
    #[inline]
    fn poll(&self, waker: &Waker) -> (Poll<()>, Option<Waker>) {
        let state = self.state();
        if state == STATE_DEREGISTERED {
            return (Poll::Ready(()), None);
        }
        if state < STATE_NEVER || state == STATE_PENDING_FIRE {
            return (Poll::Pending, self.register_waker(waker));
        }
        (Poll::Pending, None)
    }

    /// Stores `waker` unless the stored one already wakes the same task. Returns the replaced
    /// one.
    #[inline]
    fn register_waker(&self, waker: &Waker) -> Option<Waker> {
        // SAFETY: the owner's access (see `poll`); the reference ends before the cell is written,
        // and `same_waker` only compares pointers (it calls nothing).
        let same = self
            .waker
            .with(|w| unsafe { (*w).as_ref() }.map(|old| same_waker(old, waker)));
        match same {
            // A timer made for one request: its first `Pending`.
            None => {
                // The clone is a call into the waker's vtable; it happens before the cell is
                // touched.
                let new = waker.clone();
                // SAFETY: as above; the stored `None` needs no drop.
                self.waker.with_mut(|w| unsafe { *w = Some(new) });
                None
            }
            Some(true) => None,
            Some(false) => self.replace_waker(waker),
        }
    }

    /// Another task polls the timer now.
    #[cold]
    fn replace_waker(&self, waker: &Waker) -> Option<Waker> {
        // The clone is a call into the waker's vtable; it happens before the cell is touched.
        let new = waker.clone();
        // SAFETY: the owner's access (see `poll`).
        self.waker.with_mut(|w| unsafe { (*w).replace(new) })
    }

    /// Marks this timer as being moved to the pending list, if its scheduled
    /// time is not after `not_after`, or if it is disarmed.
    ///
    /// If the timer is scheduled for a time after `not_after`, returns an Err
    /// containing the current scheduled time.
    ///
    /// The wheel only, under its lock.
    fn mark_pending(&self, not_after: u64) -> Result<(), u64> {
        let cur_state = self.state();

        debug_assert!(cur_state < STATE_MIN_VALUE);

        if cur_state > not_after {
            if cur_state == STATE_NEVER {
                // Disarmed and not armed again in time: it leaves the wheel.
                self.set_state(STATE_PENDING_SILENT);
                return Ok(());
            }
            return Err(cur_state);
        }

        self.set_state(STATE_PENDING_FIRE);
        Ok(())
    }

    /// Takes the entry out of the driver's hands: it is fired (`STATE_DEREGISTERED`), or, if it
    /// was disarmed, silently deregistered (`STATE_INIT`). Does nothing if it is not registered.
    ///
    /// Returns the waker and whether to wake it. Either way the caller lets go of it only after
    /// it released the wheel: waking, and also dropping the last waker of a task, may run code
    /// that uses timers or frees this entry.
    ///
    /// The wheel only, under its lock, after the entry left its lists.
    fn fire(&self) -> (Option<Waker>, bool) {
        let state = self.state();
        if state >= STATE_INIT {
            return (None, false);
        }
        // SAFETY: under the wheel's lock; the owner touches the waker only when local (this
        // thread, not now) or under the same lock.
        let waker = self.waker.with_mut(|w| unsafe { (*w).take() });
        if state == STATE_PENDING_SILENT {
            self.set_state(STATE_INIT);
            return (waker, false);
        }

        self.set_state(STATE_DEREGISTERED);

        (waker, true)
    }

    /// Takes the entry off the wheel `wheel` (locked by the caller) for a move to another one.
    /// Returns the tick to register it at there, if it was scheduled; a fire that was already
    /// due counts as fired, a disarmed entry ends up not registered.
    ///
    /// SAFETY: `wheel` must be the wheel the entry is registered with, if it is.
    unsafe fn detach(&self, wheel: &mut Wheel) -> Option<u64> {
        let state = self.state();
        if state > STATE_PENDING_FIRE {
            // Not registered (`STATE_INIT`, `STATE_DEREGISTERED`).
            return None;
        }
        unsafe { wheel.remove(NonNull::from(self)) };
        match state {
            STATE_PENDING_FIRE => {
                self.set_state(STATE_DEREGISTERED);
                None
            }
            STATE_NEVER | STATE_PENDING_SILENT => {
                self.set_state(STATE_INIT);
                None
            }
            tick => {
                // Registered again right away by the caller (it is not linked anywhere now).
                self.set_state(STATE_INIT);
                Some(tick)
            }
        }
    }
}

/// Whether `a` and `b` wake the same task.
///
/// Same data pointer and same vtable. This runtime's task wakers take their vtable from one
/// `#[inline(never)]` function per task type (`task/waker.rs`, `vtable`), so a task's waker and
/// its clones share the vtable address and the pointer comparison decides. The content
/// comparison (four function pointers) is the fallback for wakers whose vtable is a promoted
/// constant emitted once per inlining site, as this runtime's used to be: without it a timer
/// polled once per request would clone a waker and drop one on every poll.
#[inline]
fn same_waker(a: &Waker, b: &Waker) -> bool {
    a.data() == b.data() && (std::ptr::eq(a.vtable(), b.vtable()) || a.vtable() == b.vtable())
}

unsafe impl linked_list::Link for TimerShared {
    type Handle = TimerHandle;

    type Target = TimerShared;

    fn as_raw(handle: &Self::Handle) -> NonNull<Self::Target> {
        handle.inner
    }

    unsafe fn from_raw(ptr: NonNull<Self::Target>) -> Self::Handle {
        TimerHandle { inner: ptr }
    }

    unsafe fn pointers(
        target: NonNull<Self::Target>,
    ) -> NonNull<linked_list::Pointers<Self::Target>> {
        // SAFETY: the caller (the wheel's list) passes a pointer to a live, pinned entry: one it
        // links or that is linked into one of its lists, which the entry's owner unlinks under
        // the wheel's lock before it goes away. `with_mut` only yields the field's address, never
        // null.
        // Under loom this counts as a write of the links: the list works on them through the
        // pointer right after (always under the wheel's lock).
        unsafe { NonNull::new_unchecked(target.as_ref().pointers.with_mut(|p| p)) }
    }
}

// ===== impl Entry =====

impl TimerEntry {
    /// An entry that is not registered yet. The first `poll_elapsed` (or `reset`) registers it.
    pub(crate) fn new(driver: Handle) -> Self {
        Self {
            driver,
            inner: UnsafeCell::new(TimerShared::new(STATE_INIT)),
            _m: PhantomPinned,
        }
    }

    fn inner(&self) -> &TimerShared {
        unsafe { &*self.inner.get() }
    }

    /// Whether the entry's wheel is the current runtime's: it runs on this thread, so the
    /// owner may use the state without its lock.
    #[inline]
    fn is_local(&self) -> bool {
        self.driver.ring() == Handle::current_ring()
    }

    /// Prepares an owner operation: `true` when the entry is local (moved to the current
    /// runtime's wheel first if it was on another one), `false` when this thread runs no timer:
    /// the operation then holds the lock of the entry's wheel.
    #[inline]
    fn localize(self: Pin<&mut Self>) -> bool {
        self.is_local() || self.relocate()
    }

    /// Moves the entry to the current runtime's wheel. `false` if there is none.
    #[cold]
    fn relocate(self: Pin<&mut Self>) -> bool {
        let Some(current) = Handle::current_for_entry() else {
            return false;
        };
        // SAFETY: nothing is moved out; the entry stays where it is pinned.
        let this = unsafe { self.get_unchecked_mut() };
        let tick = {
            let mut wheel = this.driver.lock();
            // SAFETY: the entry is registered with `this.driver`, if at all.
            unsafe { this.inner().detach(&mut wheel) }
        };
        this.driver = current;
        if let Some(tick) = tick {
            // SAFETY: not registered anywhere, and `this` is the exclusive owner.
            let (waker, _) = unsafe {
                this.driver
                    .reregister(None, tick, NonNull::from(this.inner()))
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        true
    }

    /// Whether the timer fired (and was not reset since).
    pub(crate) fn is_elapsed(&self) -> bool {
        self.inner().state() == STATE_DEREGISTERED
    }

    /// An entry that is not registered yet and knows its expiration already: the tick
    /// `ticks_from_recent` after the coarse clock. The first `poll_elapsed` registers it there.
    /// `driver` must be the current runtime's.
    pub(crate) fn new_coarse(driver: Handle, ticks_from_recent: u64) -> Self {
        let tick = coarse::recent_tick().saturating_add(ticks_from_recent);
        let this = Self::new(driver);
        // Not registered, so `cached_when` is free to carry the tick (never 0: `recent_tick` is
        // at least 1).
        this.inner().set_cached_when(tick.min(MAX_TICK));
        this
    }

    /// Moves the timer to `new_time`, registering it if it is not in the wheel.
    pub(crate) fn reset(self: Pin<&mut Self>, new_time: Instant) {
        let tick = super::deadline_to_tick(new_time);
        self.set_tick(|_| tick.min(MAX_TICK));
    }

    /// Moves the timer to the tick `ticks_from_recent` after the coarse clock
    /// ([`Instant::recent`]), registering it if it is not in the wheel. Never earlier than
    /// `recent() + ticks`, at most one tick later (both parts are rounded up).
    #[inline]
    pub(crate) fn reset_coarse(self: Pin<&mut Self>, ticks_from_recent: u64) {
        self.set_tick(|local| {
            // The coarse clock is kept by the timer-enabled runtime of this thread; without
            // one (`!local`) it is the clock itself.
            let now = if local {
                coarse::recent_tick()
            } else {
                super::deadline_to_tick(Instant::now()).max(1)
            };
            now.saturating_add(ticks_from_recent).min(MAX_TICK)
        });
    }

    /// Moves the timer to `tick(local)`: one store if the entry can stay in its wheel slot, else
    /// it is (re)registered.
    #[inline]
    fn set_tick(mut self: Pin<&mut Self>, tick: impl FnOnce(bool) -> u64) {
        let local = self.as_mut().localize();
        let tick = tick(local);
        if local {
            if self.inner().move_expiration(tick) {
                return;
            }
            // SAFETY: the exclusive owner; the entry is registered with `self.driver` if at all.
            let (waker, _) = unsafe {
                self.driver
                    .reregister(None, tick, NonNull::from(self.inner()))
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        } else {
            self.set_tick_in_place(tick);
        }
    }

    /// `set_tick` on a thread without a timer: on the entry's wheel, under its lock.
    #[cold]
    #[track_caller]
    fn set_tick_in_place(&self, tick: u64) {
        self.driver.assert_running();
        let (waker, earlier) = {
            let mut wheel = self.driver.lock();
            if self.inner().move_expiration(tick) {
                return;
            }
            // SAFETY: as in `set_tick`, with the wheel locked.
            unsafe {
                self.driver
                    .reregister(Some(&mut wheel), tick, NonNull::from(self.inner()))
            }
        };
        if earlier {
            self.driver.wake_ring();
        }
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// See [`TimerShared::disarm`]. In place on any thread: a disarmed timer has nothing to
    /// move.
    #[inline]
    pub(crate) fn disarm(self: Pin<&mut Self>) {
        if self.is_local() {
            self.inner().disarm();
        } else {
            let _wheel = self.driver.lock();
            self.inner().disarm();
        }
    }

    /// See [`TimerShared::is_armed`].
    pub(crate) fn is_armed(&self) -> bool {
        self.inner().is_armed()
    }

    /// `Ready` once the timer fired. `deadline` is used to register the timer on its first poll
    /// (it cannot be registered before it is pinned), unless a `reset` already did or the entry
    /// was made by `new_coarse`.
    pub(crate) fn poll_elapsed(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        deadline: Instant,
    ) -> Poll<()> {
        if !self.as_mut().localize() {
            return self.poll_in_place(cx, Some(deadline));
        }
        if self.inner().state() == STATE_INIT {
            let tick = match self.inner().cached_when() {
                0 => super::deadline_to_tick(deadline).min(MAX_TICK),
                tick => tick,
            };
            // SAFETY: the exclusive owner, local; not registered.
            let (waker, _) = unsafe {
                self.driver
                    .reregister(None, tick, NonNull::from(self.inner()))
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
        self.inner().poll(cx.waker()).0
    }

    /// `Ready` once the timer fired while armed. Never registers the entry: that is `reset`'s
    /// and `reset_coarse`'s job (a `Deadline` is armed explicitly).
    #[inline]
    pub(crate) fn poll_fired(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if !self.as_mut().localize() {
            return self.poll_in_place(cx, None);
        }
        self.inner().poll(cx.waker()).0
    }

    /// `poll_elapsed` / `poll_fired` on a thread without a timer: on the entry's wheel, under
    /// its lock. `register`: the deadline to register an unregistered entry at.
    #[cold]
    #[track_caller]
    fn poll_in_place(&self, cx: &mut Context<'_>, register: Option<Instant>) -> Poll<()> {
        let state = self.inner().state();
        let waits = state < STATE_NEVER
            || state == STATE_PENDING_FIRE
            || (state == STATE_INIT && register.is_some());
        if waits {
            // It would wait for a fire that nothing will make.
            self.driver.assert_running();
        }
        let mut fired = None;
        let mut earlier = false;
        let (res, old) = {
            let mut wheel = self.driver.lock();
            if waits && self.driver.is_gone() {
                // The runtime went away after the check above, and its drop took the wakers
                // out: a waker stored now would never be woken. Panic as above.
                drop(wheel);
                Handle::panic_gone();
            }
            if let Some(deadline) = register {
                if self.inner().state() == STATE_INIT {
                    let tick = match self.inner().cached_when() {
                        0 => super::deadline_to_tick(deadline).min(MAX_TICK),
                        tick => tick,
                    };
                    // SAFETY: the exclusive owner, with the wheel locked; not registered.
                    (fired, earlier) = unsafe {
                        self.driver
                            .reregister(Some(&mut wheel), tick, NonNull::from(self.inner()))
                    };
                }
            }
            self.inner().poll(cx.waker())
        };
        drop(old);
        if earlier {
            self.driver.wake_ring();
        }
        if let Some(waker) = fired {
            waker.wake();
        }
        res
    }

    /// The tick of the wheel slot the entry sits in (valid while registered).
    #[cfg(test)]
    pub(crate) fn slot_tick(&self) -> u64 {
        self.inner().cached_when()
    }

    /// The ring of the wheel the entry is registered with (or was last).
    #[cfg(all(test, feature = "sync"))]
    pub(crate) fn wheel_ring(&self) -> crate::driver::ring::RingId {
        self.driver.ring()
    }
}

impl TimerHandle {
    pub(super) unsafe fn cached_when(&self) -> u64 {
        unsafe { self.inner.as_ref().cached_when() }
    }

    pub(super) unsafe fn sync_when(&self) -> u64 {
        unsafe { self.inner.as_ref().sync_when() }
    }

    /// Forcibly sets the true and cached expiration times to the given tick.
    ///
    /// SAFETY: The caller must ensure that the handle remains valid and that the timer is not in
    /// any wheel linked lists.
    pub(super) unsafe fn set_expiration(&self, tick: u64) {
        self.inner.as_ref().set_expiration(tick);
    }

    /// Attempts to mark this entry as pending. If the expiration time is after
    /// `not_after`, however, returns an Err with the current expiration time.
    ///
    /// If an `Err` is returned, the `cached_when` value will be updated to this
    /// new expiration time.
    ///
    /// SAFETY: The caller must ensure that the handle remains valid and that the timer is not in
    /// any wheel linked lists. After returning Ok, the entry must be added to the pending list.
    pub(super) unsafe fn mark_pending(&self, not_after: u64) -> Result<(), u64> {
        let shared = self.inner.as_ref();
        match shared.mark_pending(not_after) {
            Ok(()) => {
                // mark this as being on the pending queue in cached_when
                shared.set_cached_when(u64::MAX);
                Ok(())
            }
            Err(tick) => {
                shared.set_cached_when(tick);
                Err(tick)
            }
        }
    }

    /// Takes the waker out of the entry, which stays registered as it is (for the driver's
    /// drop: nothing advances the wheel any more). Wake or drop it only after the wheel is
    /// released.
    ///
    /// SAFETY: The handle must be valid (the entry is linked into the wheel), the caller must
    /// hold the wheel's lock, and no owner may be local to the wheel (its runtime is not
    /// running): a local owner touches the waker without the lock, a foreign one only under it.
    pub(super) unsafe fn take_waker(&self) -> Option<Waker> {
        // SAFETY: see above; nothing else uses the cell while the reference lives.
        unsafe { self.inner.as_ref().waker.with_mut(|w| (*w).take()) }
    }

    /// Fires the timer if it is registered (or deregisters it silently if it is disarmed), see
    /// [`TimerShared::fire`].
    ///
    /// Because the entry might be dropped once it fired, this function consumes the handle to
    /// ensure we don't access the entry afterwards.
    ///
    /// Returns the last-registered waker, if any, and whether to wake it. Wake or drop it only
    /// after the wheel is released.
    ///
    /// SAFETY: The handle must be valid and the entry must not be in any wheel linked lists.
    pub(super) unsafe fn fire(self) -> (Option<Waker>, bool) {
        self.inner.as_ref().fire()
    }
}

impl Drop for TimerEntry {
    fn drop(&mut self) {
        // The memory is about to be reused, so the wheel must not keep a pointer to it. A timer
        // that fired or was never registered is in no list, and its waker (if any) goes with the
        // field, after the wheel's lock is released.
        let entry = NonNull::from(self.inner());
        if self.is_local() {
            // The state is stable here (the wheel runs on this thread).
            if self.inner().is_registered() {
                unsafe { self.driver.remove(entry) };
            }
        } else {
            // The wheel may be firing the entry right now: decide under its lock.
            let mut wheel = self.driver.lock();
            if self.inner().is_registered() {
                unsafe { wheel.remove(entry) };
            }
        }
    }
}

#[cfg(all(test, feature = "sync", loom))]
impl TimerEntry {
    /// `reset` to a tick, as the model's clock (the same path, without the real clock).
    pub(super) fn set_tick_for_test(self: Pin<&mut Self>, tick: u64) {
        self.set_tick(|_| tick);
    }

    /// Whether the entry is linked into its wheel.
    pub(super) fn is_registered(&self) -> bool {
        self.inner().is_registered()
    }

    /// Not registered and not fired (`STATE_INIT`).
    pub(super) fn is_init(&self) -> bool {
        self.inner().state() == STATE_INIT
    }

    /// Whether the entry holds a waker (the wheel did not take it yet), read under the wheel's
    /// lock.
    pub(super) fn has_waker(&self) -> bool {
        let _wheel = self.driver.lock();
        // SAFETY: the owner's access, with the wheel locked.
        self.inner().waker.with(|w| unsafe { (*w).is_some() })
    }

    /// The true expiration tick, if the entry is scheduled.
    pub(super) fn scheduled_tick(&self) -> Option<u64> {
        let state = self.inner().state();
        (state < STATE_MIN_VALUE).then_some(state)
    }
}

// Sizes of the std build (loom's atomics and cells are larger).
#[cfg(all(test, not(loom)))]
mod tests {
    use std::mem::{align_of, size_of};

    use super::*;
    use crate::time::{Sleep, Timeout};

    /// A timer carries no cache-line padding (r3-timer, E1): one runtime thread cannot
    /// false-share. Before: `TimerShared` 384, `TimerEntry` 512, `Sleep` 640, `Timeout<()>` 768
    /// bytes, all aligned to 128, an alignment every future holding a `timeout()` inherited.
    #[test]
    fn timer_sizes() {
        assert_eq!(size_of::<TimerShared>(), 48);
        assert_eq!(align_of::<TimerShared>(), 8);
        assert_eq!(size_of::<TimerEntry>(), 56);
        assert_eq!(align_of::<TimerEntry>(), 8);
        assert_eq!(size_of::<Sleep>(), 72);
        assert_eq!(align_of::<Sleep>(), 8);
        assert_eq!(size_of::<Timeout<std::future::Ready<()>>>(), 80);
        assert_eq!(align_of::<Timeout<std::future::Ready<()>>>(), 8);
    }
}
