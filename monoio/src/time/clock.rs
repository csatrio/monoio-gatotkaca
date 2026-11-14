//! Source of time abstraction.
//!
//! By default, `std::time::Instant::now()` is used: [`Clock`] is a zero-sized type and reading
//! it is one `std` clock read, nothing else.
//!
//! With the `test-util` feature the clock of each timer-enabled runtime can be paused and moved
//! by hand ([`pause`], [`resume`], [`advance`], `RuntimeBuilder::start_paused`), as tokio's
//! (1.54) paused clock:
//!
//! - **Virtual time.** While paused, [`Instant::now`] (and the timer wheel, and
//!   [`Instant::recent`]) only move when [`advance`] is called or when the runtime auto-advances:
//!   it is about to park, a timer is pending, and nothing else can run, so it jumps to the
//!   earliest timer instead of sleeping. Ready IO and runnable tasks are handled first (the
//!   runtime polls its ring without waiting before it jumps), and a running
//!   [`spawn_blocking`](crate::spawn_blocking) closure holds the jump back until it returns.
//!   Virtual time only moves forward; when the clock is paused it is rounded up to a whole
//!   millisecond of the timer wheel, so `sleep(d)` followed by `advance(d)` fires.
//! - **Cost.** Until a clock is paused for the first time, reading it is the `std` clock read
//!   plus one relaxed atomic load (a process-wide "ever paused" flag), so `test-util` builds that
//!   never pause behave as without it.
//! - **Per runtime.** Each runtime has its own clock; [`Instant::now`] reads the clock of the
//!   runtime current on the calling thread (the `std` clock outside a runtime, or in a runtime
//!   without `enable_timer`). A `Sleep`, `Interval` or `Deadline` moved to another runtime's
//!   thread (`sync`) is judged by that runtime's clock from then on.
//! - **Current-thread only.** As tokio's multi-thread flavor, the runtimes of
//!   [`multi_thread`](crate::multi_thread) (and `ThreadPerCore`) cannot be paused: [`pause`] and
//!   `start_paused(true)` panic there.
//!
//! [`Instant::now`]: crate::time::Instant::now
//! [`Instant::recent`]: crate::time::Instant::recent
//! [`pause`]: crate::time::pause
//! [`resume`]: crate::time::resume
//! [`advance`]: crate::time::advance

use crate::time::Instant;

/// How the builder sets up a runtime's clock (ignored without `test-util`).
#[derive(Debug, Clone, Copy)]
#[cfg_attr(not(feature = "test-util"), allow(dead_code))]
pub(crate) struct ClockConfig {
    /// The clock may be paused (`false` for the runtimes of `multi_thread`).
    pub(crate) enable_pausing: bool,
    /// Start the clock paused (`RuntimeBuilder::start_paused`).
    pub(crate) start_paused: bool,
}

impl Default for ClockConfig {
    fn default() -> Self {
        Self {
            enable_pausing: true,
            start_paused: false,
        }
    }
}

#[cfg(feature = "test-util")]
pub use self::variant::{advance, pause, resume};
pub(crate) use self::variant::{now, Clock};

#[cfg(not(feature = "test-util"))]
mod variant {
    use super::{ClockConfig, Instant};

    /// The `std` clock.
    #[inline(always)]
    pub(crate) fn now() -> Instant {
        Instant::from_std(std::time::Instant::now())
    }

    #[derive(Default, Debug, Clone)]
    pub(crate) struct Clock {}

    impl Clock {
        pub(crate) fn new(_config: ClockConfig) -> Clock {
            Clock {}
        }

        #[inline(always)]
        pub(crate) fn now(&self) -> Instant {
            now()
        }
    }
}

#[cfg(feature = "test-util")]
mod variant {
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    };

    use super::{ClockConfig, Instant};
    use crate::time::{driver::Handle, Duration};

    /// Some clock of this process was paused once: until then every read is the `std` clock,
    /// without looking for the current runtime.
    static ANY_PAUSED: AtomicBool = AtomicBool::new(false);

    /// The current time: the clock of the runtime current on this thread (with a timer), else
    /// the `std` clock.
    #[inline]
    pub(crate) fn now() -> Instant {
        if !ANY_PAUSED.load(Ordering::Relaxed) {
            return std_now();
        }
        crate::runtime::CURRENT
            .try_with(|ctx| {
                ctx.and_then(|ctx| ctx.time_handle.as_ref())
                    .map(|handle| handle.clock().now())
            })
            .unwrap_or_else(std_now)
    }

    #[inline]
    fn std_now() -> Instant {
        Instant::from_std(std::time::Instant::now())
    }

    /// A runtime's clock; clones share it.
    #[derive(Debug, Clone)]
    pub(crate) struct Clock {
        inner: Arc<Shared>,
    }

    #[derive(Debug)]
    struct Shared {
        /// This clock was paused once. Until then `now()` is the `std` clock, without the lock
        /// (the same values: `base` is taken from the clock when it is first frozen).
        paused_ever: AtomicBool,
        inner: Mutex<Inner>,
    }

    #[derive(Debug)]
    struct Inner {
        /// `false`: `pause` fails (the runtimes of `multi_thread`).
        enable_pausing: bool,
        /// The time when the clock was last (re)started or frozen, plus every advance.
        base: std::time::Instant,
        /// When the clock was last resumed; `None` while it is frozen.
        unfrozen: Option<std::time::Instant>,
        /// Running `spawn_blocking` closures: no auto-advance while there is one.
        auto_advance_inhibit_count: usize,
    }

    impl Clock {
        pub(crate) fn new(config: ClockConfig) -> Clock {
            // The process-wide tick epoch is a real instant taken before any clock's base, so
            // virtual time (which only moves forward from a base) is never before it.
            let _ = crate::time::driver::epoch();
            let now = std::time::Instant::now();
            let clock = Clock {
                inner: Arc::new(Shared {
                    paused_ever: AtomicBool::new(false),
                    inner: Mutex::new(Inner {
                        enable_pausing: config.enable_pausing,
                        base: now,
                        unfrozen: Some(now),
                        auto_advance_inhibit_count: 0,
                    }),
                }),
            };
            if config.start_paused {
                if let Err(msg) = clock.pause() {
                    panic!("{msg}");
                }
            }
            clock
        }

        fn lock(&self) -> MutexGuard<'_, Inner> {
            // Nothing panics while holding it; a poisoned lock still holds a consistent state.
            self.inner.inner.lock().unwrap_or_else(|e| e.into_inner())
        }

        /// The current time by this clock.
        #[inline]
        pub(crate) fn now(&self) -> Instant {
            if !self.inner.paused_ever.load(Ordering::Acquire) {
                return std_now();
            }
            let inner = self.lock();
            let mut ret = inner.base;
            if let Some(unfrozen) = inner.unfrozen {
                ret += unfrozen.elapsed();
            }
            Instant::from_std(ret)
        }

        pub(crate) fn pause(&self) -> Result<(), &'static str> {
            let mut inner = self.lock();
            if !inner.enable_pausing {
                return Err(
                    "`time::pause()` requires a current-thread runtime (built with \
                            `RuntimeBuilder::build`); the runtimes of `multi_thread` and \
                            `ThreadPerCore` cannot pause time",
                );
            }
            let Some(unfrozen) = inner.unfrozen else {
                return Err("time is already frozen");
            };
            // Readers take the lock from now on.
            self.inner.paused_ever.store(true, Ordering::Release);
            ANY_PAUSED.store(true, Ordering::Relaxed);
            let frozen = inner.base + unfrozen.elapsed();
            // Round up to a whole millisecond after the tick epoch (forward only), so a timer
            // set to `now + d` fires on `advance(d)`.
            inner.base = align_to_tick(frozen);
            inner.unfrozen = None;
            Ok(())
        }

        pub(crate) fn resume(&self) -> Result<(), &'static str> {
            let mut inner = self.lock();
            if inner.unfrozen.is_some() {
                return Err("time is not frozen");
            }
            inner.unfrozen = Some(std::time::Instant::now());
            Ok(())
        }

        pub(crate) fn advance(&self, duration: Duration) -> Result<(), &'static str> {
            let mut inner = self.lock();
            if inner.unfrozen.is_some() {
                return Err("time is not frozen");
            }
            inner.base += duration;
            Ok(())
        }

        /// Frozen and no `spawn_blocking` closure running: the runtime may jump to its next
        /// timer instead of sleeping.
        #[inline]
        pub(crate) fn can_auto_advance(&self) -> bool {
            if !self.inner.paused_ever.load(Ordering::Acquire) {
                return false;
            }
            let inner = self.lock();
            inner.unfrozen.is_none() && inner.auto_advance_inhibit_count == 0
        }

        #[cfg(any(test, feature = "sync"))]
        pub(crate) fn inhibit_auto_advance(&self) {
            self.lock().auto_advance_inhibit_count += 1;
        }

        #[cfg(any(test, feature = "sync"))]
        pub(crate) fn allow_auto_advance(&self) {
            let mut inner = self.lock();
            inner.auto_advance_inhibit_count = inner.auto_advance_inhibit_count.saturating_sub(1);
        }

        /// Whether this clock was ever paused (tests).
        #[cfg(test)]
        pub(crate) fn paused_ever(&self) -> bool {
            self.inner.paused_ever.load(Ordering::Acquire)
        }
    }

    /// `t` rounded up to a whole millisecond after the tick epoch.
    fn align_to_tick(t: std::time::Instant) -> std::time::Instant {
        let epoch = crate::time::driver::epoch().into_std();
        let since = t.saturating_duration_since(epoch);
        let sub_ms = since.subsec_nanos() % 1_000_000;
        if sub_ms == 0 {
            t
        } else {
            t + Duration::from_nanos(u64::from(1_000_000 - sub_ms))
        }
    }

    /// Holds auto-advance back while a `spawn_blocking` task is pending (dropped once it has
    /// completed, its `JoinHandle` woken, or when it is dropped without running).
    #[cfg(feature = "sync")]
    pub(crate) struct InhibitGuard(Handle);

    #[cfg(feature = "sync")]
    impl InhibitGuard {
        /// Inhibits auto-advance of the current runtime's clock, if it has a timer.
        pub(crate) fn current() -> Option<InhibitGuard> {
            let handle = Handle::try_current()?;
            handle.clock().inhibit_auto_advance();
            Some(InhibitGuard(handle))
        }
    }

    #[cfg(feature = "sync")]
    impl Drop for InhibitGuard {
        fn drop(&mut self) {
            let clock = self.0.clock();
            clock.allow_auto_advance();
            // As tokio (`BlockingSchedule::release` unparks the driver): the runtime may be
            // parked on its real-time timeout because auto-advance was held back; wake it so it
            // jumps now (the remote-waker queue does not lose the wake). Only for a paused clock
            // (`can_auto_advance` is one atomic load for a clock never paused).
            if clock.can_auto_advance() {
                self.0.wake_ring();
            }
        }
    }

    /// The timer of the current runtime, or a panic with tokio's message.
    #[track_caller]
    fn current_timer() -> Handle {
        match Handle::try_current() {
            Some(handle) => handle,
            None => panic!(
                "time cannot be frozen from outside the runtime (or in a runtime built without \
                 `enable_timer`)"
            ),
        }
    }

    /// Pauses time.
    ///
    /// The current value of [`Instant::now()`] is saved and all subsequent calls to it (on this
    /// runtime) return the saved value; it is rounded up to the next millisecond of the timer
    /// wheel. The saved value can be changed by [`advance`] or by the time auto-advancing once
    /// the runtime has no work to do. This only affects the `Instant` type in this crate (not
    /// `std::time::Instant`).
    ///
    /// Auto-advance means that if the runtime would otherwise sleep until a timer fires, it
    /// advances the clock to the timer's deadline right away. It never skips work that is ready:
    /// runnable tasks, completed IO and remote wakes are handled first, and a running
    /// [`spawn_blocking`](crate::spawn_blocking) closure holds it back.
    ///
    /// The clock is per runtime: a timer moved to another runtime's thread is judged by that
    /// runtime's clock.
    ///
    /// # Panics
    ///
    /// Panics if time is already frozen, if called outside a runtime built with
    /// `enable_timer`, or in a runtime of [`multi_thread`](crate::multi_thread) /
    /// `ThreadPerCore` (current-thread runtimes only, as tokio).
    ///
    /// [`Instant::now()`]: crate::time::Instant::now
    #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
    #[track_caller]
    pub fn pause() {
        let handle = current_timer();
        // Not `unwrap_or_else(|e| panic!(..))`: a closure would report its own location, not
        // the caller's (`#[track_caller]`, as tokio).
        if let Err(e) = handle.clock().pause() {
            panic!("{e}");
        }
        crate::time::driver::coarse::mark_stale();
    }

    /// Resumes time.
    ///
    /// Clears the saved [`Instant::now()`] value: time continues from the (virtual) value it
    /// had, at the speed of the real clock.
    ///
    /// # Panics
    ///
    /// Panics if time is not frozen, or if called outside a runtime built with
    /// `enable_timer`.
    ///
    /// [`Instant::now()`]: crate::time::Instant::now
    #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
    #[track_caller]
    pub fn resume() {
        let handle = current_timer();
        if let Err(e) = handle.clock().resume() {
            panic!("{e}");
        }
        crate::time::driver::coarse::mark_stale();
    }

    /// Advances time.
    ///
    /// Increments the saved [`Instant::now()`] value by `duration`, fires the timers that are
    /// due by the new time (in deadline order), then yields once so the woken tasks can run.
    ///
    /// # Panics
    ///
    /// Panics if time is not frozen, or if called outside a runtime built with
    /// `enable_timer`.
    ///
    /// # Examples
    ///
    /// ```
    /// use monoio::time::{self, Duration, Instant};
    ///
    /// let mut rt = monoio::RuntimeBuilder::<monoio::IoUringDriver>::new()
    ///     .enable_timer()
    ///     .start_paused(true)
    ///     .build()
    ///     .unwrap();
    /// rt.block_on(async {
    ///     let start = Instant::now();
    ///     time::advance(Duration::from_secs(60)).await;
    ///     assert_eq!(start.elapsed(), Duration::from_secs(60));
    /// });
    /// ```
    ///
    /// [`Instant::now()`]: crate::time::Instant::now
    #[cfg_attr(docsrs, doc(cfg(feature = "test-util")))]
    pub async fn advance(duration: Duration) {
        let handle = current_timer();
        handle
            .clock()
            .advance(duration)
            .unwrap_or_else(|e| panic!("{e}"));
        handle.fire_at_now();
        crate::task::yield_now().await;
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn fast_path_is_real_time_until_paused() {
            let clock = Clock::new(ClockConfig::default());
            assert!(!clock.paused_ever());
            for _ in 0..100 {
                let before = std::time::Instant::now();
                let now = clock.now().into_std();
                let after = std::time::Instant::now();
                assert!(before <= now && now <= after);
            }
            assert!(!clock.can_auto_advance());
        }

        #[test]
        fn pause_advance_resume() {
            let clock = Clock::new(ClockConfig::default());
            let before = clock.now();
            clock.pause().unwrap();
            assert!(clock.paused_ever());
            assert_eq!(clock.pause(), Err("time is already frozen"));
            let frozen = clock.now();
            assert!(frozen >= before);
            assert!(frozen - before < Duration::from_secs(1));
            std::thread::sleep(Duration::from_millis(2));
            assert_eq!(clock.now(), frozen);
            assert!(clock.can_auto_advance());
            clock.inhibit_auto_advance();
            assert!(!clock.can_auto_advance());
            clock.allow_auto_advance();
            clock.advance(Duration::from_secs(3600)).unwrap();
            assert_eq!(clock.now() - frozen, Duration::from_secs(3600));
            clock.resume().unwrap();
            assert_eq!(clock.resume(), Err("time is not frozen"));
            assert_eq!(clock.advance(Duration::ZERO), Err("time is not frozen"));
            assert!(!clock.can_auto_advance());
            assert!(clock.now() - frozen >= Duration::from_secs(3600));
        }

        #[test]
        fn pausing_disabled() {
            let clock = Clock::new(ClockConfig {
                enable_pausing: false,
                start_paused: false,
            });
            assert!(clock.pause().is_err());
            assert!(!clock.paused_ever());
        }

        #[test]
        fn frozen_time_is_tick_aligned() {
            let clock = Clock::new(ClockConfig {
                enable_pausing: true,
                start_paused: true,
            });
            let since = clock.now() - crate::time::driver::epoch();
            assert_eq!(since.subsec_nanos() % 1_000_000, 0);
        }
    }
}

#[cfg(all(feature = "test-util", feature = "sync"))]
pub(crate) use self::variant::InhibitGuard;
