//! A small spin lock for short critical sections that are almost never contended (one per
//! direction of a socket's readiness state, see `driver/readiness.rs`).

use std::{
    cell::UnsafeCell,
    ops::{Deref, DerefMut},
};

// Under loom every spin step is a yield: loom then knows the thread waits for another one,
// which keeps the model finite.
#[cfg(loom)]
use loom::{
    sync::atomic::{AtomicBool, Ordering},
    thread::{yield_now, yield_now as spin_loop},
};
#[cfg(not(loom))]
use std::{
    hint::spin_loop,
    sync::atomic::{AtomicBool, Ordering},
    thread::yield_now,
};

/// Mutual exclusion by one `AtomicBool`: lock is one compare-and-swap, unlock one store.
/// Contended, it spins briefly and then yields the thread.
pub(crate) struct SpinLock<T> {
    locked: AtomicBool,
    value: UnsafeCell<T>,
}

// SAFETY: the lock hands out `&mut T` to one thread at a time.
unsafe impl<T: Send> Sync for SpinLock<T> {}

impl<T> SpinLock<T> {
    #[cfg(not(loom))]
    pub(crate) const fn new(value: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            value: UnsafeCell::new(value),
        }
    }

    // loom's atomics have no `const fn new`.
    #[cfg(loom)]
    pub(crate) fn new(value: T) -> Self {
        Self {
            locked: AtomicBool::new(false),
            value: UnsafeCell::new(value),
        }
    }

    #[inline]
    pub(crate) fn lock(&self) -> SpinGuard<'_, T> {
        if self
            .locked
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            self.lock_contended();
        }
        SpinGuard { lock: self }
    }

    #[cold]
    fn lock_contended(&self) {
        let mut spins = 0u32;
        loop {
            while self.locked.load(Ordering::Relaxed) {
                if spins < 64 {
                    spins += 1;
                    spin_loop();
                } else {
                    yield_now();
                }
            }
            if self
                .locked
                .compare_exchange_weak(false, true, Ordering::Acquire, Ordering::Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }

    /// The value, without locking: `&mut self` excludes everyone else.
    #[inline]
    pub(crate) fn get_mut(&mut self) -> &mut T {
        self.value.get_mut()
    }
}

pub(crate) struct SpinGuard<'a, T> {
    lock: &'a SpinLock<T>,
}

impl<T> Deref for SpinGuard<'_, T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        // SAFETY: the guard holds the lock.
        unsafe { &*self.lock.value.get() }
    }
}

impl<T> DerefMut for SpinGuard<'_, T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: the guard holds the lock.
        unsafe { &mut *self.lock.value.get() }
    }
}

impl<T> Drop for SpinGuard<'_, T> {
    #[inline]
    fn drop(&mut self) {
        self.lock.locked.store(false, Ordering::Release);
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use std::sync::Arc;

    use super::*;

    #[test]
    fn excludes() {
        // Shorter under miri (`cargo +nightly miri test --lib utils::spin_lock`).
        let rounds = if cfg!(miri) { 200 } else { 10_000 };
        let lock = Arc::new(SpinLock::new(0u64));
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let lock = lock.clone();
                std::thread::spawn(move || {
                    for _ in 0..rounds {
                        *lock.lock() += 1;
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        assert_eq!(*lock.lock(), 4 * rounds);
    }
}

/// loom model: the lock excludes, and what one holder wrote is visible to the next
/// (Acquire on lock, Release on unlock). The guarded data is a loom `UnsafeCell` outside the
/// lock, so loom reports any access that the lock's orderings do not order.
///
/// RUSTFLAGS="--cfg loom" CARGO_TARGET_DIR=target/loom \
///     cargo test -p adaptif-gatotkaca-monoio --features sync --lib --release utils::spin_lock
#[cfg(all(test, loom))]
mod loom_tests {
    use loom::{cell::UnsafeCell, sync::Arc, thread};

    use super::SpinLock;

    struct Guarded {
        lock: SpinLock<()>,
        value: UnsafeCell<u32>,
    }

    // SAFETY: `value` is only touched while `lock` is held (that is what the model checks).
    unsafe impl Sync for Guarded {}

    fn bump(g: &Guarded) {
        let _held = g.lock.lock();
        // SAFETY: the lock is held; loom fails the model if another access is concurrent.
        g.value.with_mut(|v| unsafe { *v += 1 });
    }

    // Two threads: with three, a relaxed load in the spin loop may keep reading the stale
    // `true` on every step, and the model does not end.
    #[test]
    fn excludes_and_publishes() {
        loom::model(|| {
            let g = Arc::new(Guarded {
                lock: SpinLock::new(()),
                value: UnsafeCell::new(0),
            });
            let other = {
                let g = g.clone();
                thread::spawn(move || {
                    bump(&g);
                    bump(&g);
                })
            };
            bump(&g);
            other.join().unwrap();
            let _held = g.lock.lock();
            // SAFETY: the lock is held and the other thread has finished.
            assert_eq!(g.value.with(|v| unsafe { *v }), 3);
        });
    }

    #[test]
    fn guard_value_round_trip() {
        loom::model(|| {
            let lock = Arc::new(SpinLock::new(0u32));
            let other = {
                let lock = lock.clone();
                thread::spawn(move || *lock.lock() += 1)
            };
            *lock.lock() += 1;
            other.join().unwrap();
            assert_eq!(*lock.lock(), 2);
        });
    }
}
